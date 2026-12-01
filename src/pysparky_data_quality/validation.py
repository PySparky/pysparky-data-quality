"""Immutable definitions and ordered collections of row validation rules."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from functools import reduce
from operator import and_
from typing import TYPE_CHECKING, Literal

if TYPE_CHECKING:
    from pyspark.sql import Column, DataFrame

    from .report import ValidationReport

NullPolicy = Literal["fail", "pass"]


@dataclass(frozen=True, slots=True, eq=False)
class ValidationRule:
    """A named boolean Column expression with an explicit SQL NULL policy.

    ``condition`` must be a boolean PySpark Column. Its raw SQL result may be
    true, false, or NULL. Calling ``predicate`` maps a NULL result to false by
    default, or to true when ``null_policy`` is ``"pass"``. This constructs a
    lazy Column expression and performs no Spark action.
    """

    name: str
    condition: Column
    null_policy: NullPolicy = "fail"

    def __post_init__(self) -> None:
        if not isinstance(self.name, str):
            raise TypeError("rule name must be a string")
        if not self.name.strip() or self.name != self.name.strip():
            raise ValueError("rule name must be non-empty and have no outer whitespace")
        if self.null_policy not in ("fail", "pass"):
            raise ValueError("null_policy must be either 'fail' or 'pass'")

        try:
            from pyspark.sql import Column
        except ImportError as exc:
            raise ImportError(
                "PySpark is required to create a ValidationRule; install the "
                "optional spark extra or use a Spark-provided environment"
            ) from exc

        if not isinstance(self.condition, Column):
            raise TypeError("condition must be a PySpark Column")

    def predicate(self) -> Column:
        """Return a boolean Column with the configured NULL policy applied."""
        from pyspark.sql import functions as F

        null_value = self.null_policy == "pass"
        return F.coalesce(self.condition, F.lit(null_value))


@dataclass(frozen=True, slots=True, init=False, eq=False)
class DataValidator:
    """Immutable, ordered collection of uniquely named validation rules.

    The registry stores expressions only. It does not accept a DataFrame,
    create a SparkSession, or trigger Spark work.
    """

    _rules: tuple[ValidationRule, ...]

    def __init__(self, rules: Iterable[ValidationRule] = ()) -> None:
        try:
            selected = tuple(rules)
        except TypeError as exc:
            raise TypeError(
                "rules must be an iterable of ValidationRule objects"
            ) from exc

        names: set[str] = set()
        for rule in selected:
            if not isinstance(rule, ValidationRule):
                raise TypeError("rules must contain only ValidationRule objects")
            if rule.name in names:
                raise ValueError(f"duplicate validation rule name: {rule.name!r}")
            names.add(rule.name)

        object.__setattr__(self, "_rules", selected)

    @property
    def rules(self) -> tuple[ValidationRule, ...]:
        """Rules in their declared evaluation and reporting order."""
        return self._rules

    def with_rule(self, rule: ValidationRule) -> DataValidator:
        """Return a new validator with rule appended, preserving this instance."""
        return DataValidator((*self._rules, rule))

    def annotate(self, dataframe: DataFrame) -> DataFrame:
        """Add one boolean result column per rule without running an action.

        Each result column uses its rule's name. Existing columns are preserved
        in order. Names that collide under case-insensitive comparison are
        rejected so behavior does not depend on Spark's resolver setting.
        """
        dataframe = _require_dataframe(dataframe)
        if not self._rules:
            return dataframe

        input_columns = dataframe.columns
        normalized_inputs = [name.casefold() for name in input_columns]
        if len(set(normalized_inputs)) != len(normalized_inputs):
            raise ValueError(
                "cannot annotate a DataFrame with duplicate or case-equivalent "
                "column names"
            )

        rule_names = [rule.name for rule in self._rules]
        normalized_rules = [name.casefold() for name in rule_names]
        if len(set(normalized_rules)) != len(normalized_rules):
            raise ValueError(
                "rule annotation names collide under case-insensitive comparison"
            )

        input_name_set = set(normalized_inputs)
        collisions = [name for name in rule_names if name.casefold() in input_name_set]
        if collisions:
            joined = ", ".join(repr(name) for name in collisions)
            raise ValueError(
                f"rule annotation columns collide with input columns: {joined}"
            )

        annotations = [rule.predicate().alias(rule.name) for rule in self._rules]
        return dataframe.select("*", *annotations)

    def split(self, dataframe: DataFrame) -> tuple[DataFrame, DataFrame]:
        """Return lazy ``(valid, invalid)`` frames with the original schema.

        A row is valid only when every normalized rule predicate is true. With
        no rules, the empty conjunction is true and all rows are valid. The two
        outputs are mutually exclusive and collectively exhaustive.
        """
        dataframe = _require_dataframe(dataframe)
        from pyspark.sql import functions as F

        valid_condition = reduce(
            and_, (rule.predicate() for rule in self._rules), F.lit(True)
        )
        return (
            dataframe.filter(valid_condition),
            dataframe.filter(~valid_condition),
        )

    def validate(self, dataframe: DataFrame) -> ValidationReport:
        """Evaluate row rules in one explicit action and return a report.

        Each rule result includes total and failed row counts. Empty validators
        return an empty report without scanning the DataFrame. Spark failures
        become ``error`` results; invalid Python definitions still raise.
        """
        dataframe = _require_dataframe(dataframe)
        from .report import CheckResult, ValidationReport

        if not self._rules:
            return ValidationReport()

        from py4j.protocol import Py4JError  # type: ignore[import-untyped]
        from pyspark.errors import PySparkException

        try:
            from pyspark.sql import functions as F

            row_count_name = "__pysparky_dq_validation_row_count"
            failed_names = tuple(
                f"__pysparky_dq_validation_failed_{index}"
                for index in range(len(self._rules))
            )
            aggregations = [F.count(F.lit(1)).alias(row_count_name)]
            for rule, failed_name in zip(self._rules, failed_names, strict=True):
                failed_rows = F.when(rule.predicate(), F.lit(0)).otherwise(F.lit(1))
                aggregations.append(
                    F.coalesce(F.sum(failed_rows), F.lit(0))
                    .cast("long")
                    .alias(failed_name)
                )
            result = dataframe.agg(*aggregations).collect()[0]
        except (PySparkException, Py4JError) as exc:
            return ValidationReport(
                checks=tuple(
                    CheckResult.from_error(rule.name, "row", exc)
                    for rule in self._rules
                )
            )

        row_count = int(result[row_count_name])
        checks = []
        for rule, failed_name in zip(self._rules, failed_names, strict=True):
            failed_count = int(result[failed_name])
            checks.append(
                CheckResult(
                    check_id=rule.name,
                    scope="row",
                    status="failed" if failed_count else "passed",
                    metrics=(
                        ("row_count", row_count),
                        ("passed_rows", row_count - failed_count),
                        ("failed_rows", failed_count),
                    ),
                    null_policy=rule.null_policy,
                    violations=(
                        (f"{failed_count} rows failed rule {rule.name!r}",)
                        if failed_count
                        else ()
                    ),
                )
            )
        return ValidationReport(checks=tuple(checks))


def _require_dataframe(dataframe: object) -> DataFrame:
    try:
        from pyspark.sql import DataFrame
    except ImportError as exc:
        raise ImportError(
            "PySpark is required for DataFrame validation; install the optional "
            "spark extra or use a Spark-provided environment"
        ) from exc

    if not isinstance(dataframe, DataFrame):
        raise TypeError("dataframe must be a PySpark DataFrame")
    return dataframe
