"""Immutable definitions and ordered collections of row validation rules."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Literal

if TYPE_CHECKING:
    from pyspark.sql import Column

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
