"""Explicit dataset and top-level schema expectations for PySpark."""

from __future__ import annotations

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from functools import reduce
from operator import or_
from typing import TYPE_CHECKING, Any, Literal, cast

if TYPE_CHECKING:
    from pyspark.sql import DataFrame
    from pyspark.sql.types import DataType, StructField

NullPolicy = Literal["fail", "equal", "distinct"]
Cardinality = Literal["many_to_one", "one_to_many", "one_to_one"]
MetricValue = int | float | str | bool


class ExpectationDefinitionError(ValueError):
    """An expectation or its DataFrame inputs are invalid or ambiguous."""


class ExpectationEvaluationError(RuntimeError):
    """PySpark failed while evaluating a dataset or schema expectation."""


@dataclass(frozen=True, slots=True)
class ExpectationOutcome:
    """Immutable result from one explicit expectation evaluation.

    Metrics are stored as an ordered tuple of key/value pairs so the outcome
    remains immutable and straightforward to serialize in a later report.
    """

    passed: bool
    metrics: tuple[tuple[str, MetricValue], ...] = ()
    violations: tuple[str, ...] = ()


def unique(
    dataframe: DataFrame,
    columns: str | Iterable[str],
    *,
    null_policy: NullPolicy = "equal",
) -> ExpectationOutcome:
    """Check uniqueness of one or more key columns with one aggregate action.

    ``fail`` rejects any row with a NULL key and also checks duplicate groups;
    ``equal`` treats NULL values as equal when identifying duplicate groups;
    ``distinct`` excludes rows with any NULL key from duplicate detection.
    Calling this function is an explicit Spark action boundary.
    """
    frame = _require_dataframe(dataframe)
    key_names = _resolve_columns(frame, columns, parameter="columns")
    _validate_null_policy(null_policy)

    from pyspark.sql import functions as F

    count_name = _internal_name(frame.columns, "__pysparky_dq_group_rows")
    duplicate_name = "__pysparky_duplicate_groups"
    null_rows_name = "__pysparky_null_key_rows"
    key_null = _any_null(F, key_names)

    grouped = frame.groupBy(*(_quoted_col(F, name) for name in key_names)).agg(
        F.count(F.lit(1)).alias(count_name)
    )
    duplicate_condition = _quoted_col(F, count_name) > 1
    if null_policy == "distinct":
        duplicate_condition = duplicate_condition & ~key_null

    metrics_frame = grouped.agg(
        F.coalesce(
            F.sum(F.when(duplicate_condition, F.lit(1)).otherwise(F.lit(0))),
            F.lit(0),
        )
        .cast("long")
        .alias(duplicate_name),
        F.coalesce(
            F.sum(F.when(key_null, _quoted_col(F, count_name)).otherwise(F.lit(0))),
            F.lit(0),
        )
        .cast("long")
        .alias(null_rows_name),
    )
    result = _collect_one(
        "unique",
        lambda: metrics_frame.collect()[0],
    )
    duplicate_groups = int(result[duplicate_name])
    null_key_rows = int(result[null_rows_name])
    passed = duplicate_groups == 0 and not (null_policy == "fail" and null_key_rows > 0)
    violations: list[str] = []
    if duplicate_groups:
        violations.append(f"found {duplicate_groups} duplicate key groups")
    if null_policy == "fail" and null_key_rows:
        violations.append(f"found {null_key_rows} rows with NULL key values")

    return ExpectationOutcome(
        passed=passed,
        metrics=(
            ("duplicate_key_groups", duplicate_groups),
            ("null_key_rows", null_key_rows),
            ("null_policy", null_policy),
        ),
        violations=tuple(violations),
    )


def row_count(
    dataframe: DataFrame,
    *,
    min_rows: int | None = None,
    max_rows: int | None = None,
) -> ExpectationOutcome:
    """Check inclusive row-count bounds with one aggregate action."""
    frame = _require_dataframe(dataframe)
    _validate_row_bound(min_rows, "min_rows")
    _validate_row_bound(max_rows, "max_rows")
    if min_rows is None and max_rows is None:
        raise ExpectationDefinitionError("at least one row-count bound is required")
    if min_rows is not None and max_rows is not None and min_rows > max_rows:
        raise ExpectationDefinitionError("min_rows must not exceed max_rows")

    from pyspark.sql import functions as F

    count_name = "__pysparky_row_count"
    count_frame = frame.agg(F.count(F.lit(1)).alias(count_name))
    result = _collect_one("row_count", lambda: count_frame.collect()[0])
    actual_rows = int(result[count_name])
    passed = (min_rows is None or actual_rows >= min_rows) and (
        max_rows is None or actual_rows <= max_rows
    )
    violations = () if passed else (f"row count {actual_rows} is outside the bounds",)
    return ExpectationOutcome(
        passed=passed,
        metrics=(("row_count", actual_rows),),
        violations=violations,
    )


def cardinality(
    dataframe: DataFrame,
    source: str | Iterable[str],
    target: str | Iterable[str],
    *,
    relationship: Cardinality = "many_to_one",
    null_policy: NullPolicy = "equal",
) -> ExpectationOutcome:
    """Check key-to-key cardinality within one DataFrame.

    ``many_to_one`` requires each source key to map to at most one target key;
    ``one_to_many`` reverses that constraint; ``one_to_one`` requires both.
    Exact duplicate source/target pairs do not violate a relationship. Calling
    this function is an explicit Spark action boundary.
    """
    frame = _require_dataframe(dataframe)
    source_names = _resolve_columns(frame, source, parameter="source")
    target_names = _resolve_columns(frame, target, parameter="target")
    overlap = {name.casefold() for name in source_names} & {
        name.casefold() for name in target_names
    }
    if overlap:
        raise ExpectationDefinitionError("source and target columns must be disjoint")
    if relationship not in ("many_to_one", "one_to_many", "one_to_one"):
        raise ExpectationDefinitionError(
            "relationship must be 'many_to_one', 'one_to_many', or 'one_to_one'"
        )
    _validate_null_policy(null_policy)

    from pyspark.sql import functions as F

    used_names = {name.casefold() for name in frame.columns}
    source_aliases = tuple(
        _next_internal_name(used_names, f"__pysparky_dq_source_{index}")
        for index in range(len(source_names))
    )
    target_aliases = tuple(
        _next_internal_name(used_names, f"__pysparky_dq_target_{index}")
        for index in range(len(target_names))
    )
    all_key_names = (*source_names, *target_names)
    null_condition = _any_null(F, all_key_names)

    selected = frame
    if null_policy == "distinct":
        selected = selected.filter(~null_condition)
    pairs = selected.select(
        *(
            _quoted_col(F, name).alias(alias)
            for name, alias in zip(source_names, source_aliases, strict=True)
        ),
        *(
            _quoted_col(F, name).alias(alias)
            for name, alias in zip(target_names, target_aliases, strict=True)
        ),
    ).distinct()

    metric_name = "__pysparky_dq_metric"
    value_name = "__pysparky_dq_value"
    group_count_name = _next_internal_name(used_names, "__pysparky_dq_group_count")
    directions: list[DataFrame] = []
    if relationship in ("many_to_one", "one_to_one"):
        directions.append(
            _cardinality_violations(pairs, source_aliases, group_count_name, value_name)
        )
    if relationship in ("one_to_many", "one_to_one"):
        directions.append(
            _cardinality_violations(pairs, target_aliases, group_count_name, value_name)
        )

    violation_rows = directions[0]
    for direction in directions[1:]:
        violation_rows = violation_rows.unionByName(direction)
    violation_records = violation_rows.select(
        F.lit("violating_key_groups").alias(metric_name),
        _quoted_col(F, value_name).alias(value_name),
    )
    null_rows_alias = "__pysparky_dq_null_rows"
    null_rows_record = frame.agg(
        F.count(F.when(null_condition, F.lit(1))).cast("long").alias(null_rows_alias)
    ).select(
        F.lit("null_key_rows").alias(metric_name),
        _quoted_col(F, null_rows_alias).alias(value_name),
    )
    metric_rows = violation_records.unionByName(null_rows_record)
    metrics_frame = metric_rows.groupBy(metric_name).agg(
        F.sum(value_name).cast("long").alias(value_name)
    )
    collected = _collect_one("cardinality", lambda: metrics_frame.collect())
    metrics_by_name = {row[metric_name]: int(row[value_name]) for row in collected}
    violating_groups = metrics_by_name.get("violating_key_groups", 0)
    null_key_rows = metrics_by_name.get("null_key_rows", 0)
    passed = violating_groups == 0 and not (null_policy == "fail" and null_key_rows > 0)
    violations: list[str] = []
    if violating_groups:
        violations.append(
            f"found {violating_groups} key groups violating {relationship}"
        )
    if null_policy == "fail" and null_key_rows:
        violations.append(f"found {null_key_rows} rows with NULL key values")

    return ExpectationOutcome(
        passed=passed,
        metrics=(
            ("violating_key_groups", violating_groups),
            ("null_key_rows", null_key_rows),
            ("relationship", relationship),
            ("null_policy", null_policy),
        ),
        violations=tuple(violations),
    )


def schema_matches(
    dataframe: DataFrame,
    *,
    required_columns: str | Iterable[str] = (),
    forbidden_columns: str | Iterable[str] = (),
    data_types: Mapping[str, str | DataType] | None = None,
    nullable: Mapping[str, bool] | None = None,
) -> ExpectationOutcome:
    """Compare top-level schema metadata without scanning DataFrame rows.

    String types are compared to the canonical result of PySpark's
    ``DataType.typeName()``. Nested type matching is not supported; expected
    type strings for arrays, maps, structs, and parameterized nested types are
    rejected.
    """
    frame = _require_dataframe(dataframe)
    required = _normalize_names(
        required_columns, parameter="required_columns", allow_empty=True
    )
    forbidden = _normalize_names(
        forbidden_columns, parameter="forbidden_columns", allow_empty=True
    )
    required_by_name = {name.casefold(): name for name in required}
    forbidden_by_name = {name.casefold(): name for name in forbidden}
    if set(required_by_name) & set(forbidden_by_name):
        raise ExpectationDefinitionError(
            "a column cannot be both required and forbidden"
        )

    expected_types = _normalize_mapping(data_types, parameter="data_types")
    expected_nullable = _normalize_mapping(nullable, parameter="nullable")
    if set(forbidden_by_name) & (set(expected_types) | set(expected_nullable)):
        raise ExpectationDefinitionError(
            "a forbidden column cannot also have an expected type or nullability"
        )
    for name, expected in expected_nullable.items():
        if not isinstance(expected, bool):
            raise ExpectationDefinitionError(f"nullable[{name!r}] must be a bool")

    try:
        from pyspark.sql.types import DataType
    except ImportError as exc:
        raise ImportError(
            "PySpark is required for schema expectations; install the optional "
            "spark extra or use a Spark-provided environment"
        ) from exc

    checked_types: dict[str, tuple[str, str | DataType]] = {}
    for name, expected in expected_types.items():
        if isinstance(expected, str):
            canonical = expected.strip().casefold()
            if not canonical or any(character in canonical for character in "<>[],()"):
                raise ExpectationDefinitionError(
                    f"data_types[{name!r}] must be a canonical top-level type name"
                )
            if canonical in ("array", "map", "struct"):
                raise ExpectationDefinitionError(
                    "nested schema type matching is not supported"
                )
            checked_types[name.casefold()] = (name, canonical)
        elif isinstance(expected, DataType):
            if expected.typeName() in ("array", "map", "struct"):
                raise ExpectationDefinitionError(
                    "nested schema type matching is not supported"
                )
            checked_types[name.casefold()] = (name, expected)
        else:
            raise ExpectationDefinitionError(
                f"data_types[{name!r}] must be a typeName string or PySpark DataType"
            )

    expected_names = {
        **required_by_name,
        **{key: value[0] for key, value in checked_types.items()},
        **{key: key for key in expected_nullable},
    }
    try:
        fields = tuple(frame.schema.fields)
    except Exception as exc:
        raise ExpectationEvaluationError(
            "schema_matches expectation failed while reading DataFrame metadata"
        ) from exc
    fields_by_name: dict[str, list[StructField]] = {}
    for field in fields:
        fields_by_name.setdefault(field.name.casefold(), []).append(field)

    ambiguous = sorted(
        tuple(field.name for field in values)
        for values in fields_by_name.values()
        if len(values) > 1
    )
    violations: list[str] = []
    if ambiguous:
        violations.append(f"ambiguous case-equivalent schema columns: {ambiguous!r}")
    if ambiguous:
        return ExpectationOutcome(
            passed=False,
            metrics=(
                ("column_count", len(fields)),
                ("ambiguous_column_groups", len(ambiguous)),
                ("missing_columns", 0),
                ("forbidden_columns", 0),
                ("data_type_mismatches", 0),
                ("nullability_mismatches", 0),
            ),
            violations=tuple(violations),
        )

    actual_by_name = {key: values[0] for key, values in fields_by_name.items()}
    missing = sorted(
        (expected_names[key] for key in expected_names if key not in actual_by_name),
        key=str.casefold,
    )
    forbidden_present = sorted(
        (forbidden_by_name[key] for key in forbidden_by_name if key in actual_by_name),
        key=str.casefold,
    )
    type_mismatches: list[str] = []
    for normalized, (name, expected) in checked_types.items():
        actual_field = actual_by_name.get(normalized)
        if actual_field is None:
            continue
        matches = (
            actual_field.dataType.typeName().casefold() == expected
            if isinstance(expected, str)
            else actual_field.dataType == expected
        )
        if not matches:
            actual_type = actual_field.dataType.typeName()
            expected_type = (
                expected if isinstance(expected, str) else expected.typeName()
            )
            type_mismatches.append(
                f"{name!r} has type {actual_type!r}, expected {expected_type!r}"
            )
    nullability_mismatches: list[str] = []
    for normalized, expected in expected_nullable.items():
        actual_field = actual_by_name.get(normalized)
        if actual_field is not None and actual_field.nullable is not expected:
            nullability_mismatches.append(
                f"{actual_field.name!r} nullable={actual_field.nullable}, expected {expected}"
            )

    if missing:
        violations.append(f"missing expected columns: {missing!r}")
    if forbidden_present:
        violations.append(f"forbidden columns are present: {forbidden_present!r}")
    violations.extend(type_mismatches)
    violations.extend(nullability_mismatches)
    return ExpectationOutcome(
        passed=not violations,
        metrics=(
            ("column_count", len(fields)),
            ("ambiguous_column_groups", 0),
            ("missing_columns", len(missing)),
            ("forbidden_columns", len(forbidden_present)),
            ("data_type_mismatches", len(type_mismatches)),
            ("nullability_mismatches", len(nullability_mismatches)),
        ),
        violations=tuple(violations),
    )


def _require_dataframe(dataframe: object) -> DataFrame:
    try:
        from pyspark.sql import DataFrame
    except ImportError as exc:
        raise ImportError(
            "PySpark is required for expectations; install the optional spark "
            "extra or use a Spark-provided environment"
        ) from exc
    if not isinstance(dataframe, DataFrame):
        raise ExpectationDefinitionError("dataframe must be a PySpark DataFrame")
    return dataframe


def _normalize_names(
    columns: str | Iterable[str], *, parameter: str, allow_empty: bool = False
) -> tuple[str, ...]:
    selected_values: tuple[object, ...]
    if isinstance(columns, str):
        selected_values = (columns,)
    else:
        try:
            selected_values = tuple(columns)
        except TypeError as exc:
            raise ExpectationDefinitionError(
                f"{parameter} must be a column name or iterable of names"
            ) from exc
    if not selected_values and not allow_empty:
        raise ExpectationDefinitionError(f"{parameter} must contain at least one name")
    if any(not isinstance(name, str) for name in selected_values):
        raise ExpectationDefinitionError(f"{parameter} names must be strings")
    selected = cast(tuple[str, ...], selected_values)
    if any(not name.strip() or name != name.strip() for name in selected):
        raise ExpectationDefinitionError(
            f"{parameter} names must be non-empty and have no outer whitespace"
        )
    normalized = [name.casefold() for name in selected]
    if len(set(normalized)) != len(normalized):
        raise ExpectationDefinitionError(
            f"{parameter} contains duplicate or case-equivalent names"
        )
    return selected


def _resolve_columns(
    dataframe: DataFrame, columns: str | Iterable[str], *, parameter: str
) -> tuple[str, ...]:
    requested = _normalize_names(columns, parameter=parameter)
    fields_by_name: dict[str, list[str]] = {}
    for name in dataframe.columns:
        fields_by_name.setdefault(name.casefold(), []).append(name)
    ambiguous = [name for name, values in fields_by_name.items() if len(values) > 1]
    if ambiguous:
        raise ExpectationDefinitionError(
            f"DataFrame contains duplicate or case-equivalent column names: {ambiguous!r}"
        )
    resolved: list[str] = []
    missing: list[str] = []
    for name in requested:
        actual = fields_by_name.get(name.casefold())
        if actual is None:
            missing.append(name)
        else:
            resolved.append(actual[0])
    if missing:
        raise ExpectationDefinitionError(
            f"{parameter} columns are not present in the DataFrame: {missing!r}"
        )
    return tuple(resolved)


def _normalize_mapping(
    values: Mapping[str, object] | None, *, parameter: str
) -> dict[str, object]:
    if values is None:
        return {}
    if not isinstance(values, Mapping):
        raise ExpectationDefinitionError(f"{parameter} must be a mapping")
    result: dict[str, object] = {}
    for name, value in values.items():
        normalized = _normalize_names(name, parameter=parameter)[0].casefold()
        if normalized in result:
            raise ExpectationDefinitionError(
                f"{parameter} contains duplicate or case-equivalent names"
            )
        result[normalized] = value
    return result


def _validate_null_policy(null_policy: str) -> None:
    if null_policy not in ("fail", "equal", "distinct"):
        raise ExpectationDefinitionError(
            "null_policy must be 'fail', 'equal', or 'distinct'"
        )


def _validate_row_bound(value: int | None, parameter: str) -> None:
    if value is not None and (
        isinstance(value, bool) or not isinstance(value, int) or value < 0
    ):
        raise ExpectationDefinitionError(f"{parameter} must be a non-negative integer")


def _quoted_col(functions: Any, name: str):
    return functions.col(f"`{name.replace('`', '``')}`")


def _any_null(functions: Any, columns: Iterable[str]):
    return reduce(
        or_,
        (_quoted_col(functions, name).isNull() for name in columns),
        functions.lit(False),
    )


def _internal_name(existing_names: Iterable[str], base: str) -> str:
    used = {name.casefold() for name in existing_names}
    candidate = base
    suffix = 1
    while candidate.casefold() in used:
        candidate = f"{base}_{suffix}"
        suffix += 1
    return candidate


def _next_internal_name(used_names: set[str], base: str) -> str:
    candidate = base
    suffix = 1
    while candidate.casefold() in used_names:
        candidate = f"{base}_{suffix}"
        suffix += 1
    used_names.add(candidate.casefold())
    return candidate


def _cardinality_violations(
    pairs: DataFrame,
    grouping_names: tuple[str, ...],
    count_name: str,
    value_name: str,
) -> DataFrame:
    from pyspark.sql import functions as F

    group_counts = pairs.groupBy(
        *(_quoted_col(F, name) for name in grouping_names)
    ).agg(F.count(F.lit(1)).alias(count_name))
    return group_counts.filter(_quoted_col(F, count_name) > 1).select(
        F.lit(1).cast("long").alias(value_name)
    )


def _collect_one(expectation: str, collect):
    try:
        return collect()
    except Exception as exc:
        if isinstance(exc, (ExpectationDefinitionError, ExpectationEvaluationError)):
            raise
        raise ExpectationEvaluationError(
            f"{expectation} expectation failed during Spark evaluation"
        ) from exc


__all__ = (
    "Cardinality",
    "ExpectationDefinitionError",
    "ExpectationEvaluationError",
    "ExpectationOutcome",
    "NullPolicy",
    "cardinality",
    "row_count",
    "schema_matches",
    "unique",
)
