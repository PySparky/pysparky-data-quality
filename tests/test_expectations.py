from dataclasses import FrozenInstanceError

import pytest
from pyspark.sql import DataFrame
from pyspark.sql.types import IntegerType, StringType, StructField, StructType

from pysparky_data_quality import expectations
from pysparky_data_quality.expectations import (
    ExpectationDefinitionError,
    ExpectationEvaluationError,
    ExpectationOutcome,
)


def test_unique_supports_composite_keys_and_null_policies(spark) -> None:
    dataframe = spark.createDataFrame(
        [(1, "a"), (1, "a"), (1, None), (1, None)],
        schema="tenant INT, key STRING",
    )

    equal = expectations.unique(dataframe, ["tenant", "key"], null_policy="equal")
    distinct = expectations.unique(dataframe, ["tenant", "key"], null_policy="distinct")
    fail = expectations.unique(
        dataframe.filter("key IS NULL"), "key", null_policy="fail"
    )

    assert isinstance(equal, ExpectationOutcome)
    assert equal.passed is False
    assert dict(equal.metrics) == {
        "duplicate_key_groups": 2,
        "null_key_rows": 2,
        "null_policy": "equal",
    }
    assert distinct.passed is False
    assert dict(distinct.metrics)["duplicate_key_groups"] == 1
    assert dict(distinct.metrics)["null_key_rows"] == 2
    assert fail.passed is False
    assert dict(fail.metrics)["duplicate_key_groups"] == 1
    assert dict(fail.metrics)["null_key_rows"] == 2


def test_unique_treats_a_string_as_one_column_name(spark) -> None:
    dataframe = spark.createDataFrame([(1,), (2,)], schema="id INT")

    result = expectations.unique(dataframe, "id")

    assert result.passed is True
    assert dict(result.metrics)["duplicate_key_groups"] == 0


def test_unique_null_fail_policy_fails_without_duplicate_keys(spark) -> None:
    dataframe = spark.createDataFrame([(1,), (None,)], schema="id INT")

    fail = expectations.unique(dataframe, "id", null_policy="fail")
    equal = expectations.unique(dataframe, "id", null_policy="equal")
    distinct = expectations.unique(dataframe, "id", null_policy="distinct")

    assert fail.passed is False
    assert dict(fail.metrics)["duplicate_key_groups"] == 0
    assert dict(fail.metrics)["null_key_rows"] == 1
    assert equal.passed is True
    assert distinct.passed is True


def test_row_count_uses_inclusive_bounds_and_handles_empty_input(spark) -> None:
    dataframe = spark.createDataFrame([(1,), (2,)], schema="id INT")
    empty = spark.createDataFrame([], schema="id INT")

    passed = expectations.row_count(dataframe, min_rows=2, max_rows=2)
    failed = expectations.row_count(dataframe, max_rows=1)
    empty_result = expectations.row_count(empty, min_rows=0)

    assert passed.passed is True
    assert dict(passed.metrics) == {"row_count": 2}
    assert failed.passed is False
    assert empty_result.passed is True
    assert dict(empty_result.metrics) == {"row_count": 0}


def test_cardinality_checks_relationship_direction_and_duplicate_pairs(spark) -> None:
    many_to_one_frame = spark.createDataFrame(
        [(1, "a"), (2, "a"), (3, "b")],
        schema="source INT, target STRING",
    )
    one_to_one_frame = spark.createDataFrame(
        [(1, "a"), (1, "a"), (2, "b")],
        schema="source INT, target STRING",
    )

    many_to_one = expectations.cardinality(
        many_to_one_frame, "source", "target", relationship="many_to_one"
    )
    one_to_many = expectations.cardinality(
        many_to_one_frame, "source", "target", relationship="one_to_many"
    )
    one_to_one_failure = expectations.cardinality(
        many_to_one_frame, "source", "target", relationship="one_to_one"
    )
    one_to_one = expectations.cardinality(
        one_to_one_frame, "source", "target", relationship="one_to_one"
    )

    assert many_to_one.passed is True
    assert one_to_many.passed is False
    assert dict(one_to_many.metrics)["violating_key_groups"] == 1
    assert one_to_one_failure.passed is False
    assert one_to_one.passed is True


def test_cardinality_supports_composite_keys_and_null_policy(spark) -> None:
    dataframe = spark.createDataFrame(
        [(1, 1, "a"), (1, 2, "b"), (None, 1, "x"), (None, 2, "y")],
        schema="tenant INT, source INT, target STRING",
    )

    distinct = expectations.cardinality(
        dataframe,
        ["tenant", "source"],
        "target",
        relationship="one_to_one",
        null_policy="distinct",
    )
    equal = expectations.cardinality(
        dataframe,
        "tenant",
        "target",
        relationship="many_to_one",
        null_policy="equal",
    )
    fail = expectations.cardinality(
        dataframe,
        ["tenant", "source"],
        "target",
        relationship="one_to_one",
        null_policy="fail",
    )

    assert distinct.passed is True
    assert dict(distinct.metrics)["null_key_rows"] == 2
    assert equal.passed is False
    assert dict(equal.metrics)["violating_key_groups"] == 2
    assert fail.passed is False
    assert dict(fail.metrics)["violating_key_groups"] == 0
    assert dict(fail.metrics)["null_key_rows"] == 2


def test_schema_matches_top_level_names_types_and_nullability(spark) -> None:
    dataframe = spark.createDataFrame(
        [],
        schema=StructType(
            [
                StructField("id", IntegerType(), nullable=False),
                StructField("name", StringType(), nullable=True),
                StructField("extra", StringType(), nullable=True),
            ]
        ),
    )

    passed = expectations.schema_matches(
        dataframe,
        required_columns=["id", "name"],
        forbidden_columns=["removed"],
        data_types={"id": "integer", "name": StringType()},
        nullable={"id": False, "name": True},
    )
    failed = expectations.schema_matches(
        dataframe,
        required_columns=["missing"],
        forbidden_columns=["extra"],
        data_types={"id": "string"},
        nullable={"id": True},
    )

    assert passed.passed is True
    assert dict(passed.metrics)["column_count"] == 3
    assert failed.passed is False
    assert dict(failed.metrics) == {
        "column_count": 3,
        "ambiguous_column_groups": 0,
        "missing_columns": 1,
        "forbidden_columns": 1,
        "data_type_mismatches": 1,
        "nullability_mismatches": 1,
    }
    assert len(failed.violations) == 4


def test_schema_matches_rejects_ambiguous_columns(spark) -> None:
    dataframe = spark.createDataFrame(
        [(1, 2)],
        schema=StructType(
            [
                StructField("id", IntegerType(), nullable=False),
                StructField("ID", IntegerType(), nullable=False),
            ]
        ),
    )

    result = expectations.schema_matches(dataframe)

    assert result.passed is False
    assert dict(result.metrics)["ambiguous_column_groups"] == 1
    assert "ambiguous case-equivalent" in result.violations[0]


def test_schema_matches_does_not_run_dataframe_actions(spark, monkeypatch) -> None:
    dataframe = spark.createDataFrame([(1,)], schema="id INT")

    def fail_action(*args, **kwargs):
        raise AssertionError("schema expectation scanned DataFrame rows")

    with monkeypatch.context() as patcher:
        for method_name in ("collect", "count", "show", "toPandas"):
            patcher.setattr(DataFrame, method_name, fail_action)
        result = expectations.schema_matches(
            dataframe, required_columns="id", data_types={"id": "integer"}
        )

    assert result.passed is True


def test_expectation_definition_errors_are_typed(spark) -> None:
    dataframe = spark.createDataFrame([(1,)], schema="id INT")

    with pytest.raises(
        ExpectationDefinitionError, match="at least one row-count bound"
    ):
        expectations.row_count(dataframe)
    with pytest.raises(ExpectationDefinitionError, match="min_rows"):
        expectations.row_count(dataframe, min_rows=-1)
    with pytest.raises(ExpectationDefinitionError, match="not present"):
        expectations.unique(dataframe, "missing")
    with pytest.raises(ExpectationDefinitionError, match="nested schema"):
        expectations.schema_matches(dataframe, data_types={"id": "array"})


def test_spark_action_failures_are_wrapped_and_outcomes_are_immutable(
    spark, monkeypatch
) -> None:
    dataframe = spark.createDataFrame([(1,)], schema="id INT")

    def fail_action(*args, **kwargs):
        raise RuntimeError("injected Spark action failure")

    with monkeypatch.context() as patcher:
        patcher.setattr(DataFrame, "collect", fail_action)
        with pytest.raises(ExpectationEvaluationError, match="Spark evaluation"):
            expectations.row_count(dataframe, min_rows=1)

    result = ExpectationOutcome(passed=True)
    with pytest.raises(FrozenInstanceError):
        result.passed = False  # type: ignore[misc]
