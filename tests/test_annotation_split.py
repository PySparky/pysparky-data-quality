import pytest
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from pysparky_data_quality import DataValidator, ValidationRule, rules


def test_annotate_appends_named_boolean_columns_and_composes_with_transform(
    spark,
) -> None:
    dataframe = spark.createDataFrame(
        [(1, 20), (2, None), (None, 200)],
        schema="account_id INT, age INT",
    )
    validator = DataValidator(
        [
            rules.not_null("account_id"),
            rules.between("age", 0, 120, name="age_range"),
        ]
    )

    annotated = dataframe.transform(validator.annotate)

    assert annotated.columns == [
        "account_id",
        "age",
        "not_null:account_id",
        "age_range",
    ]
    results = {
        row.account_id: (row["not_null:account_id"], row.age_range)
        for row in annotated.collect()
    }
    assert results == {
        1: (True, True),
        2: (True, False),
        None: (False, False),
    }


def test_annotate_honors_pass_null_policy(spark) -> None:
    dataframe = spark.createDataFrame([(None,), (10,)], schema="age INT")
    validator = DataValidator([rules.between("age", 0, 20, null_policy="pass")])

    rows = {
        row.age: row["between:age"] for row in validator.annotate(dataframe).collect()
    }

    assert rows == {None: True, 10: True}


def test_annotate_rejects_case_insensitive_input_collision(spark) -> None:
    dataframe = spark.createDataFrame([(1,)], schema="ACCOUNT_ID INT")
    validator = DataValidator([ValidationRule("account_id", F.lit(True))])

    with pytest.raises(ValueError, match="collide with input columns"):
        validator.annotate(dataframe)


def test_annotate_rejects_rule_names_that_collide_by_case(spark) -> None:
    dataframe = spark.createDataFrame([(1,)], schema="account_id INT")
    validator = DataValidator(
        [
            ValidationRule("range", F.lit(True)),
            ValidationRule("RANGE", F.lit(False)),
        ]
    )

    with pytest.raises(ValueError, match="collide under case-insensitive"):
        validator.annotate(dataframe)


def test_split_uses_null_policy_and_returns_a_disjoint_exhaustive_partition(
    spark,
) -> None:
    dataframe = spark.createDataFrame(
        [(1, 20), (2, None), (3, 200)],
        schema="account_id INT, age INT",
    )
    validator = DataValidator(
        [
            rules.not_null("account_id"),
            rules.between("age", 0, 120, name="age_range"),
        ]
    )

    valid, invalid = validator.split(dataframe)
    valid_ids = {row.account_id for row in valid.collect()}
    invalid_ids = {row.account_id for row in invalid.collect()}

    assert valid.columns == dataframe.columns
    assert invalid.columns == dataframe.columns
    assert valid_ids == {1}
    assert invalid_ids == {2, 3}
    assert valid_ids.isdisjoint(invalid_ids)
    assert valid_ids | invalid_ids == {1, 2, 3}


def test_split_can_allow_null_conditions(spark) -> None:
    dataframe = spark.createDataFrame([(1, None), (2, 10)], schema="id INT, age INT")
    validator = DataValidator([rules.between("age", 0, 20, null_policy="pass")])

    valid, invalid = validator.split(dataframe)

    assert {row.id for row in valid.collect()} == {1, 2}
    assert invalid.collect() == []


def test_empty_input_produces_empty_annotated_and_split_dataframes(spark) -> None:
    dataframe = spark.createDataFrame([], schema="account_id INT, age INT")
    validator = DataValidator([rules.not_null("account_id")])

    annotated = validator.annotate(dataframe)
    valid, invalid = validator.split(dataframe)

    assert annotated.columns == ["account_id", "age", "not_null:account_id"]
    assert annotated.collect() == []
    assert valid.columns == dataframe.columns
    assert invalid.columns == dataframe.columns
    assert valid.collect() == []
    assert invalid.collect() == []


def test_empty_validator_leaves_rows_valid_and_adds_no_annotation_columns(
    spark,
) -> None:
    dataframe = spark.createDataFrame([(1,), (2,)], schema="account_id INT")
    validator = DataValidator()

    annotated = validator.annotate(dataframe)
    valid, invalid = validator.split(dataframe)

    assert annotated.columns == dataframe.columns
    assert [row.account_id for row in valid.collect()] == [1, 2]
    assert invalid.collect() == []


def test_annotate_and_split_do_not_run_dataframe_actions(spark, monkeypatch) -> None:
    dataframe = spark.createDataFrame([(1, 10), (2, None)], schema="id INT, age INT")
    validator = DataValidator([rules.between("age", 0, 20)])

    def fail_action(*args, **kwargs):
        raise AssertionError("validation transformation ran a DataFrame action")

    with monkeypatch.context() as patcher:
        for method_name in ("collect", "count", "show", "toPandas"):
            patcher.setattr(DataFrame, method_name, fail_action)

        annotated = dataframe.transform(validator.annotate)
        valid, invalid = validator.split(dataframe)

        assert annotated.columns[-1] == "between:age"
        assert valid.columns == dataframe.columns
        assert invalid.columns == dataframe.columns
