import pytest
from pyspark.sql import functions as F

from pysparky_data_quality import rules


def test_not_null_returns_false_for_null_values(spark) -> None:
    frame = spark.createDataFrame([(None,), (1,)], ["value"])
    rule = rules.not_null("value")

    rows = frame.select(rule.condition.alias("passed")).collect()

    assert rule.name == "not_null:value"
    assert [row.passed for row in rows] == [False, True]


def test_between_uses_inclusive_bounds_and_fails_null_by_default(spark) -> None:
    frame = spark.createDataFrame([(None,), (0,), (1,), (5,), (6,)], ["value"])
    rule = rules.between("value", 1, 5)

    rows = frame.select(
        rule.condition.alias("raw"), rule.predicate().alias("passed")
    ).collect()

    assert rule.name == "between:value"
    assert [(row.raw, row.passed) for row in rows] == [
        (None, False),
        (False, False),
        (True, True),
        (True, True),
        (False, False),
    ]


def test_between_can_explicitly_allow_null_condition_results(spark) -> None:
    frame = spark.createDataFrame([(None,), (2,)], ["value"])
    rule = rules.between("value", 1, 3, null_policy="pass")

    rows = frame.select(rule.predicate().alias("passed")).collect()

    assert [row.passed for row in rows] == [True, True]


def test_column_expression_requires_explicit_rule_name(spark) -> None:
    with pytest.raises(ValueError, match="name is required"):
        rules.not_null(F.col("value"))

    rule = rules.not_null(F.col("value"), name="value_present")
    assert rule.name == "value_present"


def test_empty_column_and_none_bounds_are_rejected() -> None:
    with pytest.raises(ValueError, match="column name must not be empty"):
        rules.not_null(" ")

    with pytest.raises(ValueError, match="bounds must not be None"):
        rules.between("value", None, 5)


def test_invalid_null_policy_is_rejected(spark) -> None:
    with pytest.raises(ValueError, match="null_policy must be either"):
        rules.between("value", 1, 5, null_policy="ignore")  # type: ignore[arg-type]
