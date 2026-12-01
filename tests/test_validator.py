import pytest
from pyspark.sql import functions as F

from pysparky_data_quality import DataValidator, ValidationRule, rules


def test_validator_preserves_rule_order_and_exposes_a_tuple(spark) -> None:
    first = rules.not_null("account_id")
    second = rules.between("age", 0, 120)
    validator = DataValidator([first, second])

    assert isinstance(validator.rules, tuple)
    assert [rule.name for rule in validator.rules] == [
        "not_null:account_id",
        "between:age",
    ]


def test_validator_rejects_duplicate_names(spark) -> None:
    first = ValidationRule("same", F.col("a").isNotNull())
    second = ValidationRule("same", F.col("b").isNotNull())

    with pytest.raises(ValueError, match="duplicate validation rule name"):
        DataValidator([first, second])


def test_with_rule_returns_a_new_validator(spark) -> None:
    first = rules.not_null("account_id")
    second = rules.between("age", 0, 120)
    original = DataValidator([first])

    extended = original.with_rule(second)

    assert [rule.name for rule in original.rules] == ["not_null:account_id"]
    assert [rule.name for rule in extended.rules] == [
        "not_null:account_id",
        "between:age",
    ]


def test_validator_rejects_non_rule_values(spark) -> None:
    rule = rules.not_null("account_id")

    with pytest.raises(TypeError, match="only ValidationRule objects"):
        DataValidator([rule, object()])  # type: ignore[list-item]


def test_empty_validator_is_valid() -> None:
    assert DataValidator().rules == ()
