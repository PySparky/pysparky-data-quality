import json
from dataclasses import FrozenInstanceError

import pytest
from py4j.protocol import Py4JError
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from pysparky_data_quality import (
    CheckResult,
    DataValidator,
    ValidationReport,
    ValidationRule,
    expectations,
)


def test_validate_reports_ordered_row_metrics_and_null_policy(spark) -> None:
    dataframe = spark.createDataFrame([(1,), (0,), (None,)], schema="value INT")
    validator = DataValidator(
        [
            ValidationRule("positive", F.col("value") > 0),
            ValidationRule("positive_or_null", F.col("value") > 0, "pass"),
        ]
    )

    report = validator.validate(dataframe)

    assert report.schema_version == 1
    assert report.status == "failed"
    assert report.passed is False
    assert [check.check_id for check in report.checks] == [
        "positive",
        "positive_or_null",
    ]
    assert report.checks[0].scope == "row"
    assert report.checks[0].status == "failed"
    assert dict(report.checks[0].metrics) == {
        "row_count": 3,
        "passed_rows": 1,
        "failed_rows": 2,
    }
    assert report.checks[0].null_policy == "fail"
    assert report.checks[1].status == "failed"
    assert dict(report.checks[1].metrics)["failed_rows"] == 1
    assert report.checks[1].null_policy == "pass"


def test_validate_uses_one_aggregate_action_for_all_rules(spark, monkeypatch) -> None:
    dataframe = spark.createDataFrame([(1,), (2,)], schema="value INT")
    validator = DataValidator(
        [
            ValidationRule("positive", F.col("value") > 0),
            ValidationRule("even", F.col("value") % 2 == 0),
        ]
    )
    original_collect = DataFrame.collect
    calls = 0

    def count_collect(frame):
        nonlocal calls
        calls += 1
        return original_collect(frame)

    with monkeypatch.context() as patcher:
        patcher.setattr(DataFrame, "collect", count_collect)
        report = validator.validate(dataframe)

    assert calls == 1
    assert len(report.checks) == 2


def test_validate_reports_zero_counts_for_empty_input(spark) -> None:
    dataframe = spark.createDataFrame([], schema="value INT")
    validator = DataValidator([ValidationRule("positive", F.col("value") > 0)])

    report = validator.validate(dataframe)

    assert report.status == "passed"
    assert dict(report.checks[0].metrics) == {
        "row_count": 0,
        "passed_rows": 0,
        "failed_rows": 0,
    }


def test_empty_validator_returns_empty_report_without_action(
    spark, monkeypatch
) -> None:
    dataframe = spark.createDataFrame([(1,)], schema="value INT")

    def fail_action(*args, **kwargs):
        raise AssertionError("empty validator unexpectedly scanned rows")

    with monkeypatch.context() as patcher:
        patcher.setattr(DataFrame, "collect", fail_action)
        report = DataValidator().validate(dataframe)

    assert report.status == "passed"
    assert report.passed is True
    assert report.checks == ()


def test_validate_records_spark_errors_separately_from_failed_checks(
    spark, monkeypatch
) -> None:
    dataframe = spark.createDataFrame([(1,)], schema="value INT")
    validator = DataValidator([ValidationRule("positive", F.col("value") > 0)])

    def fail_action(*args, **kwargs):
        raise Py4JError("injected Spark evaluation failure")

    with monkeypatch.context() as patcher:
        patcher.setattr(DataFrame, "collect", fail_action)
        report = validator.validate(dataframe)

    assert report.status == "error"
    assert report.checks[0].status == "error"
    assert report.checks[0].error_type == "Py4JError"
    assert report.checks[0].error_message == "injected Spark evaluation failure"


def test_report_composes_expectations_and_serializes_in_order(spark) -> None:
    dataframe = spark.createDataFrame([(1,), (1,), (None,)], schema="id INT")
    duplicate_result = expectations.unique(dataframe, "id", null_policy="fail")
    schema_result = expectations.schema_matches(
        dataframe, required_columns="id", nullable={"id": False}
    )
    dataset = ValidationReport.from_outcomes(
        {"unique-id": ("dataset", duplicate_result)}
    )
    schema = ValidationReport.from_outcomes({"id-schema": ("schema", schema_result)})

    report = ValidationReport.combine(dataset, schema)
    payload = report.to_dict()

    assert report.status == "failed"
    assert [check.scope for check in report.checks] == ["dataset", "schema"]
    assert report.checks[0].null_policy == "fail"
    assert payload["schema_version"] == 1
    assert payload["status"] == "failed"
    assert [check["check_id"] for check in payload["checks"]] == [
        "unique-id",
        "id-schema",
    ]
    assert json.loads(json.dumps(payload)) == payload


def test_report_composition_does_not_run_spark_actions(spark, monkeypatch) -> None:
    dataframe = spark.createDataFrame([(1,)], schema="id INT")
    outcome = expectations.unique(dataframe, "id")

    def fail_action(*args, **kwargs):
        raise AssertionError("report composition unexpectedly ran a Spark action")

    with monkeypatch.context() as patcher:
        patcher.setattr(DataFrame, "collect", fail_action)
        report = ValidationReport.from_outcomes({"unique-id": ("dataset", outcome)})
        combined = ValidationReport.combine(report)
        payload = combined.to_dict()

    assert payload["status"] == "passed"


def test_report_error_composition_and_validation() -> None:
    report = ValidationReport.from_errors(
        {"row-rules": ("row", RuntimeError("Spark action failed"))}
    )

    assert report.status == "error"
    assert report.checks[0].error_type == "RuntimeError"
    assert report.checks[0].to_dict()["error"] == {
        "type": "RuntimeError",
        "message": "Spark action failed",
    }
    with pytest.raises(FrozenInstanceError):
        report.checks[0].status = "passed"  # type: ignore[misc]
    with pytest.raises(ValueError, match="schema_version"):
        ValidationReport(schema_version=2)
    with pytest.raises(ValueError, match="unique"):
        ValidationReport.combine(report, report)
    with pytest.raises(ValueError, match="scope"):
        CheckResult(check_id="bad-scope", scope="other", status="passed")  # type: ignore[arg-type]
