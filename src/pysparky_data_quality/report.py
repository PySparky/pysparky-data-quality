"""Versioned, serializable results from explicit validation checks."""

from __future__ import annotations

import math
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Literal

from .expectations import ExpectationOutcome

Scope = Literal["row", "dataset", "schema"]
CheckStatus = Literal["passed", "failed", "error"]
ReportStatus = Literal["passed", "failed", "error"]
MetricValue = int | float | str | bool


@dataclass(frozen=True, slots=True)
class CheckResult:
    """Serializable status and metrics for one named validation check."""

    check_id: str
    scope: Scope
    status: CheckStatus
    metrics: tuple[tuple[str, MetricValue], ...] = ()
    null_policy: str | None = None
    violations: tuple[str, ...] = ()
    error_type: str | None = None
    error_message: str | None = None

    def __post_init__(self) -> None:
        _require_text(self.check_id, "check_id")
        if self.scope not in ("row", "dataset", "schema"):
            raise ValueError("scope must be 'row', 'dataset', or 'schema'")
        if self.status not in ("passed", "failed", "error"):
            raise ValueError("status must be 'passed', 'failed', or 'error'")
        if self.null_policy is not None and not isinstance(self.null_policy, str):
            raise TypeError("null_policy must be a string or None")

        metrics = tuple(self.metrics)
        seen_metric_names: set[str] = set()
        for entry in metrics:
            if not isinstance(entry, tuple) or len(entry) != 2:
                raise TypeError("metrics must be an ordered tuple of key/value pairs")
            key, value = entry
            _require_text(key, "metric name")
            if key in seen_metric_names:
                raise ValueError(f"duplicate metric name: {key!r}")
            if not isinstance(value, (int, float, str, bool)):
                raise TypeError("metric values must be JSON scalar values")
            if isinstance(value, float) and not math.isfinite(value):
                raise ValueError("metric float values must be finite")
            seen_metric_names.add(key)
        object.__setattr__(self, "metrics", metrics)

        violations = tuple(self.violations)
        if any(not isinstance(item, str) for item in violations):
            raise TypeError("violations must contain only strings")
        object.__setattr__(self, "violations", violations)

        if self.status == "error":
            _require_text(self.error_type, "error_type")
            if not isinstance(self.error_message, str):
                raise TypeError("error_message must be a string for an error result")
        elif self.error_type is not None or self.error_message is not None:
            raise ValueError("error details are only valid when status is 'error'")

    @classmethod
    def from_outcome(
        cls, check_id: str, scope: Scope, outcome: ExpectationOutcome
    ) -> CheckResult:
        """Convert an already evaluated dataset/schema outcome without I/O."""
        metrics = tuple(outcome.metrics)
        values = dict(metrics)
        policy = values.get("null_policy")
        return cls(
            check_id=check_id,
            scope=scope,
            status="passed" if outcome.passed else "failed",
            metrics=metrics,
            null_policy=policy if isinstance(policy, str) else None,
            violations=outcome.violations,
        )

    @classmethod
    def from_error(cls, check_id: str, scope: Scope, error: Exception) -> CheckResult:
        """Create an execution-error result without collecting input rows."""
        message = str(error) or "validation evaluation failed"
        return cls(
            check_id=check_id,
            scope=scope,
            status="error",
            error_type=type(error).__name__,
            error_message=message,
        )

    def to_dict(self) -> dict[str, object]:
        """Return this result as JSON-serializable built-in values."""
        return {
            "check_id": self.check_id,
            "scope": self.scope,
            "status": self.status,
            "metrics": dict(self.metrics),
            "null_policy": self.null_policy,
            "violations": list(self.violations),
            "error": (
                {"type": self.error_type, "message": self.error_message}
                if self.status == "error"
                else None
            ),
        }


@dataclass(frozen=True, slots=True)
class ValidationReport:
    """Immutable versioned collection of row, dataset, and schema results.

    Version 1 uses JSON scalar metrics, ordered checks, and no raw row samples.
    """

    checks: tuple[CheckResult, ...] = ()
    schema_version: int = 1

    def __post_init__(self) -> None:
        if (
            isinstance(self.schema_version, bool)
            or not isinstance(self.schema_version, int)
            or self.schema_version != 1
        ):
            raise ValueError("schema_version must be 1")
        checks = tuple(self.checks)
        if any(not isinstance(check, CheckResult) for check in checks):
            raise TypeError("checks must contain only CheckResult values")
        check_ids = [check.check_id for check in checks]
        if len(set(check_ids)) != len(check_ids):
            raise ValueError("check IDs must be unique within a report")
        object.__setattr__(self, "checks", checks)

    @property
    def status(self) -> ReportStatus:
        """Return aggregate status, preserving execution errors distinctly."""
        if any(check.status == "error" for check in self.checks):
            return "error"
        if any(check.status == "failed" for check in self.checks):
            return "failed"
        return "passed"

    @property
    def passed(self) -> bool:
        """Whether the report contains no failed or errored checks."""
        return self.status == "passed"

    @classmethod
    def from_outcomes(
        cls,
        outcomes: Mapping[str, tuple[Scope, ExpectationOutcome]],
    ) -> ValidationReport:
        """Compose named, already evaluated expectation outcomes without I/O."""
        return cls(
            checks=tuple(
                CheckResult.from_outcome(check_id, scope, outcome)
                for check_id, (scope, outcome) in outcomes.items()
            )
        )

    @classmethod
    def from_errors(
        cls, errors: Mapping[str, tuple[Scope, Exception]]
    ) -> ValidationReport:
        """Compose captured execution errors without retrying the checks."""
        return cls(
            checks=tuple(
                CheckResult.from_error(check_id, scope, error)
                for check_id, (scope, error) in errors.items()
            )
        )

    @classmethod
    def combine(cls, *reports: ValidationReport) -> ValidationReport:
        """Combine reports in argument order, rejecting duplicate check IDs."""
        return cls(checks=tuple(check for report in reports for check in report.checks))

    def to_dict(self) -> dict[str, object]:
        """Return a stable versioned structure suitable for JSON encoding."""
        return {
            "schema_version": self.schema_version,
            "status": self.status,
            "checks": [check.to_dict() for check in self.checks],
        }


def _require_text(value: object, description: str) -> None:
    if not isinstance(value, str):
        raise TypeError(f"{description} must be a string")
    if not value.strip() or value != value.strip():
        raise ValueError(f"{description} must be non-empty with no outer whitespace")


__all__ = (
    "CheckResult",
    "CheckStatus",
    "MetricValue",
    "ReportStatus",
    "Scope",
    "ValidationReport",
)
