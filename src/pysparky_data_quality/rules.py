"""Factories for reusable, lazy PySpark row-rule expressions."""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

from .validation import NullPolicy, ValidationRule

if TYPE_CHECKING:
    from pyspark.sql import Column


def _as_column(value: str | Column) -> Column:
    from pyspark.sql import Column
    from pyspark.sql import functions as F

    if isinstance(value, str):
        if not value.strip():
            raise ValueError("column name must not be empty")
        return F.col(value)
    if not isinstance(value, Column):
        raise TypeError("column must be a column name or PySpark Column")
    return value


def _rule_name(kind: str, column: str | Column, name: str | None) -> str:
    if name is not None:
        return name
    if isinstance(column, str):
        return f"{kind}:{column}"
    raise ValueError("name is required when column is a PySpark Column expression")


def not_null(column: str | Column, *, name: str | None = None) -> ValidationRule:
    """Create a rule that fails when the named column is SQL NULL.

    String column references receive a stable default rule name. A Column
    expression requires an explicit name because its source column cannot be
    inferred through a public PySpark API.
    """
    expression = _as_column(column)
    return ValidationRule(
        name=_rule_name("not_null", column, name),
        condition=expression.isNotNull(),
    )


def between(
    column: str | Column,
    lower: Any,
    upper: Any,
    *,
    name: str | None = None,
    null_policy: NullPolicy = "fail",
) -> ValidationRule:
    """Create an inclusive lower/upper-bound rule for a PySpark column.

    NULL input produces a SQL NULL condition. The default policy treats that
    result as a failure; ``null_policy="pass"`` explicitly allows it.
    """
    if lower is None or upper is None:
        raise ValueError("between bounds must not be None")

    expression = _as_column(column)
    return ValidationRule(
        name=_rule_name("between", column, name),
        condition=expression.between(lower, upper),
        null_policy=null_policy,
    )


__all__ = ("between", "not_null")
