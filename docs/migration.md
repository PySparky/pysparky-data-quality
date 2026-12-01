# Migration from the legacy Data Quality API

This package is an independently authored replacement for the Data Quality
surface in `pysparky-pyspark-helper`. The legacy repository retains its
CC0-1.0 license and history. This package contains no compatibility shims and
does not copy the legacy implementation or tests.

## Symbol map

| Legacy symbol | Replacement | Notes |
| --- | --- | --- |
| `ValidationRule` | `pysparky_data_quality.ValidationRule` | Keeps a named boolean `Column` expression and makes NULL handling explicit with `fail` or `pass`. |
| `DataValidator` | `pysparky_data_quality.DataValidator` | Stores an immutable ordered sequence of rules. |
| `DataValidator.from_dict` | Build `ValidationRule` values from mapping items, then pass them to `DataValidator` | Mapping order is retained; duplicate names are rejected. |
| `DataValidator.query_map` | `DataValidator.rules` | The replacement exposes ordered rule objects instead of a separate query-map representation. |
| `DataValidator.apply_conditions` | `DataValidator.annotate(df)` | Adds one Boolean result column per rule and stays lazy. Use `DataValidator.validate(df)` when aggregate counts and a report are needed. |
| `DataValidator.filter_valid` | `DataValidator.split(df)[0]` | Returns the valid partition lazily. |
| `DataValidator.filter_invalid` | `DataValidator.split(df)[1]` | Returns the invalid partition lazily. |
| `expect_type` | `expectations.schema_matches(df, data_types={column: type_name})` | Checks top-level schema metadata and returns an outcome instead of relying on an assertion. |
| `expect_unique` | `expectations.unique(df, columns, null_policy=...)` | Explicitly chooses `fail`, `equal`, or `distinct` handling for NULL keys. |
| `expect_criteria` | `rules.not_null` / `rules.between` plus `DataValidator` | Express reusable row predicates as named rules. Unsupported legacy criteria need an explicit native `Column` expression. |
| `expect_any_to_one` | `expectations.cardinality(df, source, target, relationship="many_to_one")` | Accepts scalar or composite source and target keys. |
| `expect_one_to_one` | `expectations.cardinality(df, source, target, relationship="one_to_one")` | Checks both directions and ignores duplicate source/target pairs. |

The replacement intentionally returns structured outcomes and reports rather
than raising an assertion when a data-quality condition fails. Invalid
definitions raise typed definition errors; Spark evaluation failures remain
distinct from failed checks.

## Action boundaries

- `ValidationRule` creation, `DataValidator` construction, `annotate`, and
  `split` only build lazy expressions or DataFrames.
- `DataValidator.validate(df)` explicitly runs one aggregate action for all
  row rules and returns row counts and failed-row counts. An empty validator
  returns an empty passing report without an action.
- `expectations.unique`, `row_count`, and `cardinality` each run an explicit
  aggregate action when called.
- `expectations.schema_matches` reads top-level schema metadata and never
  scans input rows.
- `ValidationReport.from_outcomes`, `from_errors`, `combine`, and `to_dict`
  only compose already evaluated results; they do not run Spark actions.

## Versioned report shape

`ValidationReport.to_dict()` returns a JSON-serializable object with
`schema_version: 1`, an aggregate `status`, and ordered `checks`. Each check
has an ID, scope (`row`, `dataset`, or `schema`), status (`passed`, `failed`,
or `error`), ordered metrics, optional NULL policy, violations, and an error
object when evaluation failed. A report with both failed checks and execution
errors has aggregate status `error`; individual check statuses remain intact.
Reports contain no collected data samples. Spark error messages may contain
query or environment diagnostics, so apply the same access controls as to
application logs.

```python
from pysparky_data_quality import DataValidator, ValidationRule, expectations
from pysparky_data_quality import ValidationReport
from pyspark.sql import functions as F

row_report = DataValidator(
    [ValidationRule("positive_amount", F.col("amount") > 0)]
).validate(dataframe)
unique_outcome = expectations.unique(dataframe, "record_id", null_policy="fail")
report = ValidationReport.combine(
    row_report,
    ValidationReport.from_outcomes(
        {"record_id_unique": ("dataset", unique_outcome)}
    ),
)
payload = report.to_dict()
```
