# Validation rules

The package provides named row-rule expressions, an immutable ordered registry, lazy row annotation/splitting, explicit dataset/schema expectations, and versioned aggregate validation reports.

## Define rules

The rule factories accept either a column name or a public PySpark Column expression. String column references get a stable default name. A Column expression requires a name because its source column cannot be recovered through a public API.

    from pysparky_data_quality import DataValidator, rules

    account_id = rules.not_null("account_id")
    age_range = rules.between("age", 0, 120, name="age_range")
    validator = DataValidator([account_id, age_range])

The not_null condition uses PySpark's public Column.isNotNull method. The between condition uses Column.between, whose lower and upper bounds are inclusive. Both return lazy boolean Column expressions.

## SQL NULL policy

PySpark boolean expressions follow SQL three-valued logic: a comparison with a NULL value can produce NULL rather than false. ValidationRule.condition exposes the original expression. Calling ValidationRule.predicate returns another Column that resolves NULL according to null_policy:

- fail (default): NULL becomes false, so the row fails the rule.
- pass: NULL becomes true, so the row passes the rule.

The not_null factory directly returns false for null input, so a null policy does not change its result. The pass option applies when a rule's condition itself evaluates to NULL, as with a nullable between input.

    range_check = rules.between("age", 0, 120)
    passed = range_check.predicate()
    projected = dataframe.select(passed.alias(range_check.name))

Constructing rules and projecting their predicates does not run a Spark action. Actions such as collect or write start computation. The public DataFrame.transform API can compose validation transformations without attaching methods to Spark classes.

## Annotate rows

`DataValidator.annotate(dataframe)` adds one Boolean column per rule. Each new column is named after its rule and contains the normalized predicate result: `true` means the row passes that rule, `false` means it fails. All input columns remain in their original order before the appended annotation columns.

Rule output names must not collide with existing input column names. The check is case-insensitive even when the active Spark session is configured as case-sensitive, so the same validator behaves consistently across Spark environments. Input schemas with duplicate or case-equivalent names are rejected when rules need to be added. Rule names that collide with each other under case-insensitive comparison are rejected as well.

```python
annotated = dataframe.transform(validator.annotate)
```

An empty validator returns the input DataFrame unchanged. Annotation only builds a projection; it does not evaluate the DataFrame.

## Split rows

`DataValidator.split(dataframe)` returns `(valid_dataframe, invalid_dataframe)`. It filters the original DataFrame, so both results preserve the input schema and do not add annotation columns. A row is valid only when every normalized rule predicate is true. The valid and invalid results are mutually exclusive and collectively exhaustive because `predicate()` resolves SQL NULL to Boolean according to each rule's `null_policy`.

An empty validator treats every row as valid (the empty conjunction is true). An empty input produces two empty DataFrames. Both transforms are lazy; calling `collect`, `count`, `show`, or writing either result is the caller's explicit action boundary.

## DataValidator registry

DataValidator accepts an iterable of ValidationRule objects and stores an ordered tuple. It rejects non-rule values and duplicate names. with_rule returns a new DataValidator with the rule appended; the original instance remains unchanged. Empty registries are allowed.

Rule names must be non-empty strings without leading or trailing whitespace. The registry checks exact duplicate names. The annotation API additionally rejects names that collide under case-insensitive comparison with each other or with an input column.

## Dataset expectations

Import `expectations` from the package to run a named check directly. Each call returns an immutable `ExpectationOutcome` with `passed`, ordered serializable `metrics`, and human-readable `violations`. A failed check is a normal result; an invalid definition raises `ExpectationDefinitionError`, and a failed Spark action raises `ExpectationEvaluationError` with the original exception chained as its cause.

```python
from pysparky_data_quality import expectations

unique_result = expectations.unique(
    dataframe,
    ["tenant_id", "account_id"],
    null_policy="fail",
)
if not unique_result.passed:
    print(dict(unique_result.metrics), unique_result.violations)

size_result = expectations.row_count(dataframe, min_rows=1, max_rows=1_000_000)
```

`unique(dataframe, columns, null_policy=...)` accepts one name or a sequence of names. A string is treated as one column, never as an iterable of characters. The NULL policies are:

- `fail`: any row with a NULL key fails the expectation; duplicate groups are still measured.
- `equal`: NULL key values participate in duplicate grouping as equal values.
- `distinct`: rows with any NULL key component are excluded from duplicate detection.

The outcome reports `duplicate_key_groups`, `null_key_rows`, and the selected NULL policy. One grouped aggregate computes these metrics. `row_count` uses inclusive `min_rows`/`max_rows` bounds and returns the actual count; an empty DataFrame has a row count of zero.

`cardinality(dataframe, source, target, relationship=..., null_policy=...)` checks mappings between source and target key sets in one DataFrame. `many_to_one` requires each source key to map to at most one target key; `one_to_many` applies the reverse constraint; `one_to_one` enforces both. Source/target keys can each be a string or a sequence. Exact duplicate source/target pairs do not violate cardinality. NULL policies use the same rules as `unique`. Each dataset function runs one explicit aggregate action when called; it is never triggered by importing the package or constructing row rules.

## Schema expectations

`expectations.schema_matches(...)` compares top-level schema metadata without scanning rows or triggering a DataFrame action:

```python
schema_result = expectations.schema_matches(
    dataframe,
    required_columns=["account_id", "created_at"],
    forbidden_columns=["legacy_id"],
    data_types={"account_id": "integer", "created_at": "timestamp"},
    nullable={"account_id": False},
)
```

Type values may be canonical PySpark `DataType.typeName()` strings or PySpark `DataType` instances. Required, forbidden, type, and nullability names are compared case-insensitively. Missing expected fields, forbidden fields, type mismatches, and nullability mismatches appear in `violations`. Duplicate or case-equivalent input schema names make the check fail as ambiguous. Nested schema matching is unsupported; expected array, map, and struct types raise `ExpectationDefinitionError` rather than receiving a partial check.

`schema_matches` runs when explicitly called, but it only reads `dataframe.schema`; it does not scan rows. Dataset expectations are explicit actions, while schema expectations use metadata. `DataValidator.validate` evaluates every row rule in one aggregate action and returns a versioned `ValidationReport`; an empty validator returns an empty report without scanning rows. Use `ValidationReport.from_outcomes` and `ValidationReport.combine` to add already evaluated dataset/schema results without triggering another action. See the [migration guide](migration.md) for the version 1 report shape and exact action boundaries.

## References

- [Column.isNotNull](https://spark.apache.org/docs/3.5.8/api/python/reference/pyspark.sql/api/pyspark.sql.Column.isNotNull.html)
- [Column.between](https://spark.apache.org/docs/3.5.8/api/python/reference/pyspark.sql/api/pyspark.sql.Column.between.html)
- [DataFrame.transform](https://spark.apache.org/docs/3.5.8/api/python/reference/pyspark.sql/api/pyspark.sql.DataFrame.transform.html)
- [DataFrame.filter](https://spark.apache.org/docs/3.5.8/api/python/reference/pyspark.sql/api/pyspark.sql.DataFrame.filter.html)
- [DataFrame.groupBy](https://spark.apache.org/docs/3.5.8/api/python/reference/pyspark.sql/api/pyspark.sql.DataFrame.groupBy.html)
- [GroupedData.agg](https://spark.apache.org/docs/3.5.8/api/python/reference/pyspark.sql/api/pyspark.sql.GroupedData.agg.html)
- [StructField](https://spark.apache.org/docs/3.5.8/api/python/reference/pyspark.sql/api/pyspark.sql.types.StructField.html)
- [DataType.typeName](https://spark.apache.org/docs/3.5.8/api/python/reference/pyspark.sql/api/pyspark.sql.types.DataType.html)
- [DataFrame laziness and actions](https://spark.apache.org/docs/3.5.8/api/python/getting_started/quickstart_df.html)
