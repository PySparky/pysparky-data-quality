# Validation rules

The package provides named row-rule expressions, an immutable ordered registry, lazy row annotation, and lazy valid/invalid splitting. Dataset/schema checks and structured validation reports remain future work.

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

## References

- [Column.isNotNull](https://spark.apache.org/docs/3.5.8/api/python/reference/pyspark.sql/api/pyspark.sql.Column.isNotNull.html)
- [Column.between](https://spark.apache.org/docs/3.5.8/api/python/reference/pyspark.sql/api/pyspark.sql.Column.between.html)
- [DataFrame.transform](https://spark.apache.org/docs/3.5.8/api/python/reference/pyspark.sql/api/pyspark.sql.DataFrame.transform.html)
- [DataFrame.filter](https://spark.apache.org/docs/3.5.8/api/python/reference/pyspark.sql/api/pyspark.sql.DataFrame.filter.html)
- [DataFrame laziness and actions](https://spark.apache.org/docs/3.5.8/api/python/getting_started/quickstart_df.html)
