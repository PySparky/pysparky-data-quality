# Validation rules

DQ-002 provides named row-rule expressions and an immutable ordered registry. It does not yet evaluate a DataFrame, annotate rows, split valid and invalid rows, or perform dataset/schema checks.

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

Constructing rules and projecting their predicates does not run a Spark action. Actions such as collect or write start computation. The public DataFrame.transform API can compose later transformation functions without attaching methods to Spark classes.

## DataValidator registry

DataValidator accepts an iterable of ValidationRule objects and stores an ordered tuple. It rejects non-rule values and duplicate names. with_rule returns a new DataValidator with the rule appended; the original instance remains unchanged. Empty registries are allowed.

Rule names must be non-empty strings without leading or trailing whitespace. The registry checks exact duplicate names. Column-output collisions are handled by the later DataFrame annotation API.

## References

- [Column.isNotNull](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.Column.isNotNull.html)
- [Column.between](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.Column.between.html)
- [DataFrame laziness and actions](https://spark.apache.org/docs/latest/api/python/getting_started/quickstart_df.html)
