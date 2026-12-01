# PySparky Data Quality

Composable, native PySpark data-quality rules. This independently installable package is developed from clean-room PySparky specifications.

## Installation model

The package will not install PySpark as a mandatory dependency. In a managed Spark environment, install the package into the Python environment used by the driver and executors, and let that environment provide PySpark. For a standalone Spark 3.x development environment, the optional extra installs PySpark:

```sh
python -m pip install 'pysparky-data-quality[spark]'
```

The optional spark extra pins PySpark 3.5.8 for standalone development. Managed Spark environments can provide their own PySpark installation. The package's top-level imports do not import PySpark or create a SparkSession.

## Current API

The current source tree provides named row-rule expressions, an ordered `DataValidator` registry, lazy row annotation, and valid/invalid splitting. The rule factories are `rules.not_null` and `rules.between`. Annotation adds one boolean column per rule; splitting returns two lazy DataFrames with the original schema. Both use each rule's explicit SQL NULL policy. Dataset rules, schema rules, and structured validation reports remain planned work. See [Validation rules](docs/validation-rules.md) for output-column, collision, and action-boundary details.

## Tested compatibility

The current API is tested on these exact tuples:

| Python | Temurin Java | PySpark |
|---|---|---|
| 3.10.22 | 17.0.21.1+2 | 3.5.8 |
| 3.11.18 | 17.0.21.1+2 | 3.5.8 |

CI and tag-triggered release validation exercise these tuples. Add another tuple only after its full suite passes. The package has no published release; do not treat its name as reserved on PyPI.

## Development

Use mise to activate the pinned Python, Java, and uv versions, and uv for project dependencies. Running through `mise exec` puts the pinned Java on the path for local Spark workers:

```sh
mise install python@3.11.18 java@temurin-17.0.21.1+2 uv@0.13.10
mise exec python@3.11.18 java@temurin-17.0.21.1+2 uv@0.13.10 -- uv sync --locked --group spark
mise exec python@3.11.18 java@temurin-17.0.21.1+2 uv@0.13.10 -- uv run --no-sync pytest
mise exec python@3.11.18 java@temurin-17.0.21.1+2 uv@0.13.10 -- uv run --no-sync ruff check .
mise exec python@3.11.18 java@temurin-17.0.21.1+2 uv@0.13.10 -- uv run --no-sync mypy src
mise exec python@3.11.18 java@temurin-17.0.21.1+2 uv@0.13.10 -- uv build
mise exec python@3.11.18 java@temurin-17.0.21.1+2 uv@0.13.10 -- python scripts/check_license_consistency.py --dist dist
```

The `spark` dependency group pins the local development runtime; CI installs each explicitly supported Spark version into its own job. The release validation workflow checks the source files and built artifacts for consistent license metadata. It does not publish to PyPI.

## License and provenance

Original code and documentation in this repository are licensed under the [MIT License](LICENSE). The legacy PySparky core repository remains under its existing CC0-1.0 license and is not included here. See [PROVENANCE.md](PROVENANCE.md) and [THIRD-PARTY-NOTICES.md](THIRD-PARTY-NOTICES.md).
