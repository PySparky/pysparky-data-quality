# License and source provenance

## Initial package scaffold

- The package layout, new README, metadata, tests, and release checks were authored for this repository from PySparky's Data Quality requirements.
- No source code, tests, examples, or documentation were copied or adapted from the legacy core implementation.
- The existing core repository's CC0-1.0 license and prior grants remain unchanged; its implementation is not included here and is not a dependency of this package.
- No third-party code, tests, documentation passages, or assets are included in the initial source or built distributions.
- Original code and documentation created for this repository use MIT. The repository keeps this record alongside its `LICENSE`, README, and package metadata.
- DQ-002 rule and validator APIs were independently implemented from the PySparky Data Quality requirements in the migration handoff. No legacy core source, tests, examples, or documentation were copied or adapted.
- DQ-003 row annotation and split methods/tests were independently implemented from issue #5 and the migration handoff. No legacy core source, tests, examples, or documentation were copied or adapted.
- DQ-004 expectation checks, outcomes, and tests were independently implemented from issue #7 and the migration handoff. PySpark public API documentation was consulted; no legacy core source, tests, examples, or documentation were copied or adapted.
- DQ-005 report models, row-rule aggregation, migration mapping, and tests were independently authored from issue #9, the migration handoff, and the local symbol inventory. The legacy core's CC0 implementation and tests were not copied or adapted.
- The repository-level `AGENTS.md` was independently authored from PySparky issue #11 and the owner's one-board decision. It contains no third-party policy text or implementation code and does not change the license scope.

## External references

- [Apache Spark Python API documentation](https://spark.apache.org/docs/latest/api/python/): consulted for public PySpark API and packaging behavior; no source code was copied.

Re-audit provenance before incorporating any external implementation, test fixture, example, documentation text, or asset. Record the upstream source, exact license, retained copyright/notice, and files affected in this document and `THIRD-PARTY-NOTICES.md`.
