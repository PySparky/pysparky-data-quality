# Repository instructions — PySparky Data Quality

Read [README.md](README.md), the validation and migration docs under `docs/`,
and `PROVENANCE.md` before changing public rule or report behavior.

## Repository purpose and boundaries

This package owns row, dataset, and schema validation for PySpark. Keep rules
composable, reports versioned, and runtime dependencies independent of other
PySparky packages.

## Project tracking and recovery

Use the single organization-level GitHub Project **PySparky development** for
planned work across all PySparky repositories. Keep issues in their owning
repositories, add active work to the shared project, and do not create another
organization, repository, team, or local Kanban board. Follow the
[organization project-tracking policy](https://github.com/PySparky/.github/blob/main/CONTRIBUTING.md#project-tracking-and-recovery).
For substantial work, use a private workspace `TASK.md` checklist; do not
create remote issues for temporary steps.

## Validation boundaries

- Keep row-rule construction lazy and expressible with public Spark SQL APIs.
- Make dataset and validation actions explicit; schema-only checks must not
  scan rows.
- Define NULL, duplicate-name, empty-input, and error behavior. Keep rule
  names deterministic and reject collisions.
- Do not collect sensitive input rows into reports. Use synthetic data for
  tests and examples, and document exact tested Spark/Python/Java tuples.
- Follow the locked `uv` and pinned `mise` workflow and preserve the MIT and
  legacy provenance statements.
