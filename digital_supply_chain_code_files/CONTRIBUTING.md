# Contributing

1. Create a branch: `git checkout -b feature/<short-name>`
2. Put business logic in `src/dsc/` (plain PySpark) and add a test in `tests/unit/`.
   Pipelines and notebooks should stay thin and call that library.
3. Run `ruff check src tests` and `pytest`.
4. `databricks bundle validate -t dev && databricks bundle deploy -t dev`, then run the affected job.
5. Open a PR using the template.

## Conventions
- Table names: `<catalog>.<layer>.<entity>[_suffix]`, all snake_case. Use `_raw` in bronze, `_scd2` / `_history` for history, `vw_` for views.
- Every new silver entity gets a rule dict in `src/dsc/common/quality.py`.
- SQL files use the `{{catalog}}` placeholder and are idempotent (`IF NOT EXISTS` / `CREATE OR REPLACE`).
- Never hard-code a catalog. Use the `catalog` widget or job parameter, or the `dsc.catalog` pipeline setting.
