# NEXUS engineering instructions

- Continue the existing architecture in one verified milestone at a time. Inspect Git history and local changes first. Review diffs before making a milestone commit and obtain authorization before pushing.
- PostgreSQL owns job state. Keep job submission and dispatch outbox writes atomic. Keep execution state and audit outbox writes atomic. DynamoDB history is eventually consistent with PostgreSQL.
- Assume at-least-once delivery. Preserve idempotent terminal-state handling and distinguish queue receives from committed computational attempts. Only classified task failures consume the retry budget. Verify rollback and replay with fault injection.
- Use the `nexus` Conda environment. Unset `PYTHONPATH` and `PYTHONHOME`, set `PYTHONNOUSERSITE=1` and `PYTEST_DISABLE_PLUGIN_AUTOLOAD=1`, and run Python tools with `python -m`. Explicitly load `anyio.pytest_plugin` and, for coverage, `pytest_cov.plugin`.
- Derive `NEXUS_TEST_DATABASE_URL` from the local .env URL with SQLAlchemy `make_url(...).set(database="nexus_test")`. Use local integration endpoints `http://127.0.0.1:9324` and `http://127.0.0.1:8000` for SQS and DynamoDB. Keep test cleanup scoped to the test database and resources created by tests.
- Keep AWS interactions local unless authorized. Avoid paid resources and committed credentials. Ask before destructive operations, Docker volume deletion, or system-wide changes.
- Add meaningful unit and integration tests without weakening existing assertions. Run Ruff, pytest, `pip check` and applicable Alembic checks. Update the development status with measured results, trade-offs, limitations and next steps.
