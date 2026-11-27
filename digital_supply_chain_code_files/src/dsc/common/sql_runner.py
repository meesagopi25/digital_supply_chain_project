"""Tiny helper to run the version-controlled .sql files in src/sql from a notebook/job.

SQL files use the placeholder {{catalog}} so the same script works for dev / prod
catalogs. In the Databricks SQL editor you can simply find-and-replace it.
"""
from __future__ import annotations

import re
from pathlib import Path

_STATEMENT_END = re.compile(r";\s*(?:\n|$)")


def render(sql: str, params: dict[str, str]) -> str:
    for key, value in params.items():
        sql = sql.replace("{{" + key + "}}", value)
    leftover = re.findall(r"\{\{\s*(\w+)\s*\}\}", sql)
    if leftover:
        raise ValueError(f"Unresolved placeholders: {sorted(set(leftover))}")
    return sql


def strip_comments(sql: str) -> str:
    lines = []
    for line in sql.splitlines():
        if line.strip().startswith("--"):
            continue
        lines.append(line)
    return "\n".join(lines)


def split_statements(sql: str) -> list[str]:
    body = strip_comments(sql)
    return [s.strip() for s in _STATEMENT_END.split(body) if s.strip()]


def load_statements(path: str | Path, params: dict[str, str]) -> list[str]:
    return split_statements(render(Path(path).read_text(encoding="utf-8"), params))


def run_sql_file(spark, path: str | Path, params: dict[str, str], continue_on_error: bool = False) -> list[dict]:
    """Execute every statement in a file; returns a small execution log."""
    log = []
    for i, stmt in enumerate(load_statements(path, params), start=1):
        first_line = stmt.splitlines()[0][:100]
        try:
            spark.sql(stmt)
            log.append({"file": str(path), "statement": i, "status": "OK", "sql": first_line})
        except Exception as exc:  # noqa: BLE001 - we want to report and optionally continue
            log.append({"file": str(path), "statement": i, "status": f"FAILED: {str(exc)[:300]}", "sql": first_line})
            if not continue_on_error:
                print("\n".join(f"{r['status']:<8} | {r['sql']}" for r in log))
                raise
    return log
