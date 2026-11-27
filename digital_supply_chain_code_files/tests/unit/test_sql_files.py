"""Every version-controlled SQL file must render and split cleanly."""
from pathlib import Path

import pytest

from dsc.common.sql_runner import load_statements

SQL_ROOT = Path(__file__).resolve().parents[2] / "src" / "sql"
FILES = sorted(SQL_ROOT.rglob("*.sql"))


@pytest.mark.parametrize("path", FILES, ids=[str(p.relative_to(SQL_ROOT)) for p in FILES])
def test_sql_file_renders(path):
    stmts = load_statements(path, {"catalog": "dsc_test"})
    assert stmts, f"{path} has no statements"
    for s in stmts:
        assert "{{" not in s
