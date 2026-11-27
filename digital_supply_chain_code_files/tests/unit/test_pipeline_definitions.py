"""Imports every pipeline source file with a stub `dlt` module to catch syntax /
import / naming errors before deploying. Also checks every table lands in the
expected medallion schema."""
import importlib.util
import sys
import types
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
PIPELINE_FILES = sorted((ROOT / "src" / "pipelines").rglob("*.py"))


class _StubDlt(types.ModuleType):
    def __init__(self):
        super().__init__("dlt")
        self.tables, self.views, self.cdc = [], [], []

    def table(self, name=None, **_):
        def deco(fn):
            self.tables.append(name or fn.__name__)
            return fn
        return deco

    def view(self, name=None, **_):
        def deco(fn):
            self.views.append(name or fn.__name__)
            return fn
        return deco

    def _passthrough(self, *_a, **_k):
        return lambda fn: fn

    expect = expect_or_drop = expect_or_fail = expect_all = expect_all_or_drop = expect_all_or_fail = _passthrough

    def create_streaming_table(self, name=None, **_):
        self.tables.append(name)

    def apply_changes(self, target=None, source=None, **_):
        self.cdc.append((target, source))


@pytest.mark.parametrize("path", PIPELINE_FILES, ids=[p.name for p in PIPELINE_FILES])
def test_pipeline_file_registers_tables(spark, path):
    spark.conf.set("dsc.catalog", "dsc_test")
    spark.conf.set("dsc.src_path", str(ROOT / "src"))
    stub = _StubDlt()
    sys.modules["dlt"] = stub
    spec = importlib.util.spec_from_file_location(f"pipeline_{path.stem}", path)
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    assert stub.tables, f"{path.name} registers no tables"
    for t in stub.tables:
        catalog, schema, _ = t.split(".")
        assert catalog == "dsc_test" and schema in {"bronze", "silver", "gold"}, t
    for target, source in stub.cdc:
        assert target in stub.tables and source in stub.views
