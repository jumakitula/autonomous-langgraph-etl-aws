"""Unit tests for the LangGraph ETL orchestrator and Glue bootloader."""

from __future__ import annotations

import importlib
import sys
import types
from typing import Any

import pytest


def _install_stub_modules() -> None:
    """Install lightweight stubs when optional runtime packages are absent."""
    if "boto3" not in sys.modules:
        boto3_stub = types.ModuleType("boto3")
        boto3_stub.client = lambda *args, **kwargs: None  # type: ignore[attr-defined]
        boto3_stub.resource = lambda *args, **kwargs: None  # type: ignore[attr-defined]
        sys.modules["boto3"] = boto3_stub

    if "langgraph.graph" not in sys.modules:
        langgraph_pkg = types.ModuleType("langgraph")
        langgraph_graph = types.ModuleType("langgraph.graph")

        class _DummyCompiled:
            nodes = {
                "observer": object(),
                "profiler": object(),
                "engineer": object(),
                "operator": object(),
                "gold_analytics": object(),
                "healing": object(),
                "analyst": object(),
            }

        class _DummyStateGraph:
            def __init__(self, *_args: Any, **_kwargs: Any) -> None:
                pass

            def add_node(self, *_args: Any, **_kwargs: Any) -> None:
                pass

            def set_entry_point(self, *_args: Any, **_kwargs: Any) -> None:
                pass

            def add_edge(self, *_args: Any, **_kwargs: Any) -> None:
                pass

            def add_conditional_edges(self, *_args: Any, **_kwargs: Any) -> None:
                pass

            def compile(self) -> _DummyCompiled:
                return _DummyCompiled()

        langgraph_graph.END = "END"  # type: ignore[attr-defined]
        langgraph_graph.StateGraph = _DummyStateGraph  # type: ignore[attr-defined]
        sys.modules["langgraph"] = langgraph_pkg
        sys.modules["langgraph.graph"] = langgraph_graph

    for glue_mod in (
        "awsglue",
        "awsglue.context",
        "awsglue.job",
        "awsglue.utils",
        "pyspark",
        "pyspark.context",
    ):
        if glue_mod not in sys.modules:
            mod = types.ModuleType(glue_mod)
            if glue_mod == "awsglue.context":
                mod.GlueContext = object  # type: ignore[attr-defined]
            elif glue_mod == "awsglue.job":
                mod.Job = object  # type: ignore[attr-defined]
            elif glue_mod == "awsglue.utils":
                mod.getResolvedOptions = lambda argv, keys: {}  # type: ignore[attr-defined]
            elif glue_mod == "pyspark.context":
                mod.SparkContext = object  # type: ignore[attr-defined]
            sys.modules[glue_mod] = mod


_install_stub_modules()
orchestrator = importlib.import_module("src.langgraph_orchestrator")
glue_runner = importlib.import_module("src.glue_etl_runner")


def test_compile_check_valid_and_invalid() -> None:
    ok, err = orchestrator.compile_check("x = 1 + 2\n")
    assert ok is True
    assert err is None

    ok_bad, err_bad = orchestrator.compile_check("def broken(:\n")
    assert ok_bad is False
    assert err_bad is not None and "SyntaxError" in err_bad


def test_sanitize_generated_pyspark_strips_hallucinated_paths_and_compiles() -> None:
    raw = """
from pyspark.sql import SparkSession
spark = SparkSession.builder.appName("hallucinated").getOrCreate()
df = spark.read.csv("s3://wrong-bucket/bronze/data.csv")
df = df.withColumn("tag", lit("ok"))
df.write.format("parquet").save("path_to_your_output_file")
"""
    sanitized = orchestrator.sanitize_generated_pyspark(raw)
    assert "s3://wrong-bucket" not in sanitized
    assert "path_to_your_output_file" not in sanitized
    assert ".csv(input_path)" in sanitized
    assert ".write.format(\"parquet\").mode('overwrite').save(output_path)" in sanitized
    assert "from pyspark.sql.functions import col, lit" in sanitized
    assert "job.commit()" in sanitized

    ok, err = orchestrator.compile_check(sanitized)
    assert ok is True, err


def test_extract_clean_json_and_clean_code_block() -> None:
    fenced_json = 'Here is the schema:\n```json\n{"format": "csv", "cols": ["id"]}\n```'
    assert orchestrator.extract_clean_json(fenced_json) == '{"format": "csv", "cols": ["id"]}'

    fenced_code = "```python\nprint('hello')\n```"
    assert orchestrator.clean_code_block(fenced_code) == "print('hello')"


def test_repair_json_string_normalizes_single_quotes_and_trailing_commas() -> None:
    malformed = "Result: {'format': 'json', 'layer': 'silver',}"
    repaired = orchestrator.repair_json_string(malformed)
    assert repaired == '{"format": "json", "layer": "silver"}'


def test_resolve_default_provider_precedence(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("LLM_PROVIDER", raising=False)
    monkeypatch.delenv("GOOGLE_API_KEY", raising=False)
    monkeypatch.setenv("OPENAI_API_KEY", "sk-test")
    assert orchestrator._resolve_default_provider() == "openai"

    monkeypatch.setenv("GOOGLE_API_KEY", "gk-test")
    assert orchestrator._resolve_default_provider() == "gemini"

    monkeypatch.setenv("LLM_PROVIDER", "OPENAI")
    assert orchestrator._resolve_default_provider() == "openai"


def test_parse_s3_uri_valid_and_invalid() -> None:
    bucket, key = glue_runner.parse_s3_uri("s3://my-lakehouse/scripts/run_1.py")
    assert bucket == "my-lakehouse"
    assert key == "scripts/run_1.py"

    with pytest.raises(ValueError, match="s3://"):
        glue_runner.parse_s3_uri("/local/path/script.py")

    for bad_uri in ("s3://my-lakehouse", "s3://my-lakehouse/", "s3:///scripts/run_1.py"):
        with pytest.raises(ValueError, match="S3 URI|s3://bucket/key"):
            glue_runner.parse_s3_uri(bad_uri)
