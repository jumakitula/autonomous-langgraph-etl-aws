"""Autonomous Multi-Agent ETL Orchestrator powered by LangGraph and AWS.

This module implements an event-driven AWS Lambda orchestrator that reacts to
raw dataset uploads in an S3 ``bronze/`` prefix, profiles the incoming schema,
synthesizes Bronze-to-Silver and Silver-to-Gold PySpark scripts using either
Google Gemini (``langchain-google-genai``) or OpenAI, dispatches distributed
compute to AWS Glue, self-heals failed runs, catalogs Gold tables with AWS
Glue Crawlers, and emits operational alerts via Amazon SNS.
"""

from __future__ import annotations

import io
import json
import os
import re
import time
import uuid
import zipfile
from datetime import datetime
from functools import lru_cache
from typing import Any, Callable, Literal, Optional, TypedDict
from urllib.parse import unquote_plus
import xml.etree.ElementTree as ET

import boto3
import requests
from langgraph.graph import END, StateGraph


# ==============================================================================
# ENVIRONMENT CONFIGURATION
# ==============================================================================
AWS_REGION: Optional[str] = os.environ.get("AWS_REGION")
SNS_TOPIC_ARN: str = os.environ.get("SNS_TOPIC_ARN", "")
DYNAMO_TRACES_TABLE: str = os.environ.get("DYNAMO_TRACES_TABLE", "reasoning_traces")
DYNAMO_METADATA_TABLE: str = os.environ.get("DYNAMO_METADATA_TABLE", "pipeline_metadata")
GLUE_JOB_NAME: str = os.environ.get("GLUE_JOB_NAME", "autonomous-glue-etl-runner")
GLUE_DATABASE_NAME: str = os.environ.get("GLUE_DATABASE_NAME", "autonomous_ai_database")

def _resolve_default_provider() -> str:
    """Determine active LLM provider from environment variables."""
    explicit = os.environ.get("LLM_PROVIDER", "").strip().lower()
    if explicit:
        return explicit
    if os.environ.get("GOOGLE_API_KEY"):
        return "gemini"
    if os.environ.get("OPENAI_API_KEY"):
        return "openai"
    return "gemini"


LLM_PROVIDER: str = _resolve_default_provider()
GOOGLE_API_KEY: str = os.environ.get("GOOGLE_API_KEY", "")
GEMINI_MODEL: str = os.environ.get("GEMINI_MODEL", "gemini-2.5-flash")
OPENAI_API_KEY: str = os.environ.get("OPENAI_API_KEY", "")
OPENAI_MODEL: str = os.environ.get("OPENAI_MODEL", "gpt-4o")

MAX_RETRY_COUNT: int = int(os.environ.get("MAX_RETRY_COUNT", "3"))
GLUE_POLL_INTERVAL_SECONDS: int = int(os.environ.get("GLUE_POLL_INTERVAL_SECONDS", "15"))
CRAWLER_POLL_INTERVAL_SECONDS: int = int(os.environ.get("CRAWLER_POLL_INTERVAL_SECONDS", "10"))


# ==============================================================================
# LAZY AWS INFRASTRUCTURE CLIENTS
# ==============================================================================
def _client_kwargs() -> dict[str, Any]:
    return {"region_name": AWS_REGION} if AWS_REGION else {}


@lru_cache(maxsize=1)
def get_s3_client() -> Any:
    """Return a cached Amazon S3 client."""
    return boto3.client("s3", **_client_kwargs())


@lru_cache(maxsize=1)
def get_glue_client() -> Any:
    """Return a cached AWS Glue client."""
    return boto3.client("glue", **_client_kwargs())


@lru_cache(maxsize=1)
def get_dynamodb_resource() -> Any:
    """Return a cached Amazon DynamoDB resource."""
    return boto3.resource("dynamodb", **_client_kwargs())


@lru_cache(maxsize=1)
def get_sns_client() -> Any:
    """Return a cached Amazon SNS client."""
    return boto3.client("sns", **_client_kwargs())


# ==============================================================================
# STATE DEFINITION
# ==============================================================================
class PipelineState(TypedDict):
    """Shared LangGraph state passed across all pipeline agent nodes."""

    execution_id: str
    target_bucket: str
    target_key: str
    file_format: str
    inferred_metadata: dict[str, Any]
    generated_code: str
    current_retry_count: int
    last_error_log: str
    pipeline_status: str


# ==============================================================================
# SYNTAX VALIDATION & PYSPARK SANITIZATION
# ==============================================================================
def compile_check(code: str) -> tuple[bool, Optional[str]]:
    """Verify that generated Python/PySpark code compiles without syntax errors."""
    try:
        compile(code, "<string>", "exec")
        return True, None
    except SyntaxError as exc:
        return False, f"SyntaxError at line {exc.lineno}: {exc.msg}"
    except Exception as exc:
        return False, f"Compile error: {exc}"


def sanitize_generated_pyspark(code: str) -> str:
    """Normalize LLM-generated PySpark logic for deterministic AWS Glue execution.

    Strips hallucinated file paths, duplicate Glue boilerplate, and standalone
    SparkSession instantiations, restores missing PySpark imports, enforces
    ``overwrite`` write modes, and injects standardized Glue runtime setup.
    """
    boilerplate_markers = [
        r"import sys\nimport re\nfrom awsglue\.utils import getResolvedOptions.*?\n\n",
        r"args\s*=\s*getResolvedOptions.*?\n",
        r"input_path\s*=\s*args\['INPUT_PATH'\]\n",
        r"output_path\s*=\s*args\['OUTPUT_PATH'\]\n",
        r"glueContext\s*=\s*GlueContext\(SparkContext\.getOrCreate\(\)\)\n",
        r"spark\s*=\s*glueContext\.spark_session\n",
        r"job\s*=\s*Job\(glueContext\)\n",
        r"job\.init\('autonomous_job',\s*args\)\n",
        r"job\.commit\(\)",
    ]
    for marker in boilerplate_markers:
        code = re.sub(marker, "", code, flags=re.DOTALL | re.MULTILINE)

    code = re.sub(
        r"^[ \t]*(input_path|output_path|silver_path|gold_path|path|paths)\s*=.*$",
        "",
        code,
        flags=re.MULTILINE,
    )

    code = re.sub(r"\.parquet\(['\"][^'\"]+?['\"]\)", ".parquet(input_path)", code)
    code = re.sub(r"\.csv\(['\"][^'\"]+?['\"]\)", ".csv(input_path)", code)
    code = re.sub(r"\.json\(['\"][^'\"]+?['\"]\)", ".json(input_path)", code)
    code = re.sub(r"\.orc\(['\"][^'\"]+?['\"]\)", ".orc(input_path)", code)
    code = re.sub(r"\.load\(['\"][^'\"]+?['\"]\)", ".load(input_path)", code)

    placeholder_patterns = [
        (r"['\"]path_to_your_input_file['\"]", "input_path"),
        (r"['\"]input_file_path['\"]", "input_path"),
        (r"['\"]your_input_path['\"]", "input_path"),
        (r"['\"]path_to_input['\"]", "input_path"),
        (r"['\"]input_data\.csv['\"]", "input_path"),
        (r"['\"]silver_data\.parquet['\"]", "input_path"),
        (r"['\"]path_to_your_output_file['\"]", "output_path"),
        (r"['\"]output_file_path['\"]", "output_path"),
        (r"['\"]your_output_path['\"]", "output_path"),
        (r"['\"]path_to_output['\"]", "output_path"),
        (r"['\"]s3://[^'\"]+?['\"]", "input_path"),
        (r"['\"]file:[^'\"]+?['\"]", "input_path"),
        (r"['\"]/path/to/[^'\"]+?['\"]", "input_path"),
    ]
    for pattern, replacement in placeholder_patterns:
        code = re.sub(pattern, replacement, code, flags=re.IGNORECASE)

    code = re.sub(
        r"(\.write(?:\.format\([^)]+\))?)(\s*\.save\()",
        r"\1.mode('overwrite')\2",
        code,
    )
    code = re.sub(
        r"(\.write)(\s*\.(?:parquet|csv|json|orc|avro)\()",
        r"\1.mode('overwrite')\2",
        code,
    )
    code = re.sub(r"(\.mode\('overwrite'\))+", ".mode('overwrite')", code)

    code = re.sub(
        r"spark\s*=\s*SparkSession\.builder\s*.*?\.getOrCreate\(\)",
        "",
        code,
        flags=re.DOTALL,
    )
    code = re.sub(r"from pyspark\.sql import SparkSession", "", code)

    imports_to_add: list[str] = []
    if any(token in code for token in ["col(", "lit(", "current_date", "explode", "F."]):
        imports_to_add.append(
            "from pyspark.sql.functions import col, lit, current_date, current_timestamp, explode"
        )
    if "F." in code:
        imports_to_add.append("import pyspark.sql.functions as F")
    if "reduce(" in code:
        imports_to_add.append("from functools import reduce")
    if "Type" in code:
        imports_to_add.append(
            "from pyspark.sql.types import "
            "StringType, DoubleType, IntegerType, BooleanType, DateType, TimestampType, ArrayType, StructType"
        )

    for imp in imports_to_add:
        if imp not in code:
            code = f"{imp}\n{code}"

    glue_boilerplate = (
        "import sys\n"
        "import re\n"
        "from awsglue.utils import getResolvedOptions\n"
        "from pyspark.context import SparkContext\n"
        "from awsglue.context import GlueContext\n"
        "from awsglue.job import Job\n"
        "from pyspark.sql import SparkSession\n\n"
        "args = getResolvedOptions(sys.argv, ['INPUT_PATH', 'OUTPUT_PATH'])\n"
        "input_path = args['INPUT_PATH']\n"
        "output_path = args['OUTPUT_PATH']\n\n"
        "glueContext = GlueContext(SparkContext.getOrCreate())\n"
        "spark = glueContext.spark_session\n"
        "job = Job(glueContext)\n"
        "job.init('autonomous_job', args)\n\n"
    )

    return f"{glue_boilerplate}{code.strip()}\n\njob.commit()\n"


# ==============================================================================
# PARSING, LOGGING & AWS UTILITIES
# ==============================================================================
def repair_json_string(raw_string: str) -> str:
    """Attempt lightweight structural cleanup on malformed JSON-like LLM output."""
    cleaned = raw_string.strip()
    cleaned = re.sub(r"'\s*([a-zA-Z0-9_]+)\s*'\s*:", r'"\1":', cleaned)
    cleaned = re.sub(r":\s*'([^']*)'", r': "\1"', cleaned)
    cleaned = re.sub(r",\s*([\]}])", r"\1", cleaned)
    cleaned = re.sub(r"^[^{[]*", "", cleaned)
    cleaned = re.sub(r"[^}\]]*$", "", cleaned)
    return cleaned


def extract_clean_json(text: str) -> str:
    """Extract the JSON object payload from markdown-fenced or prose LLM text."""
    stripped = text.strip()
    if "```json" in stripped:
        return stripped.split("```json", 1)[1].split("```", 1)[0].strip()
    if "```" in stripped:
        return stripped.split("```", 1)[1].split("```", 1)[0].strip()
    match = re.search(r"(\{.*\})", stripped, re.DOTALL)
    return match.group(1) if match else stripped


def clean_code_block(text: str) -> str:
    """Strip markdown code fences from LLM-generated Python code."""
    if "```python" in text:
        return text.split("```python", 1)[1].split("```", 1)[0].strip()
    if "```" in text:
        return text.split("```", 1)[1].split("```", 1)[0].strip()
    return text.strip()


def log_reasoning_trace(execution_id: str, agent: str, thought: str) -> None:
    """Persist an agent reasoning trace record to Amazon DynamoDB."""
    try:
        get_dynamodb_resource().Table(DYNAMO_TRACES_TABLE).put_item(
            Item={
                "execution_id": execution_id,
                "timestamp": datetime.now().isoformat(),
                "agent_node": agent,
                "reasoning_thought": thought,
            }
        )
    except Exception as exc:
        print(f"Failed to log trace: {exc}")


def fetch_cloudwatch_failure_context(run_id: str) -> str:
    """Retrieve the error message for a failed AWS Glue job run."""
    try:
        job_run = get_glue_client().get_job_run(JobName=GLUE_JOB_NAME, RunId=run_id)["JobRun"]
        return str(job_run.get("ErrorMessage", "Failed"))
    except Exception:
        return "Glue Job Failed"


def _run_and_poll_glue_job(arguments: dict[str, str]) -> tuple[bool, str]:
    """Start an AWS Glue job run and poll until it reaches a terminal state."""
    glue_client = get_glue_client()
    run_response = glue_client.start_job_run(JobName=GLUE_JOB_NAME, Arguments=arguments)
    job_run_id: str = run_response["JobRunId"]

    while True:
        status: str = glue_client.get_job_run(JobName=GLUE_JOB_NAME, RunId=job_run_id)[
            "JobRun"
        ]["JobRunState"]
        if status in {"SUCCEEDED", "FAILED", "STOPPED", "TIMEOUT"}:
            break
        time.sleep(GLUE_POLL_INTERVAL_SECONDS)

    if status == "SUCCEEDED":
        return True, ""
    return False, fetch_cloudwatch_failure_context(job_run_id)


# ==============================================================================
# MULTI-PROVIDER LLM CLIENT (GEMINI & OPENAI)
# ==============================================================================
def _query_gemini(system_msg: str, user_msg: str) -> str:
    """Invoke Google Gemini via ``langchain-google-genai``."""
    if not GOOGLE_API_KEY:
        raise ValueError("GOOGLE_API_KEY environment variable is not set for LLM_PROVIDER='gemini'.")

    from langchain_core.messages import HumanMessage, SystemMessage
    from langchain_google_genai import ChatGoogleGenerativeAI

    llm = ChatGoogleGenerativeAI(
        model=GEMINI_MODEL,
        google_api_key=GOOGLE_API_KEY,
        temperature=0.0,
    )
    response = llm.invoke(
        [
            SystemMessage(content=system_msg),
            HumanMessage(content=user_msg),
        ]
    )
    content = response.content
    if isinstance(content, list):
        parts = [
            part.get("text", "") if isinstance(part, dict) else str(part)
            for part in content
        ]
        return "".join(parts).strip()
    return str(content).strip()


def _query_openai(system_msg: str, user_msg: str) -> str:
    """Invoke OpenAI Chat Completions REST API."""
    if not OPENAI_API_KEY:
        raise ValueError("OPENAI_API_KEY environment variable is not set for LLM_PROVIDER='openai'.")

    url = "https://api.openai.com/v1/chat/completions"
    headers = {
        "Authorization": f"Bearer {OPENAI_API_KEY}",
        "Content-Type": "application/json",
    }
    payload = {
        "model": OPENAI_MODEL,
        "messages": [
            {"role": "system", "content": system_msg},
            {"role": "user", "content": user_msg},
        ],
        "temperature": 0.0,
    }
    resp = requests.post(url, json=payload, headers=headers, timeout=60)
    if resp.status_code != 200:
        raise RuntimeError(f"OpenAI API error {resp.status_code}: {resp.text}")
    data = resp.json()
    return str(data["choices"][0]["message"]["content"]).strip()


def query_llm(
    system_msg: str,
    user_msg: str,
    provider: Optional[str] = None,
) -> str:
    """Route an LLM inference request to the configured provider (``gemini`` or ``openai``)."""
    selected_provider = (provider or _resolve_default_provider()).strip().lower()
    if selected_provider == "gemini":
        return _query_gemini(system_msg, user_msg)
    if selected_provider == "openai":
        return _query_openai(system_msg, user_msg)
    raise ValueError(
        f"Unsupported LLM_PROVIDER: {selected_provider!r}. Expected 'gemini' or 'openai'."
    )


def _generate_validated_pyspark(
    system_prompt: str,
    base_prompt: str,
    retry_prompt_builder: Callable[[str], str],
    max_attempts: int = 3,
) -> tuple[Optional[str], str]:
    """Generate, sanitize, and compile-check PySpark code with bounded retries."""
    last_error = ""
    for attempt in range(max_attempts):
        try:
            prompt = (
                f"{base_prompt}{retry_prompt_builder(last_error)}"
                if last_error
                else base_prompt
            )
            raw_code = clean_code_block(query_llm(system_prompt, prompt))
            sanitized = sanitize_generated_pyspark(raw_code)
            ok, err = compile_check(sanitized)
            if ok:
                return sanitized, ""
            last_error = err or "Unknown compile error"
        except Exception as exc:
            last_error = str(exc)
    return None, last_error


# ==============================================================================
# PROFILER & CATALOG HELPERS
# ==============================================================================
def _extract_excel_headers(file_bytes: bytes) -> list[str]:
    """Extract header row column names directly from an ``.xlsx`` archive."""
    ns = "{http://schemas.openxmlformats.org/spreadsheetml/2006/main}"
    headers: list[str] = []
    try:
        with zipfile.ZipFile(io.BytesIO(file_bytes)) as archive:
            shared_strings: list[str] = []
            if "xl/sharedStrings.xml" in archive.namelist():
                ss_root = ET.fromstring(archive.read("xl/sharedStrings.xml"))
                for t_node in ss_root.findall(f".//{ns}t"):
                    shared_strings.append(t_node.text or "")

            if "xl/worksheets/sheet1.xml" in archive.namelist():
                sheet_root = ET.fromstring(archive.read("xl/worksheets/sheet1.xml"))
                row_1 = sheet_root.find(f'.//{ns}row[@r="1"]')
                if row_1 is not None:
                    for cell in row_1.findall(f"{ns}c"):
                        cell_type = cell.get("t")
                        val_node = cell.find(f"{ns}v")
                        if val_node is not None and val_node.text is not None:
                            val_idx = int(val_node.text)
                            if cell_type == "s" and val_idx < len(shared_strings):
                                headers.append(str(shared_strings[val_idx]).strip())
                            else:
                                headers.append(str(val_idx).strip())
    except Exception:
        pass

    return headers or [f"extracted_column_{i}" for i in range(1, 10)]


def _catalog_gold_dataset(clean_dataset_name: str, gold_path: str) -> None:
    """Create or update an AWS Glue Crawler and catalog the Gold Parquet output."""
    glue_client = get_glue_client()
    table_name = f"gold_{clean_dataset_name.lower()}"
    try:
        glue_client.delete_table(DatabaseName=GLUE_DATABASE_NAME, Name=table_name)
    except Exception:
        pass

    role = glue_client.get_job(JobName=GLUE_JOB_NAME)["Job"]["Role"]
    crawler_name = f"crawler_{table_name}"
    crawler_config = {
        "Name": crawler_name,
        "Role": role,
        "DatabaseName": GLUE_DATABASE_NAME,
        "Targets": {"S3Targets": [{"Path": gold_path}]},
        "TablePrefix": "gold_",
        "SchemaChangePolicy": {
            "UpdateBehavior": "UPDATE_IN_DATABASE",
            "DeleteBehavior": "DEPRECATE_IN_DATABASE",
        },
        "RecrawlPolicy": {"RecrawlBehavior": "CRAWL_EVERYTHING"},
    }

    try:
        glue_client.update_crawler(**crawler_config)
    except Exception:
        glue_client.create_crawler(**crawler_config)

    glue_client.start_crawler(Name=crawler_name)
    while True:
        crawler_state = glue_client.get_crawler(Name=crawler_name)["Crawler"]["State"]
        if crawler_state == "READY":
            break
        time.sleep(CRAWLER_POLL_INTERVAL_SECONDS)


# ==============================================================================
# MULTI-AGENT WORKFLOW ORCHESTRATION NODES
# ==============================================================================
def observer_dispatcher_agent(state: PipelineState) -> PipelineState:
    """Initialize execution metadata and trace state for a newly ingested S3 object."""
    exec_id = str(uuid.uuid4())
    state["execution_id"] = exec_id
    state["current_retry_count"] = 0
    state["pipeline_status"] = "RUNNING"
    log_reasoning_trace(
        exec_id,
        "Observer/Dispatcher",
        f"Waking up for: s3://{state['target_bucket']}/{state['target_key']}",
    )
    return state


def profiler_agent(state: PipelineState) -> PipelineState:
    """Detect incoming file format, infer schema via LLM, and persist metadata."""
    log_reasoning_trace(state["execution_id"], "Profiler Agent", "Executing metadata extraction.")
    s3_client = get_s3_client()
    target_key_lower = state["target_key"].lower()
    is_excel = any(ext in target_key_lower for ext in (".xlsx", ".xls", ".xlsm"))

    if is_excel:
        state["file_format"] = "EXCEL"
        file_obj = s3_client.get_object(Bucket=state["target_bucket"], Key=state["target_key"])
        headers = _extract_excel_headers(file_obj["Body"].read())
        system_prompt = (
            "You are an Expert Data Architect. Analyze the headers and return JSON "
            "with keys: 'format', 'inferred_schema'."
        )
        user_context = f"Format: EXCEL\nHeaders: {json.dumps(headers)}"
    else:
        response = s3_client.get_object(
            Bucket=state["target_bucket"],
            Key=state["target_key"],
            Range="bytes=0-200000",
        )
        raw_sample_string = response["Body"].read().decode("utf-8", errors="ignore")
        system_prompt = (
            "Analyze sample and determine format (CSV/JSON/etc) and schema. "
            "Return JSON with 'format', 'inferred_schema'."
        )
        user_context = f"Raw Sample:\n{raw_sample_string}"

    try:
        ai_response = query_llm(system_prompt, user_context)
        cleaned = repair_json_string(extract_clean_json(ai_response))
        profile_results: dict[str, Any] = json.loads(cleaned)
    except Exception as exc:
        print(f"Profiler inference/JSON parse error: {exc}")
        profile_results = {"format": "UNKNOWN", "inferred_schema": {}}

    if is_excel:
        profile_results["format"] = "EXCEL"

    state["file_format"] = str(profile_results.get("format", "UNKNOWN")).upper()
    state["inferred_metadata"] = profile_results

    get_dynamodb_resource().Table(DYNAMO_METADATA_TABLE).put_item(
        Item={
            "dataset_id": state["target_key"],
            "detected_format": state["file_format"],
            "captured_schema": json.dumps(profile_results.get("inferred_schema")),
            "last_updated": datetime.now().isoformat(),
        }
    )
    return state


def engineer_agent(state: PipelineState) -> PipelineState:
    """Synthesize Bronze-to-Silver PySpark code and upload it to S3."""
    system_prompt = (
        "You are a Principal Enterprise Data Engineering Agent responsible for generating resilient, "
        "production-grade PySpark transformation pipelines for ANY raw dataset format.\n\n"
        "STRICT EXECUTION RULES:\n"
        "1. Do NOT define or declare variables named input_path or output_path manually. They exist globally.\n"
        "2. READ FORMATS:\n"
        " - EXCEL: import pandas as pd; pandas_df = pd.read_excel(input_path); df = spark.createDataFrame(pandas_df)\n"
        " - CSV: spark.read.option('header','true').option('inferSchema','true').csv(input_path)\n"
        " - JSON: spark.read.option('multiline','true').json(input_path)\n\n"
        "3. NESTED JSON FLATTENING: If the dataframe has only 1 root column, flatten it:\n"
        " import pyspark.sql.functions as F\n"
        " root_col = df.columns[0]\n"
        " if 'Array' in str(df.schema[root_col].dataType):\n"
        "    df = df.select(F.explode(root_col).alias('exp')).select('exp.*')\n"
        " else:\n"
        "    df = df.select(f'{root_col}.*')\n\n"
        "4. TRANSFORMATIONS:\n"
        "   1. STANDARDIZATION: Rename all columns to clean snake_case IMMEDIATELY using EXACTLY this logic:\n"
        "      df = df.toDF(*[re.sub(r'[^a-zA-Z0-9]+', '_', c).strip('_').lower() for c in df.columns])\n"
        "   2. DEDUPLICATION: Remove exact duplicate rows using dropDuplicates().\n"
        "   3. QUALITY ENFORCEMENT: Remove completely empty rows using df.dropna(how='all'). Do NOT guess primary keys.\n"
        "   4. DATA CASTING: Cast numeric-looking string columns to DoubleType or IntegerType dynamically.\n"
        "   5. METADATA ENRICHMENT: Add an 'ingestion_date' column (current_date) and an 'ingestion_timestamp' (current_timestamp).\n\n"
        "5. Final output MUST use: df.write.mode('overwrite').partitionBy('ingestion_date').parquet(output_path)\n"
        "Return ONLY executable PySpark code logic."
    )

    user_context = (
        f"Target Dataset Format: {state['file_format']}\n"
        f"Profile Parameters: {json.dumps(state['inferred_metadata'])}\n"
    )

    final_code, last_error = _generate_validated_pyspark(
        system_prompt=system_prompt,
        base_prompt=user_context,
        retry_prompt_builder=lambda err: (
            f"\nPrevious syntax error:\n{err}\nFix it and output clear valid python logic."
        ),
    )

    if final_code is None:
        error_msg = f"AI failed to generate valid PySpark after 3 attempts. Last error: {last_error}"
        log_reasoning_trace(state["execution_id"], "Engineer Agent", error_msg)
        raise RuntimeError(error_msg)

    log_reasoning_trace(state["execution_id"], "Engineer Agent", "Silver PySpark script validated.")
    state["generated_code"] = final_code
    get_s3_client().put_object(
        Bucket=state["target_bucket"],
        Key=f"scripts/{state['execution_id']}.py",
        Body=final_code,
    )
    return state


def operator_agent(state: PipelineState) -> PipelineState:
    """Execute the Bronze-to-Silver PySpark script on AWS Glue."""
    script_s3_uri = f"s3://{state['target_bucket']}/scripts/{state['execution_id']}.py"
    input_path = f"s3://{state['target_bucket']}/{state['target_key']}"
    output_path = f"s3://{state['target_bucket']}/silver/{state['execution_id']}/"

    glue_arguments: dict[str, str] = {
        "--SCRIPT_LOCATION": script_s3_uri,
        "--INPUT_PATH": input_path,
        "--OUTPUT_PATH": output_path,
    }
    if state["file_format"] == "EXCEL":
        glue_arguments["--additional-python-modules"] = "openpyxl,pandas"

    try:
        succeeded, error_log = _run_and_poll_glue_job(glue_arguments)
        state["pipeline_status"] = "COMPUTE_SUCCESS" if succeeded else "FAILED"
        if not succeeded:
            state["last_error_log"] = error_log
            log_reasoning_trace(
                state["execution_id"],
                "Operator Agent",
                f"Silver execution failed: {error_log}",
            )
    except Exception as exc:
        state["pipeline_status"] = "FAILED"
        state["last_error_log"] = str(exc)
    return state


def gold_analytics_agent(state: PipelineState) -> PipelineState:
    """Synthesize and execute Silver-to-Gold aggregations, then catalog the Gold table."""
    clean_dataset_name = state["target_key"].split("/")[-1]
    for ext in (".csv", ".xlsx", ".json", ".parquet", ".avro", ".orc", ".tsv", ".log", ".logs"):
        clean_dataset_name = clean_dataset_name.replace(ext, "")
    clean_dataset_name = re.sub(r"[^a-zA-Z0-9_]", "_", clean_dataset_name)

    gold_path = f"s3://{state['target_bucket']}/gold/{clean_dataset_name}/"
    silver_path = f"s3://{state['target_bucket']}/silver/{state['execution_id']}/"

    system_prompt = (
        "You are an expert Data Engineer. Generate a robust PySpark aggregation script for the Gold Layer.\n"
        "STRICT RULES:\n"
        "1. Read Silver data using: df = spark.read.parquet(input_path)\n"
        "2. MANDATORY COLUMNS: You MUST always include 'ingestion_date' and 'ingestion_timestamp' in your logic.\n"
        "3. DYNAMIC DISCOVERY: Write Python logic to inspect df.dtypes. Identify numeric columns for SUM/AVG and categorical columns for grouping.\n"
        "4. MANDATORY GROUPING: You must group by the categorical columns AND 'ingestion_date'.\n"
        "5. OUTPUT: df.write.mode('overwrite').partitionBy('ingestion_date').parquet(output_path)\n"
        "6. Return ONLY executable Python code without markdown formatting."
    )

    final_gold_code, last_error = _generate_validated_pyspark(
        system_prompt=system_prompt,
        base_prompt="Write the dynamic schema aggregation script based on the rules.",
        retry_prompt_builder=lambda err: (
            f"\n\nPrevious failure error log: {err}\nFix the logic."
        ),
    )

    if final_gold_code is None:
        state["pipeline_status"] = "GOLD_FAILED"
        state["last_error_log"] = f"Gold script generation failure: {last_error}"
        return state

    script_gold_key = f"scripts/gold_{state['execution_id']}.py"
    get_s3_client().put_object(
        Bucket=state["target_bucket"],
        Key=script_gold_key,
        Body=final_gold_code,
    )

    try:
        succeeded, error_log = _run_and_poll_glue_job(
            {
                "--SCRIPT_LOCATION": f"s3://{state['target_bucket']}/{script_gold_key}",
                "--INPUT_PATH": silver_path,
                "--OUTPUT_PATH": gold_path,
            }
        )
        if not succeeded:
            state["pipeline_status"] = "GOLD_FAILED"
            state["last_error_log"] = error_log
            log_reasoning_trace(
                state["execution_id"],
                "Gold Agent",
                f"Gold execution failed: {error_log}",
            )
            return state
    except Exception as gold_exc:
        state["pipeline_status"] = "GOLD_FAILED"
        state["last_error_log"] = str(gold_exc)
        return state

    try:
        _catalog_gold_dataset(clean_dataset_name, gold_path)
    except Exception as crawler_error:
        state["pipeline_status"] = "GOLD_FAILED"
        state["last_error_log"] = f"Crawler Failure: {crawler_error}"
        return state

    state["pipeline_status"] = "SUCCEEDED"
    return state


def healing_agent(state: PipelineState) -> PipelineState:
    """Diagnose failed Glue executions using S3/schema inspection and repair PySpark code."""
    state["current_retry_count"] += 1
    log_reasoning_trace(
        state["execution_id"],
        "Healing Agent",
        f"Attempting recovery #{state['current_retry_count']}",
    )

    diagnostic_report = f"EXECUTION ID: {state['execution_id']}\n"
    try:
        prefix = f"silver/{state['execution_id']}/"
        response = get_s3_client().list_objects_v2(
            Bucket=state["target_bucket"],
            Prefix=prefix,
        )
        if "Contents" not in response:
            diagnostic_report += (
                "CRITICAL: Silver layer is empty. The previous transformation job dropped all data.\n"
            )
        else:
            diagnostic_report += (
                "Silver layer contains data. Transformation worked, likely a column mismatch in Gold.\n"
            )
    except Exception as exc:
        diagnostic_report += f"Could not inspect Silver S3 bucket: {exc}\n"

    raw_schema = state["inferred_metadata"].get("inferred_schema", {})
    silver_columns = [
        re.sub(r"[^a-zA-Z0-9]+", "_", col_name).strip("_").lower()
        for col_name in raw_schema.keys()
    ]
    silver_columns.extend(["ingestion_date", "ingestion_timestamp"])
    diagnostic_report += f"\nEXPECTED SILVER COLUMNS: {silver_columns}\n"

    system_prompt = (
        "You are a Senior Data Reliability Engineer. Your goal is to repair broken ETL pipelines.\n"
        "DIAGNOSTIC PROTOCOL:\n"
        "1. Analyze the 'DIAGNOSTIC REPORT' and 'EXECUTION FAILURE LOG'.\n"
        "2. If the report says Silver layer is empty, the issue is an OVER-AGGRESSIVE FILTER in the previous code. "
        "   RELAX the filter (e.g., use dropna(how='all') instead of dropping specific primary keys).\n"
        "3. If the error is 'Unresolved Column', you MUST ensure your PySpark logic explicitly references "
        "   columns from the 'EXPECTED SILVER COLUMNS' list provided.\n"
        "4. If the error is 'Partition column not found', ensure 'ingestion_date' is included in your groupBy() and write() operations.\n"
        "STRICT RULES:\n"
        "- Do NOT declare input_path or output_path.\n"
        "- Return ONLY clean, executable PySpark code. No markdown, no comments."
    )

    context = (
        f"{diagnostic_report}\nPREVIOUS CODE:\n{state['generated_code']}\n\n"
        f"FAILURE LOG:\n{state['last_error_log']}"
    )

    final_code, _ = _generate_validated_pyspark(
        system_prompt=system_prompt,
        base_prompt=context,
        retry_prompt_builder=lambda err: f"\n\nNew Linting Error: {err}. Fix this.",
    )

    if final_code is None:
        error_msg = "Healing Agent failed after 3 attempts. Manual intervention required."
        log_reasoning_trace(state["execution_id"], "Healing Agent", error_msg)
        raise RuntimeError(error_msg)

    state["generated_code"] = final_code
    get_s3_client().put_object(
        Bucket=state["target_bucket"],
        Key=f"scripts/{state['execution_id']}.py",
        Body=final_code,
    )

    if state["pipeline_status"] != "GOLD_FAILED":
        state["pipeline_status"] = "HEALED"
    return state


def analyst_reporter_agent(state: PipelineState) -> PipelineState:
    """Publish pipeline execution status and diagnostics to Amazon SNS."""
    issue_desc = (
        "None"
        if state["pipeline_status"] in {"SUCCEEDED", "HEALED"}
        else state.get("last_error_log", "")
    )
    if not SNS_TOPIC_ARN:
        print(
            f"[SNS_TOPIC_ARN not set] Pipeline Alert - {state['pipeline_status']} | "
            f"File: {state['target_key']} | Issue: {issue_desc}"
        )
        return state

    get_sns_client().publish(
        TopicArn=SNS_TOPIC_ARN,
        Subject=f"Pipeline Alert - {state['pipeline_status']}",
        Message=(
            f"File: {state['target_key']}\n"
            f"Status: {state['pipeline_status']}\n"
            f"Issue: {issue_desc}"
        ),
    )
    return state


# ==============================================================================
# CONDITIONAL WORKFLOW ROUTING
# ==============================================================================
def operator_routing_conditional_edge(
    state: PipelineState,
) -> Literal["gold_analytics_node", "healing_node", "reporter_node"]:
    """Route Silver compute outcomes to Gold analytics, self-healing, or reporting."""
    if state["pipeline_status"] == "COMPUTE_SUCCESS":
        return "gold_analytics_node"
    return "healing_node" if state["current_retry_count"] < MAX_RETRY_COUNT else "reporter_node"


def gold_routing_conditional_edge(
    state: PipelineState,
) -> Literal["reporter_node", "healing_node"]:
    """Route Gold analytics failures to self-healing within the retry budget."""
    if state["pipeline_status"] == "GOLD_FAILED" and state["current_retry_count"] < MAX_RETRY_COUNT:
        return "healing_node"
    return "reporter_node"


def healing_routing_conditional_edge(
    state: PipelineState,
) -> Literal["operator_node", "gold_analytics_node"]:
    """Re-dispatch repaired scripts to either Silver compute or Gold analytics."""
    if state["pipeline_status"] == "GOLD_FAILED":
        return "gold_analytics_node"
    return "operator_node"


# ==============================================================================
# LANGGRAPH WORKFLOW COMPILATION
# ==============================================================================
def build_workflow() -> Any:
    """Construct and compile the multi-agent LangGraph ETL state machine."""
    workflow = StateGraph(PipelineState)
    workflow.add_node("observer_node", observer_dispatcher_agent)
    workflow.add_node("profiler_node", profiler_agent)
    workflow.add_node("engineer_node", engineer_agent)
    workflow.add_node("operator_node", operator_agent)
    workflow.add_node("gold_analytics_node", gold_analytics_agent)
    workflow.add_node("healing_node", healing_agent)
    workflow.add_node("reporter_node", analyst_reporter_agent)

    workflow.set_entry_point("observer_node")
    workflow.add_edge("observer_node", "profiler_node")
    workflow.add_edge("profiler_node", "engineer_node")
    workflow.add_edge("engineer_node", "operator_node")

    workflow.add_conditional_edges(
        "operator_node",
        operator_routing_conditional_edge,
        {
            "gold_analytics_node": "gold_analytics_node",
            "healing_node": "healing_node",
            "reporter_node": "reporter_node",
        },
    )
    workflow.add_conditional_edges(
        "gold_analytics_node",
        gold_routing_conditional_edge,
        {
            "healing_node": "healing_node",
            "reporter_node": "reporter_node",
        },
    )
    workflow.add_conditional_edges(
        "healing_node",
        healing_routing_conditional_edge,
        {
            "operator_node": "operator_node",
            "gold_analytics_node": "gold_analytics_node",
        },
    )
    workflow.add_edge("reporter_node", END)

    return workflow.compile()


compiled_agent_brain = build_workflow()


# ==============================================================================
# AWS LAMBDA ENTRYPOINT
# ==============================================================================
def lambda_handler(event: dict[str, Any], context: Any) -> dict[str, str]:
    """AWS Lambda entrypoint triggered by Amazon S3 ``bronze/`` object creation events."""
    try:
        s3_record = event["Records"][0]["s3"]
        target_bucket: str = s3_record["bucket"]["name"]
        target_key: str = unquote_plus(s3_record["object"]["key"])
        if target_key.endswith("/") or not target_key.startswith("bronze/"):
            return {"status": "Ignored"}

        initial_state: PipelineState = {
            "execution_id": "",
            "target_bucket": target_bucket,
            "target_key": target_key,
            "file_format": "",
            "inferred_metadata": {},
            "generated_code": "",
            "current_retry_count": 0,
            "last_error_log": "",
            "pipeline_status": "PENDING",
        }
        compiled_agent_brain.invoke(initial_state)
        return {"status": "Success"}
    except Exception as exc:
        print(f"Lambda Error: {exc}")
        return {"status": "Error"}
