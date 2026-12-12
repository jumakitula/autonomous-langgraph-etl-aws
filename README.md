# Autonomous Multi-Agent ETL Pipeline (LangGraph + AWS Glue)

![Python](https://img.shields.io/badge/Python-3.12-3776AB?style=for-the-badge&logo=python&logoColor=white)
![LangGraph](https://img.shields.io/badge/LangGraph-Multi--Agent-1C3C3C?style=for-the-badge&logo=langchain&logoColor=white)
![Google Gemini](https://img.shields.io/badge/Google_Gemini-langchain--google--genai-4285F4?style=for-the-badge&logo=googlegemini&logoColor=white)
![OpenAI](https://img.shields.io/badge/OpenAI-Optional_Provider-412991?style=for-the-badge&logo=openai&logoColor=white)
![AWS Glue](https://img.shields.io/badge/AWS_Glue-PySpark-FF9900?style=for-the-badge&logo=amazonaws&logoColor=white)
![AWS Lambda](https://img.shields.io/badge/AWS_Lambda-Event--Driven-FF9900?style=for-the-badge&logo=awslambda&logoColor=white)
![Amazon S3](https://img.shields.io/badge/Amazon_S3-Medallion_Lakehouse-569A31?style=for-the-badge&logo=amazons3&logoColor=white)
![Amazon DynamoDB](https://img.shields.io/badge/Amazon_DynamoDB-Agent_Memory-4053D6?style=for-the-badge&logo=amazondynamodb&logoColor=white)

An **event-driven, self-healing autonomous data engineering platform** built with **LangGraph**, **Google Gemini / OpenAI**, **AWS Lambda**, and **AWS Glue (PySpark)**. Whenever a raw dataset (CSV, JSON, or Excel) lands in Amazon S3, a stateful multi-agent workflow automatically infers its schema, synthesizes and validates production PySpark transformations, executes distributed Bronze → Silver → Gold processing, repairs broken jobs autonomously on failure, catalogs Gold tables for Amazon Athena, and dispatches operational alerts via Amazon SNS.

---

## Architecture

![Autonomous LangGraph ETL Architecture](docs/architecture.png)

### Multi-Agent Execution Flow

```mermaid
flowchart LR
    S3B["S3 Bronze (`bronze/`)"] -->|S3 Event| L["AWS Lambda (`lambda_handler`)"]
    L --> OBS["Observer / Dispatcher"]
    OBS --> PROF["Profiler Agent (Gemini / OpenAI)"]
    PROF -->|Schema -> DynamoDB| ENG["Engineer Agent + Compile Gate"]
    ENG -->|Validated Script -> S3| OP["Operator Agent -> AWS Glue (PySpark)"]
    OP -->|Success -> Silver Parquet| GOLD["Gold Analytics + Glue Crawler"]
    GOLD -->|Athena Table Ready| REP["Analyst Reporter -> Amazon SNS"]
    OP -->|FAILED <= MAX_RETRY_COUNT| HEAL["Healing Agent (Logs + S3 Inspection)"]
    HEAL -->|Patched Script| OP
```

### Key Engineering Highlights

- **Multi-Provider LLM Abstraction (`src/langgraph_orchestrator.py`)**: Supports **Google Gemini** (`langchain-google-genai`) as a first-class provider alongside **OpenAI**, selectable via `LLM_PROVIDER` without altering orchestration logic.
- **Deterministic PySpark Sanitizer & Compile Gate**: Before dispatching any LLM-generated script to AWS Glue, `sanitize_generated_pyspark()` strips hallucinated paths and duplicate boilerplate, restores missing PySpark imports, enforces `overwrite` partitioning, and validates syntax via `compile_check()`.
- **Self-Healing Execution Loop**: If a Silver or Gold Glue job fails, `healing_agent()` inspects whether the Silver S3 prefix is empty, cross-references expected normalized column names with CloudWatch/Glue error logs, rewrites the PySpark script, and re-dispatches up to `MAX_RETRY_COUNT` attempts.
- **Dynamic Glue Bootloader (`src/glue_etl_runner.py`)**: A reusable AWS Glue runner fetches the generated S3 script at runtime (`--SCRIPT_LOCATION`) and executes it inside a managed Glue/Spark context.
- **Persistent AI Memory & Traceability**: Schema evolution (`pipeline_metadata`) and per-node agent reasoning decisions (`reasoning_traces`) are persisted in Amazon DynamoDB.

---

## Medallion Architecture Workflow (`Bronze → Silver → Gold`)

1. **Ingestion & Event Trigger (`bronze/`)**
   - Raw datasets (`CSV`, `JSON`, `XLSX/XLS`) are uploaded to `s3://<bucket>/bronze/<dataset>`.
   - Amazon S3 Event Notifications invoke the orchestrator AWS Lambda (`lambda_handler`).
2. **Observer / Dispatcher (`observer_dispatcher_agent`)**
   - Generates a unique `execution_id`, initializes `PipelineState`, and logs the run start to DynamoDB.
3. **Profiler Agent (`profiler_agent`)**
   - Streams a byte-range sample (or parses `.xlsx` XML headers directly) and uses the LLM to infer file format and schema, storing the captured schema in `pipeline_metadata`.
4. **Bronze → Silver Engineering & Compute (`engineer_agent` → `operator_agent`)**
   - Generates PySpark code to flatten nested JSON, standardize column names to `snake_case`, deduplicate rows, drop fully null records, dynamically cast numeric strings, and enrich with `ingestion_date` and `ingestion_timestamp`.
   - Uploads the validated script to `s3://<bucket>/scripts/<execution_id>.py` and triggers AWS Glue (`glue_etl_runner.py`), writing partitioned Parquet output to `s3://<bucket>/silver/<execution_id>/`.
5. **Silver → Gold Analytics & Cataloging (`gold_analytics_agent`)**
   - Synthesizes dynamic schema aggregations (grouping by categorical columns + `ingestion_date`, computing `SUM`/`AVG` over numeric columns) and writes partitioned Parquet tables to `s3://<bucket>/gold/<dataset_name>/`.
   - Creates/updates and executes an AWS Glue Crawler to register `gold_<dataset_name>` in the Glue Data Catalog (`autonomous_ai_database`) for serverless Amazon Athena queries.
6. **Self-Healing & Reporting (`healing_agent` → `analyst_reporter_agent`)**
   - On `FAILED` or `GOLD_FAILED` states (within `MAX_RETRY_COUNT`), `healing_agent` diagnoses S3 Silver state and Glue error logs, repairs the script, and routes back to compute.
   - `analyst_reporter_agent` publishes final status and diagnostics to Amazon SNS.

---

## Repository Structure

```text
autonomous-langgraph-etl-aws/
├── docs/
│   ├── architecture.png          # End-to-end AWS & LangGraph architecture diagram
│   ├── glue-job-parameters.md    # Required Spark --conf settings for AWS Glue
│   └── lambda-layers.md          # Python 3.12 Lambda Layer build & IAM PassRole guide
├── sample_data/
│   ├── ONTIME_REPORTING_021.csv  # Airline on-time performance sample dataset
│   ├── Patients_Data.csv         # Healthcare patient records sample dataset
│   ├── Supply_Chain_Data.csv     # Global supply chain & orders sample dataset
│   └── airports.json             # Nested JSON airports reference dataset
├── src/
│   ├── glue_etl_runner.py        # AWS Glue runtime bootloader for S3 PySpark scripts
│   └── langgraph_orchestrator.py # LangGraph multi-agent workflow & Lambda handler
├── .env.example                  # Environment variable template (AWS + Gemini/OpenAI)
├── .gitignore                    # Git ignore rules for Python, envs, and layer zips
├── requirements.txt              # Python dependencies for local dev & packaging
└── README.md
```

---

## Setup & Deployment

### 1. Local Environment Setup

```bash
git clone https://github.com/jumakitula/autonomous-langgraph-etl-aws.git
cd autonomous-langgraph-etl-aws

python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements.txt

cp .env.example .env
# Populate AWS_* variables and either GOOGLE_API_KEY (recommended) or OPENAI_API_KEY
```

Verify syntax and graph compilation locally:

```bash
python3 -m py_compile src/langgraph_orchestrator.py src/glue_etl_runner.py
python3 -c "from src.langgraph_orchestrator import compiled_agent_brain; print(list(compiled_agent_brain.nodes.keys()))"
```

### 2. AWS Infrastructure Setup

1. **Amazon S3**: Create a lakehouse bucket with prefixes `bronze/`, `silver/`, `gold/`, and `scripts/`, and upload `src/glue_etl_runner.py` as your Glue job script.
2. **Amazon DynamoDB**:
   - Create table `pipeline_metadata` (partition key: `dataset_id` `S`).
   - Create table `reasoning_traces` (partition key: `execution_id` `S`, sort key: `timestamp` `S`).
3. **AWS Glue**:
   - Create a Glue database (`autonomous_ai_database`) and Glue Job (`autonomous-glue-etl-runner`) pointing to `glue_etl_runner.py`.
   - Apply the Spark parameters documented in [docs/glue-job-parameters.md](docs/glue-job-parameters.md).
4. **AWS Lambda & IAM**:
   - Build and attach the Python 3.12 Lambda Layers (`langgraph` + `langchain-google-genai` or `openai`) using [docs/lambda-layers.md](docs/lambda-layers.md).
   - Deploy `src/langgraph_orchestrator.py` with handler `langgraph_orchestrator.lambda_handler`, configure the `.env.example` environment variables, attach the `iam:PassRole` policy, and add an S3 `ObjectCreated` trigger filtered on prefix `bronze/`.
5. **Amazon SNS**: Create an SNS topic for pipeline alerts and set `SNS_TOPIC_ARN` on the Lambda function.

### 3. Triggering a Sample Run

Upload any file from `sample_data/` to your S3 `bronze/` prefix:

```bash
aws s3 cp sample_data/airports.json s3://<YOUR_S3_BUCKET_NAME>/bronze/airports.json
aws s3 cp sample_data/Supply_Chain_Data.csv s3://<YOUR_S3_BUCKET_NAME>/bronze/Supply_Chain_Data.csv
```
