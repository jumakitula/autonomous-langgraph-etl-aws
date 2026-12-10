# Configure AWS Glue Job Parameters

Before running the autonomous pipeline, configure the required Spark parameters on your AWS Glue ETL job.

## Step 1: Open the AWS Glue Job

1. Open the **AWS Glue Console**.
2. Select your Glue Job (for example, `autonomous-glue-etl-runner`).
3. Navigate to **Job details** → **Advanced properties**.
4. Scroll down to **Job parameters** and click **Add new parameter**.

Configure the following parameter:

| Key | Value |
| --- | --- |
| `--conf` | `spark.eventLog.rolling.enabled=true --conf spark.sql.catalog.glue_catalog.glue.skip-name-validation=true` |

Save the Glue Job after adding the parameter.

## Why This Configuration Is Required

This pipeline dynamically generates and executes PySpark code using AI agents. During execution, Spark interacts with the AWS Glue Data Catalog and continuously writes Spark event logs.

- `spark.eventLog.rolling.enabled=true`: Enables rolling Spark event logs instead of writing a single continuously growing log file.
- `spark.sql.catalog.glue_catalog.glue.skip-name-validation=true`: Ensures compatibility with dynamic Glue Data Catalog table creation and schema evolution.
