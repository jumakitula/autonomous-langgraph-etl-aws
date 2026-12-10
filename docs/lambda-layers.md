# Creating AWS Lambda Layers & IAM PassRole Policy

Package the LangGraph orchestration runtime and your chosen LLM provider SDK as Python 3.12 AWS Lambda Layers.

---

## 1. LangGraph Orchestration Layer

### Build and Package

```bash
mkdir -p agent_layer/python && cd agent_layer

# Download Python 3.12 Linux x86_64 binaries for AWS Lambda
pip install \
    --platform manylinux2014_x86_64 \
    --implementation cp \
    --python-version 3.12 \
    --only-binary=:all: \
    -t python/ \
    langgraph langchain-core langchain-aws pydantic requests

zip -r langgraph_layer.zip python/
aws s3 cp langgraph_layer.zip s3://<YOUR_S3_BUCKET_NAME>/layers/langgraph_layer.zip
```

### Deploy to AWS

1. Open **AWS Lambda Console** → **Layers** → **Create layer**.
2. Name the layer `langgraph-orchestrator-layer`.
3. Select **Upload a file from Amazon S3** and enter `s3://<YOUR_S3_BUCKET_NAME>/layers/langgraph_layer.zip`.
4. Set **Compatible runtimes** to **Python 3.12** and click **Create**.
5. Attach the layer to your orchestrator Lambda function.

---

## 2. LLM Provider Layer (Google Gemini or OpenAI)

### Option A: Google Gemini Layer (`langchain-google-genai`)

```bash
mkdir -p gemini_layer/python && cd gemini_layer

pip install \
    --platform manylinux2014_x86_64 \
    --implementation cp \
    --python-version 3.12 \
    --only-binary=:all: \
    -t python/ \
    langchain-google-genai

zip -r gemini_layer.zip python/
aws s3 cp gemini_layer.zip s3://<YOUR_S3_BUCKET_NAME>/layers/gemini_layer.zip
```

### Option B: OpenAI Layer (`openai`, Optional)

```bash
mkdir -p openai_layer/python && cd openai_layer

pip install \
    --platform manylinux2014_x86_64 \
    --implementation cp \
    --python-version 3.12 \
    --only-binary=:all: \
    -t python/ \
    openai

zip -r openai_layer.zip python/
aws s3 cp openai_layer.zip s3://<YOUR_S3_BUCKET_NAME>/layers/openai_layer.zip
```

### Deploy to AWS

1. Open **AWS Lambda Console** → **Layers** → **Create layer**.
2. Name the layer (e.g., `gemini-genai-layer` or `openai-layer`).
3. Choose **Upload a file from Amazon S3** and provide the corresponding S3 URI (`https://<YOUR_S3_BUCKET_NAME>.s3.amazonaws.com/layers/<LAYER_ZIP>`).
4. Set **Compatible runtimes** to **Python 3.12** and click **Create**.
5. Open your Lambda function → **Layers** → **Add a layer** → **Custom layers** and attach the created layer.

---

## 3. IAM `iam:PassRole` Policy

Your Lambda execution role needs `iam:PassRole` permission so the Gold Analytics Agent can create/update the AWS Glue Crawler using the Glue service role.

1. Open the **AWS IAM Console** → **Roles**.
2. Search for and open your Lambda execution role (`<YOUR_LAMBDA_EXECUTION_ROLE_NAME>`).
3. Under **Permissions**, click **Add permissions** → **Create inline policy**.
4. Switch to the **JSON** tab and paste:

```json
{
    "Version": "2012-10-17",
    "Statement": [
        {
            "Effect": "Allow",
            "Action": "iam:PassRole",
            "Resource": "arn:aws:iam::<YOUR_AWS_ACCOUNT_ID>:role/<YOUR_GLUE_SERVICE_ROLE_NAME>"
        }
    ]
}
```

5. Click **Next**, name the policy `AllowPassRoleToGlue`, and click **Create policy**.
