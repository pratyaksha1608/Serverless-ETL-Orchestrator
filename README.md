# Data Pipeline Project

Event-driven data pipeline on AWS that validates, transforms, and quality-checks incoming data files.

## Architecture

```
S3 Upload → EventBridge → Step Functions → Lambda Functions → Notifications
                              ├─ Validator
                              ├─ Transformer (→ Glue Crawler)
                              ├─ DQ Checker (Athena)
                              └─ Notifier (SNS/Slack)
```

## Features

✅ **Event-driven ingestion**: S3 upload triggers Step Functions workflow  
✅ **Schema validation**: Validates CSV/JSON against predefined schemas  
✅ **Auto-transformation**: Converts to partitioned Parquet format  
✅ **Data quality checks**: Athena queries for row counts, NULL%, freshness  
✅ **Smart routing**: Failed files quarantined with detailed reasons  
✅ **Notifications**: SNS and Slack alerts for success/failure  
✅ **Observability**: CloudWatch metrics, logs, and retries built-in

## Project Structure

```
data-pipeline/
├── lambdas/
│   ├── validator.py          # Schema & data validation
│   ├── transformer.py         # CSV/JSON → Parquet conversion
│   ├── dq_checker.py          # Athena-based quality checks
│   ├── notifier.py            # SNS/Slack notifications
│   ├── utils.py               # Shared utilities
│   └── requirements.txt       # Python dependencies
│
├── cloudformation/
│   └── pipeline-stack.yaml    # Complete infrastructure
│
├── queries/
│   ├── row_count.sql          # Row count validation
│   ├── null_check.sql         # NULL percentage check
│   ├── freshness_check.sql    # Data recency check
│   ├── duplicate_check.sql    # Duplicate detection
│   └── range_check.sql        # Numeric range validation
│
├── schemas/
│   └── data_schema.json       # Data schemas & DQ rules
│
├── step-functions/
│   └── pipeline.asl.json      # Step Functions definition
│
├── config.yaml                # Pipeline configuration
├── deploy.sh                  # Deployment script
└── README.md                  # This file
```

## Prerequisites

- AWS Account with appropriate permissions
- AWS CLI configured (`aws configure`)
- Python 3.11+
- Bash shell (for deployment script)

## Quick Start

### 1. Clone and Configure

```bash
# Update configuration
vi config.yaml  # Edit settings as needed

# Update email in CloudFormation template
vi cloudformation/pipeline-stack.yaml
# Change: Endpoint: data-team@example.com
```

### 2. Deploy Infrastructure

```bash
# Make deploy script executable
chmod +x deploy.sh

# Deploy to dev environment
./deploy.sh dev

# Or deploy to prod
./deploy.sh prod
```

### 3. Update Lambda Code

After initial deployment, package and upload Lambda code:

```bash
# Create deployment package
cd lambdas
pip install -r requirements.txt -t package/
cp *.py package/
cd package && zip -r ../lambda-package.zip . && cd ..

# Upload to each Lambda function
aws lambda update-function-code \
  --function-name data-pipeline-validator-dev \
  --zip-file fileb://lambda-package.zip

# Repeat for transformer, dq_checker, notifier
```

### 4. Test the Pipeline

Upload a test file to the raw bucket:

```bash
# Get bucket name from stack outputs
RAW_BUCKET=$(aws cloudformation describe-stacks \
  --stack-name data-pipeline-dev \
  --query 'Stacks[0].Outputs[?OutputKey==`RawBucketName`].OutputValue' \
  --output text)

# Upload test CSV
aws s3 cp test-data/valid_data.csv s3://$RAW_BUCKET/raw/customers/
```

### 5. Monitor Execution

```bash
# View Step Functions execution
aws stepfunctions list-executions \
  --state-machine-arn <STATE_MACHINE_ARN>

# View Lambda logs
aws logs tail /aws/lambda/data-pipeline-validator-dev --follow
```

## Data Schemas

Define your data schemas in `schemas/data_schema.json`:

```json
{
  "customers": {
    "columns": ["customer_id", "name", "email", "created_at"],
    "required": ["customer_id", "email"],
    "types": {
      "customer_id": "int",
      "name": "str",
      "email": "str",
      "created_at": "str"
    }
  }
}
```

## Pipeline Flow

1. **Upload**: File uploaded to `s3://raw-bucket/raw/{schema_name}/file.csv`
2. **Trigger**: EventBridge detects upload, triggers Step Functions
3. **Validate**: Lambda checks schema, types, required fields
4. **Transform**: Converts to Parquet, partitions by date
5. **Catalog**: Glue Crawler updates table metadata
6. **Quality Check**: Athena queries validate data quality
7. **Route**: Success → Notify | Failure → Quarantine + Notify

## Configuration

### Environment Variables

Set in CloudFormation or via Lambda console:

- `QUARANTINE_BUCKET`: Bucket for failed files
- `CURATED_BUCKET`: Bucket for processed Parquet files
- `ATHENA_DATABASE`: Glue database name
- `ATHENA_OUTPUT_BUCKET`: Athena query results location
- `SNS_TOPIC_ARN`: SNS topic for notifications
- `SLACK_WEBHOOK_URL`: Slack webhook (optional)
- `MIN_ROWS`: Minimum row count threshold
- `MAX_NULL_PCT`: Maximum NULL percentage allowed
- `MAX_AGE_HOURS`: Maximum data age in hours

### Data Quality Rules

Configure in `config.yaml`:

```yaml
data_quality:
  schema_rules:
    customers:
      min_rows: 10
      max_null_pct: 5.0
      max_age_hours: 24
```

## Notifications

### SNS Email

Automatically subscribed via CloudFormation. Confirm subscription email.

### Slack

Set webhook URL as parameter during deployment:

```bash
aws cloudformation deploy \
  --template-file cloudformation/pipeline-stack.yaml \
  --stack-name data-pipeline-dev \
  --parameter-overrides \
      Environment=dev \
      SlackWebhookUrl=https://hooks.slack.com/services/YOUR/WEBHOOK/URL
```

## Monitoring

### CloudWatch Metrics

Custom metrics published to `DataPipeline` namespace:
- `ValidationSuccess/Failed`
- `TransformationSuccess/Error`
- `DQ_*_passed/failed`
- `RowsValidated`
- `RecordsTransformed`

### CloudWatch Logs

Log groups:
- `/aws/lambda/data-pipeline-validator-{env}`
- `/aws/lambda/data-pipeline-transformer-{env}`
- `/aws/lambda/data-pipeline-dq-checker-{env}`
- `/aws/lambda/data-pipeline-notifier-{env}`
- `/aws/stepfunctions/data-pipeline-{env}`

### Queries

```bash
# View recent executions
aws stepfunctions list-executions \
  --state-machine-arn <ARN> \
  --max-results 10

# Get execution details
aws stepfunctions describe-execution \
  --execution-arn <EXECUTION_ARN>
```

## Troubleshooting

### Files Not Being Processed

1. Check EventBridge rule is enabled
2. Verify S3 EventBridge notifications are enabled
3. Check file path matches pattern: `raw/{schema_name}/*`

### Validation Failures

1. Check logs: `/aws/lambda/data-pipeline-validator-{env}`
2. View quarantined file metadata in S3
3. Verify schema definition matches file structure

### Transformation Errors

1. Ensure PyArrow is included in Lambda package
2. Check memory limits (increase if needed)
3. Verify file encoding is UTF-8

### Data Quality Failures

1. Check Athena query results in S3
2. Verify Glue Crawler has run successfully
3. Confirm table exists in Glue Data Catalog

## Cleanup

Remove all resources:

```bash
# Delete CloudFormation stack
aws cloudformation delete-stack --stack-name data-pipeline-dev

# Empty and delete S3 buckets (if needed)
aws s3 rm s3://data-pipeline-raw-<account-id>-dev --recursive
aws s3 rb s3://data-pipeline-raw-<account-id>-dev
```

## Cost Optimization

For a personal project:
- Use S3 Intelligent-Tiering for raw data
- Set short retention on Athena results (7 days)
- Use Lambda reserved concurrency = 1 to control costs
- Delete quarantined files after 30 days

## Extension Ideas

- Add more data quality checks (uniqueness, referential integrity)
- Implement data lineage tracking
- Add data masking for PII
- Create CloudWatch Dashboard
- Add API Gateway for manual triggers
- Implement dead-letter queues for failed executions

## License

MIT License - Free for personal use

## Support

For issues or questions, check:
1. CloudWatch Logs for error details
2. Step Functions execution history
3. AWS documentation
