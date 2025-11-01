#!/bin/bash

# Data Pipeline Deployment Script
# This script packages Lambda functions and deploys the CloudFormation stack

set -e  # Exit on error

# Configuration
STACK_NAME="data-pipeline"
ENVIRONMENT="${1:-dev}"  # Default to dev if not specified
REGION="${AWS_REGION:-us-east-1}"
DEPLOYMENT_BUCKET="data-pipeline-deployment-$AWS_ACCOUNT_ID"

echo "======================================"
echo "Data Pipeline Deployment"
echo "======================================"
echo "Stack Name: $STACK_NAME"
echo "Environment: $ENVIRONMENT"
echo "Region: $REGION"
echo ""

# Check if AWS CLI is installed
if ! command -v aws &> /dev/null; then
    echo "Error: AWS CLI is not installed"
    exit 1
fi

# Check if AWS credentials are configured
if ! aws sts get-caller-identity &> /dev/null; then
    echo "Error: AWS credentials are not configured"
    exit 1
fi

# Get AWS Account ID
AWS_ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)
echo "AWS Account ID: $AWS_ACCOUNT_ID"
echo ""

# Create deployment bucket if it doesn't exist
echo "Checking deployment bucket..."
if ! aws s3 ls "s3://$DEPLOYMENT_BUCKET" 2>/dev/null; then
    echo "Creating deployment bucket: $DEPLOYMENT_BUCKET"
    aws s3 mb "s3://$DEPLOYMENT_BUCKET" --region "$REGION"
else
    echo "Deployment bucket exists: $DEPLOYMENT_BUCKET"
fi
echo ""

# Package Lambda functions
echo "Packaging Lambda functions..."
PACKAGE_DIR="lambda-packages"
mkdir -p "$PACKAGE_DIR"

# Function to package a Lambda
package_lambda() {
    local lambda_name=$1
    echo "  Packaging $lambda_name..."
    
    # Create temporary directory
    local temp_dir="$PACKAGE_DIR/$lambda_name"
    mkdir -p "$temp_dir"
    
    # Copy Lambda code
    cp "lambdas/$lambda_name.py" "$temp_dir/"
    cp "lambdas/utils.py" "$temp_dir/"
    
    # Install dependencies
    if [ -f "lambdas/requirements.txt" ]; then
        pip install -r lambdas/requirements.txt -t "$temp_dir" --quiet
    fi
    
    # Create ZIP file
    cd "$temp_dir"
    zip -r "../$lambda_name.zip" . > /dev/null
    cd - > /dev/null
    
    # Upload to S3
    aws s3 cp "$PACKAGE_DIR/$lambda_name.zip" "s3://$DEPLOYMENT_BUCKET/lambdas/$lambda_name.zip"
    
    echo "    ✓ Uploaded $lambda_name.zip"
}

# Package all Lambdas
package_lambda "validator"
package_lambda "transformer"
package_lambda "dq_checker"
package_lambda "notifier"

echo ""

# Deploy CloudFormation stack
echo "Deploying CloudFormation stack..."

aws cloudformation deploy \
    --template-file cloudformation/pipeline-stack.yaml \
    --stack-name "$STACK_NAME-$ENVIRONMENT" \
    --parameter-overrides \
        Environment="$ENVIRONMENT" \
    --capabilities CAPABILITY_NAMED_IAM \
    --region "$REGION" \
    --no-fail-on-empty-changeset

echo ""
echo "======================================"
echo "Deployment Complete!"
echo "======================================"

# Get stack outputs
echo ""
echo "Stack Outputs:"
aws cloudformation describe-stacks \
    --stack-name "$STACK_NAME-$ENVIRONMENT" \
    --query 'Stacks[0].Outputs[*].[OutputKey,OutputValue]' \
    --output table \
    --region "$REGION"

echo ""
echo "Next Steps:"
echo "1. Update Lambda function code:"
echo "   - Upload validator.zip, transformer.zip, dq_checker.zip, notifier.zip"
echo "2. Upload test data to the raw bucket"
echo "3. Monitor Step Functions execution"
echo ""
