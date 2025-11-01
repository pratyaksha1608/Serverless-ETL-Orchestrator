"""
Shared utility functions for the data pipeline Lambdas
"""
import json
import logging
import boto3
from datetime import datetime
from typing import Dict, Any, Optional

# Configure logging
logger = logging.getLogger()
logger.setLevel(logging.INFO)

# AWS clients
s3_client = boto3.client('s3')
cloudwatch = boto3.client('cloudwatch')


def get_s3_object(bucket: str, key: str) -> bytes:
    """
    Retrieve an object from S3
    
    Args:
        bucket: S3 bucket name
        key: S3 object key
        
    Returns:
        Object content as bytes
    """
    try:
        response = s3_client.get_object(Bucket=bucket, Key=key)
        return response['Body'].read()
    except Exception as e:
        logger.error(f"Error reading S3 object s3://{bucket}/{key}: {str(e)}")
        raise


def put_s3_object(bucket: str, key: str, data: bytes, content_type: str = 'application/octet-stream') -> None:
    """
    Write an object to S3
    
    Args:
        bucket: S3 bucket name
        key: S3 object key
        data: Data to write
        content_type: Content type of the object
    """
    try:
        s3_client.put_object(
            Bucket=bucket,
            Key=key,
            Body=data,
            ContentType=content_type
        )
        logger.info(f"Successfully wrote to s3://{bucket}/{key}")
    except Exception as e:
        logger.error(f"Error writing to S3 s3://{bucket}/{key}: {str(e)}")
        raise


def move_to_quarantine(source_bucket: str, source_key: str, quarantine_bucket: str, reason: str) -> None:
    """
    Move a file to quarantine with metadata about why it failed
    
    Args:
        source_bucket: Source bucket name
        source_key: Source object key
        quarantine_bucket: Quarantine bucket name
        reason: Reason for quarantine
    """
    try:
        # Create quarantine key with timestamp
        timestamp = datetime.utcnow().strftime('%Y%m%d_%H%M%S')
        quarantine_key = f"quarantine/{timestamp}/{source_key}"
        
        # Copy to quarantine with metadata
        s3_client.copy_object(
            CopySource={'Bucket': source_bucket, 'Key': source_key},
            Bucket=quarantine_bucket,
            Key=quarantine_key,
            Metadata={
                'quarantine-reason': reason,
                'original-bucket': source_bucket,
                'original-key': source_key,
                'quarantine-timestamp': timestamp
            }
        )
        
        logger.info(f"Moved {source_key} to quarantine: {reason}")
    except Exception as e:
        logger.error(f"Error moving to quarantine: {str(e)}")
        raise


def publish_metric(metric_name: str, value: float, unit: str = 'Count', namespace: str = 'DataPipeline') -> None:
    """
    Publish a custom CloudWatch metric
    
    Args:
        metric_name: Name of the metric
        value: Metric value
        unit: Metric unit (Count, Seconds, etc.)
        namespace: CloudWatch namespace
    """
    try:
        cloudwatch.put_metric_data(
            Namespace=namespace,
            MetricData=[
                {
                    'MetricName': metric_name,
                    'Value': value,
                    'Unit': unit,
                    'Timestamp': datetime.utcnow()
                }
            ]
        )
    except Exception as e:
        logger.error(f"Error publishing metric {metric_name}: {str(e)}")
        # Don't raise - metrics shouldn't break the pipeline


def parse_s3_event(event: Dict[str, Any]) -> tuple[str, str]:
    """
    Parse S3 event notification to extract bucket and key
    
    Args:
        event: Lambda event from S3
        
    Returns:
        Tuple of (bucket_name, object_key)
    """
    try:
        record = event['Records'][0]
        bucket = record['s3']['bucket']['name']
        key = record['s3']['object']['key']
        return bucket, key
    except (KeyError, IndexError) as e:
        logger.error(f"Invalid S3 event format: {str(e)}")
        raise ValueError("Invalid S3 event format")


def format_error_response(error_message: str, details: Optional[Dict] = None) -> Dict[str, Any]:
    """
    Format a standardized error response
    
    Args:
        error_message: Error message
        details: Additional error details
        
    Returns:
        Formatted error dict
    """
    response = {
        'status': 'error',
        'error': error_message,
        'timestamp': datetime.utcnow().isoformat()
    }
    
    if details:
        response['details'] = details
    
    return response


def format_success_response(message: str, data: Optional[Dict] = None) -> Dict[str, Any]:
    """
    Format a standardized success response
    
    Args:
        message: Success message
        data: Additional data to include
        
    Returns:
        Formatted success dict
    """
    response = {
        'status': 'success',
        'message': message,
        'timestamp': datetime.utcnow().isoformat()
    }
    
    if data:
        response['data'] = data
    
    return response
