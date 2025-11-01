"""
Transformer Lambda: Converts CSV/JSON to partitioned Parquet format
Writes to curated S3 bucket and triggers Glue Crawler
"""
import json
import csv
import io
import os
from datetime import datetime
import boto3
import pyarrow as pa
import pyarrow.parquet as pq
from typing import Dict, Any, List
from utils import (
    logger, get_s3_object, put_s3_object,
    publish_metric, format_error_response, format_success_response
)

# AWS clients
glue_client = boto3.client('glue')


def parse_csv_to_records(data: bytes) -> List[Dict[str, Any]]:
    """
    Parse CSV data to list of records
    
    Args:
        data: CSV content as bytes
        
    Returns:
        List of dictionaries
    """
    text = data.decode('utf-8')
    reader = csv.DictReader(io.StringIO(text))
    return list(reader)


def parse_json_to_records(data: bytes) -> List[Dict[str, Any]]:
    """
    Parse JSON data to list of records
    
    Args:
        data: JSON content as bytes
        
    Returns:
        List of dictionaries
    """
    text = data.decode('utf-8')
    records = json.loads(text)
    
    # Handle both single object and array
    if not isinstance(records, list):
        records = [records]
    
    return records


def infer_partition_key(key: str, schema_name: str) -> str:
    """
    Infer partition key from filename or use current date
    
    Args:
        key: S3 object key
        schema_name: Schema/table name
        
    Returns:
        Partition string (e.g., 'year=2024/month=01/day=15')
    """
    # Try to extract date from filename (e.g., customers_20240115.csv)
    filename = key.split('/')[-1]
    
    # Check for date patterns in filename
    import re
    date_match = re.search(r'(\d{4})[-_]?(\d{2})[-_]?(\d{2})', filename)
    
    if date_match:
        year, month, day = date_match.groups()
    else:
        # Use current date
        now = datetime.utcnow()
        year = now.strftime('%Y')
        month = now.strftime('%m')
        day = now.strftime('%d')
    
    return f"year={year}/month={month}/day={day}"


def convert_to_parquet(records: List[Dict[str, Any]]) -> bytes:
    """
    Convert records to Parquet format
    
    Args:
        records: List of dictionaries
        
    Returns:
        Parquet file as bytes
    """
    # Create PyArrow table from records
    table = pa.Table.from_pylist(records)
    
    # Write to buffer
    buffer = io.BytesIO()
    pq.write_table(table, buffer, compression='snappy')
    buffer.seek(0)
    
    return buffer.read()


def build_curated_key(schema_name: str, partition: str, original_key: str) -> str:
    """
    Build S3 key for curated/partitioned file
    
    Args:
        schema_name: Table/schema name
        partition: Partition string
        original_key: Original S3 key
        
    Returns:
        New S3 key for curated bucket
    """
    # Extract original filename without extension
    filename = original_key.split('/')[-1]
    base_name = filename.rsplit('.', 1)[0]
    
    # Build curated path: curated/SCHEMA/year=YYYY/month=MM/day=DD/file.parquet
    timestamp = datetime.utcnow().strftime('%Y%m%d_%H%M%S')
    parquet_filename = f"{base_name}_{timestamp}.parquet"
    
    return f"curated/{schema_name}/{partition}/{parquet_filename}"


def trigger_glue_crawler(crawler_name: str) -> bool:
    """
    Trigger Glue Crawler to update table schema
    
    Args:
        crawler_name: Name of the Glue Crawler
        
    Returns:
        True if triggered successfully
    """
    try:
        response = glue_client.start_crawler(Name=crawler_name)
        logger.info(f"Started Glue Crawler: {crawler_name}")
        return True
    except glue_client.exceptions.CrawlerRunningException:
        logger.info(f"Crawler {crawler_name} is already running")
        return True
    except Exception as e:
        logger.error(f"Error starting Glue Crawler: {str(e)}")
        return False


def lambda_handler(event: Dict[str, Any], context: Any) -> Dict[str, Any]:
    """
    Main Lambda handler for transformation
    
    Args:
        event: Step Functions input from validator
        context: Lambda context
        
    Returns:
        Transformation result
    """
    try:
        # Extract data from previous step
        data = event.get('data', {})
        bucket = data['bucket']
        key = data['key']
        schema_name = data['schema_name']
        file_type = data['file_type']
        
        logger.info(f"Transforming file: s3://{bucket}/{key}")
        
        # Get file from S3
        file_data = get_s3_object(bucket, key)
        
        # Parse to records based on file type
        if file_type == 'csv':
            records = parse_csv_to_records(file_data)
        elif file_type == 'json':
            records = parse_json_to_records(file_data)
        else:
            raise ValueError(f"Unsupported file type: {file_type}")
        
        if not records:
            raise ValueError("No records to transform")
        
        logger.info(f"Parsed {len(records)} records")
        
        # Convert to Parquet
        parquet_data = convert_to_parquet(records)
        logger.info(f"Converted to Parquet ({len(parquet_data)} bytes)")
        
        # Determine partition and curated key
        partition = infer_partition_key(key, schema_name)
        curated_bucket = os.environ.get('CURATED_BUCKET', bucket)
        curated_key = build_curated_key(schema_name, partition, key)
        
        # Write to curated bucket
        put_s3_object(curated_bucket, curated_key, parquet_data, 'application/parquet')
        logger.info(f"Written to s3://{curated_bucket}/{curated_key}")
        
        # Trigger Glue Crawler
        crawler_name = os.environ.get('GLUE_CRAWLER_NAME', 'data-pipeline-crawler')
        crawler_started = trigger_glue_crawler(crawler_name)
        
        # Publish metrics
        publish_metric('TransformationSuccess', 1)
        publish_metric('RecordsTransformed', len(records))
        
        return format_success_response(
            'File transformed successfully',
            {
                'source_bucket': bucket,
                'source_key': key,
                'curated_bucket': curated_bucket,
                'curated_key': curated_key,
                'schema_name': schema_name,
                'partition': partition,
                'record_count': len(records),
                'parquet_size': len(parquet_data),
                'crawler_started': crawler_started
            }
        )
    
    except Exception as e:
        logger.error(f"Transformation error: {str(e)}", exc_info=True)
        publish_metric('TransformationError', 1)
        return format_error_response(f"Transformation error: {str(e)}")
