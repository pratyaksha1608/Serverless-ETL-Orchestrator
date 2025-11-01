"""
Validator Lambda: Validates CSV/JSON files against schema definitions
Triggered by S3 upload event via Step Functions
"""
import json
import csv
import io
import os
from typing import Dict, Any, List
from utils import (
    logger, get_s3_object, move_to_quarantine, 
    publish_metric, format_error_response, format_success_response
)


def load_schema(schema_name: str) -> Dict[str, Any]:
    """
    Load schema definition from S3 or environment
    
    Args:
        schema_name: Name of the schema (e.g., 'customers', 'orders')
        
    Returns:
        Schema definition dict
    """
    # In production, load from S3. For now, return sample schemas
    schemas = {
        'customers': {
            'columns': ['customer_id', 'name', 'email', 'created_at'],
            'required': ['customer_id', 'email'],
            'types': {
                'customer_id': 'int',
                'name': 'str',
                'email': 'str',
                'created_at': 'str'
            }
        },
        'orders': {
            'columns': ['order_id', 'customer_id', 'amount', 'order_date'],
            'required': ['order_id', 'customer_id', 'amount'],
            'types': {
                'order_id': 'int',
                'customer_id': 'int',
                'amount': 'float',
                'order_date': 'str'
            }
        }
    }
    
    return schemas.get(schema_name, {})


def detect_file_type(key: str) -> str:
    """
    Detect file type from S3 key
    
    Args:
        key: S3 object key
        
    Returns:
        File type ('csv' or 'json')
    """
    if key.lower().endswith('.csv'):
        return 'csv'
    elif key.lower().endswith('.json'):
        return 'json'
    else:
        raise ValueError(f"Unsupported file type for {key}")


def infer_schema_name(key: str) -> str:
    """
    Infer schema name from file path
    
    Args:
        key: S3 object key (e.g., 'raw/customers/2024-01-01.csv')
        
    Returns:
        Schema name
    """
    # Extract schema name from path: raw/SCHEMA_NAME/file.csv
    parts = key.split('/')
    if len(parts) >= 2:
        return parts[1]
    
    # Fallback: use filename without extension
    filename = parts[-1]
    return filename.split('.')[0]


def validate_csv(data: bytes, schema: Dict[str, Any]) -> Dict[str, Any]:
    """
    Validate CSV file against schema
    
    Args:
        data: CSV file content as bytes
        schema: Schema definition
        
    Returns:
        Validation result dict
    """
    try:
        text = data.decode('utf-8')
        reader = csv.DictReader(io.StringIO(text))
        
        rows = list(reader)
        if not rows:
            return {
                'valid': False,
                'reason': 'Empty file',
                'row_count': 0
            }
        
        # Check columns
        actual_columns = set(rows[0].keys())
        expected_columns = set(schema.get('columns', []))
        
        if not expected_columns.issubset(actual_columns):
            missing = expected_columns - actual_columns
            return {
                'valid': False,
                'reason': f'Missing columns: {missing}',
                'row_count': len(rows)
            }
        
        # Check required fields
        required_fields = schema.get('required', [])
        for idx, row in enumerate(rows):
            for field in required_fields:
                if not row.get(field) or row[field].strip() == '':
                    return {
                        'valid': False,
                        'reason': f'Missing required field "{field}" at row {idx + 2}',
                        'row_count': len(rows)
                    }
        
        # Basic type checking (simplified)
        type_map = schema.get('types', {})
        for idx, row in enumerate(rows):
            for field, expected_type in type_map.items():
                value = row.get(field, '').strip()
                if value:  # Only check non-empty values
                    try:
                        if expected_type == 'int':
                            int(value)
                        elif expected_type == 'float':
                            float(value)
                    except ValueError:
                        return {
                            'valid': False,
                            'reason': f'Invalid type for "{field}" at row {idx + 2}. Expected {expected_type}',
                            'row_count': len(rows)
                        }
        
        return {
            'valid': True,
            'reason': 'Validation passed',
            'row_count': len(rows)
        }
        
    except Exception as e:
        return {
            'valid': False,
            'reason': f'CSV parsing error: {str(e)}',
            'row_count': 0
        }


def validate_json(data: bytes, schema: Dict[str, Any]) -> Dict[str, Any]:
    """
    Validate JSON file against schema
    
    Args:
        data: JSON file content as bytes
        schema: Schema definition
        
    Returns:
        Validation result dict
    """
    try:
        text = data.decode('utf-8')
        records = json.loads(text)
        
        # Handle both single object and array
        if not isinstance(records, list):
            records = [records]
        
        if not records:
            return {
                'valid': False,
                'reason': 'Empty JSON',
                'row_count': 0
            }
        
        # Check columns (keys)
        expected_columns = set(schema.get('columns', []))
        for idx, record in enumerate(records):
            actual_columns = set(record.keys())
            if not expected_columns.issubset(actual_columns):
                missing = expected_columns - actual_columns
                return {
                    'valid': False,
                    'reason': f'Missing fields: {missing} at record {idx}',
                    'row_count': len(records)
                }
        
        # Check required fields
        required_fields = schema.get('required', [])
        for idx, record in enumerate(records):
            for field in required_fields:
                if field not in record or record[field] is None or record[field] == '':
                    return {
                        'valid': False,
                        'reason': f'Missing required field "{field}" at record {idx}',
                        'row_count': len(records)
                    }
        
        return {
            'valid': True,
            'reason': 'Validation passed',
            'row_count': len(records)
        }
        
    except json.JSONDecodeError as e:
        return {
            'valid': False,
            'reason': f'Invalid JSON: {str(e)}',
            'row_count': 0
        }
    except Exception as e:
        return {
            'valid': False,
            'reason': f'JSON validation error: {str(e)}',
            'row_count': 0
        }


def lambda_handler(event: Dict[str, Any], context: Any) -> Dict[str, Any]:
    """
    Main Lambda handler for file validation
    
    Args:
        event: Step Functions input with bucket and key
        context: Lambda context
        
    Returns:
        Validation result
    """
    try:
        # Extract S3 location from Step Functions input
        bucket = event['bucket']
        key = event['key']
        
        logger.info(f"Validating file: s3://{bucket}/{key}")
        
        # Determine file type and schema
        file_type = detect_file_type(key)
        schema_name = infer_schema_name(key)
        schema = load_schema(schema_name)
        
        if not schema:
            error_msg = f"No schema found for {schema_name}"
            logger.error(error_msg)
            publish_metric('ValidationFailed', 1)
            return format_error_response(error_msg, {'bucket': bucket, 'key': key})
        
        # Get file from S3
        data = get_s3_object(bucket, key)
        
        # Validate based on file type
        if file_type == 'csv':
            result = validate_csv(data, schema)
        elif file_type == 'json':
            result = validate_json(data, schema)
        else:
            result = {
                'valid': False,
                'reason': f'Unsupported file type: {file_type}'
            }
        
        # Handle validation result
        if result['valid']:
            logger.info(f"Validation passed for {key}. Row count: {result['row_count']}")
            publish_metric('ValidationSuccess', 1)
            publish_metric('RowsValidated', result['row_count'])
            
            return format_success_response(
                'File validated successfully',
                {
                    'bucket': bucket,
                    'key': key,
                    'schema_name': schema_name,
                    'file_type': file_type,
                    'row_count': result['row_count']
                }
            )
        else:
            logger.warning(f"Validation failed for {key}: {result['reason']}")
            publish_metric('ValidationFailed', 1)
            
            # Move to quarantine
            quarantine_bucket = os.environ.get('QUARANTINE_BUCKET', bucket)
            move_to_quarantine(bucket, key, quarantine_bucket, result['reason'])
            
            return format_error_response(
                result['reason'],
                {
                    'bucket': bucket,
                    'key': key,
                    'schema_name': schema_name,
                    'row_count': result.get('row_count', 0),
                    'quarantined': True
                }
            )
    
    except Exception as e:
        logger.error(f"Validation error: {str(e)}", exc_info=True)
        publish_metric('ValidationError', 1)
        return format_error_response(f"Validation error: {str(e)}")
