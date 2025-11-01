"""
Data Quality Checker Lambda: Runs Athena queries to validate data quality
Checks: row counts, NULL thresholds, data freshness
"""
import os
import time
from datetime import datetime, timedelta
from typing import Dict, Any, List, Optional
import boto3
from utils import (
    logger, publish_metric, 
    format_error_response, format_success_response
)

# AWS clients
athena_client = boto3.client('athena')
s3_client = boto3.client('s3')


def execute_athena_query(query: str, database: str, output_location: str) -> str:
    """
    Execute an Athena query and return the execution ID
    
    Args:
        query: SQL query to execute
        database: Athena database name
        output_location: S3 location for query results
        
    Returns:
        Query execution ID
    """
    try:
        response = athena_client.start_query_execution(
            QueryString=query,
            QueryExecutionContext={'Database': database},
            ResultConfiguration={'OutputLocation': output_location}
        )
        
        execution_id = response['QueryExecutionId']
        logger.info(f"Started Athena query: {execution_id}")
        return execution_id
        
    except Exception as e:
        logger.error(f"Error starting Athena query: {str(e)}")
        raise


def wait_for_query(execution_id: str, max_wait_seconds: int = 60) -> str:
    """
    Wait for Athena query to complete
    
    Args:
        execution_id: Query execution ID
        max_wait_seconds: Maximum time to wait
        
    Returns:
        Query state (SUCCEEDED, FAILED, CANCELLED)
    """
    start_time = time.time()
    
    while time.time() - start_time < max_wait_seconds:
        response = athena_client.get_query_execution(QueryExecutionId=execution_id)
        state = response['QueryExecution']['Status']['State']
        
        if state in ['SUCCEEDED', 'FAILED', 'CANCELLED']:
            return state
        
        time.sleep(2)
    
    return 'TIMEOUT'


def get_query_result(execution_id: str) -> Optional[Any]:
    """
    Get the result of an Athena query
    
    Args:
        execution_id: Query execution ID
        
    Returns:
        First result value or None
    """
    try:
        response = athena_client.get_query_results(QueryExecutionId=execution_id)
        
        # Extract first result value
        rows = response['ResultSet']['Rows']
        if len(rows) > 1:  # Skip header row
            data_row = rows[1]['Data']
            if data_row:
                return data_row[0].get('VarCharValue')
        
        return None
        
    except Exception as e:
        logger.error(f"Error getting query results: {str(e)}")
        raise


def check_row_count(table_name: str, database: str, output_location: str, 
                    min_rows: int = 1) -> Dict[str, Any]:
    """
    Check if table has minimum number of rows
    
    Args:
        table_name: Athena table name
        database: Database name
        output_location: S3 output location
        min_rows: Minimum required rows
        
    Returns:
        Check result dict
    """
    query = f"SELECT COUNT(*) as row_count FROM {table_name}"
    
    try:
        execution_id = execute_athena_query(query, database, output_location)
        state = wait_for_query(execution_id)
        
        if state != 'SUCCEEDED':
            return {
                'check': 'row_count',
                'passed': False,
                'reason': f'Query failed with state: {state}',
                'value': None
            }
        
        row_count = int(get_query_result(execution_id) or 0)
        passed = row_count >= min_rows
        
        return {
            'check': 'row_count',
            'passed': passed,
            'reason': f'Row count: {row_count}, minimum: {min_rows}',
            'value': row_count
        }
        
    except Exception as e:
        return {
            'check': 'row_count',
            'passed': False,
            'reason': f'Error: {str(e)}',
            'value': None
        }


def check_null_percentage(table_name: str, column: str, database: str, 
                         output_location: str, max_null_pct: float = 10.0) -> Dict[str, Any]:
    """
    Check NULL percentage for a column
    
    Args:
        table_name: Athena table name
        column: Column name to check
        database: Database name
        output_location: S3 output location
        max_null_pct: Maximum allowed NULL percentage
        
    Returns:
        Check result dict
    """
    query = f"""
    SELECT 
        (SUM(CASE WHEN {column} IS NULL THEN 1 ELSE 0 END) * 100.0 / COUNT(*)) as null_pct
    FROM {table_name}
    """
    
    try:
        execution_id = execute_athena_query(query, database, output_location)
        state = wait_for_query(execution_id)
        
        if state != 'SUCCEEDED':
            return {
                'check': f'null_check_{column}',
                'passed': False,
                'reason': f'Query failed with state: {state}',
                'value': None
            }
        
        null_pct = float(get_query_result(execution_id) or 0)
        passed = null_pct <= max_null_pct
        
        return {
            'check': f'null_check_{column}',
            'passed': passed,
            'reason': f'NULL %: {null_pct:.2f}%, max allowed: {max_null_pct}%',
            'value': null_pct
        }
        
    except Exception as e:
        return {
            'check': f'null_check_{column}',
            'passed': False,
            'reason': f'Error: {str(e)}',
            'value': None
        }


def check_freshness(table_name: str, date_column: str, database: str,
                   output_location: str, max_age_hours: int = 24) -> Dict[str, Any]:
    """
    Check data freshness - if latest data is within acceptable timeframe
    
    Args:
        table_name: Athena table name
        date_column: Date/timestamp column to check
        database: Database name
        output_location: S3 output location
        max_age_hours: Maximum data age in hours
        
    Returns:
        Check result dict
    """
    query = f"""
    SELECT MAX({date_column}) as latest_date
    FROM {table_name}
    """
    
    try:
        execution_id = execute_athena_query(query, database, output_location)
        state = wait_for_query(execution_id)
        
        if state != 'SUCCEEDED':
            return {
                'check': 'freshness',
                'passed': False,
                'reason': f'Query failed with state: {state}',
                'value': None
            }
        
        latest_date_str = get_query_result(execution_id)
        if not latest_date_str:
            return {
                'check': 'freshness',
                'passed': False,
                'reason': 'No date found',
                'value': None
            }
        
        # Parse date (simplified - adjust format as needed)
        latest_date = datetime.fromisoformat(latest_date_str.replace('Z', '+00:00'))
        age_hours = (datetime.utcnow() - latest_date.replace(tzinfo=None)).total_seconds() / 3600
        passed = age_hours <= max_age_hours
        
        return {
            'check': 'freshness',
            'passed': passed,
            'reason': f'Data age: {age_hours:.1f} hours, max: {max_age_hours} hours',
            'value': age_hours
        }
        
    except Exception as e:
        return {
            'check': 'freshness',
            'passed': False,
            'reason': f'Error: {str(e)}',
            'value': None
        }


def lambda_handler(event: Dict[str, Any], context: Any) -> Dict[str, Any]:
    """
    Main Lambda handler for data quality checks
    
    Args:
        event: Step Functions input from transformer
        context: Lambda context
        
    Returns:
        DQ check results
    """
    try:
        # Extract data from previous step
        data = event.get('data', {})
        schema_name = data['schema_name']
        
        # Get configuration from environment
        database = os.environ.get('ATHENA_DATABASE', 'default')
        output_bucket = os.environ.get('ATHENA_OUTPUT_BUCKET')
        output_location = f"s3://{output_bucket}/athena-results/"
        
        # DQ thresholds (in production, load from config file)
        min_rows = int(os.environ.get('MIN_ROWS', '1'))
        max_null_pct = float(os.environ.get('MAX_NULL_PCT', '10.0'))
        max_age_hours = int(os.environ.get('MAX_AGE_HOURS', '24'))
        
        logger.info(f"Running DQ checks for table: {schema_name}")
        
        # Run checks
        checks = []
        
        # 1. Row count check
        row_count_result = check_row_count(schema_name, database, output_location, min_rows)
        checks.append(row_count_result)
        
        # 2. NULL checks (example for common columns - customize per schema)
        if schema_name == 'customers':
            null_check = check_null_percentage(schema_name, 'email', database, output_location, max_null_pct)
            checks.append(null_check)
        elif schema_name == 'orders':
            null_check = check_null_percentage(schema_name, 'amount', database, output_location, max_null_pct)
            checks.append(null_check)
        
        # 3. Freshness check (if date column exists)
        date_columns = {
            'customers': 'created_at',
            'orders': 'order_date'
        }
        
        if schema_name in date_columns:
            freshness_result = check_freshness(
                schema_name, date_columns[schema_name], 
                database, output_location, max_age_hours
            )
            checks.append(freshness_result)
        
        # Evaluate overall result
        all_passed = all(check['passed'] for check in checks)
        failed_checks = [check for check in checks if not check['passed']]
        
        # Publish metrics
        for check in checks:
            metric_name = f"DQ_{check['check']}_{'passed' if check['passed'] else 'failed'}"
            publish_metric(metric_name, 1)
        
        if all_passed:
            logger.info(f"All DQ checks passed for {schema_name}")
            return format_success_response(
                'All data quality checks passed',
                {
                    'schema_name': schema_name,
                    'checks': checks,
                    'all_passed': True
                }
            )
        else:
            logger.warning(f"DQ checks failed for {schema_name}: {len(failed_checks)} failures")
            return format_error_response(
                f'{len(failed_checks)} data quality check(s) failed',
                {
                    'schema_name': schema_name,
                    'checks': checks,
                    'all_passed': False,
                    'failed_checks': failed_checks
                }
            )
    
    except Exception as e:
        logger.error(f"DQ check error: {str(e)}", exc_info=True)
        publish_metric('DQCheckError', 1)
        return format_error_response(f"DQ check error: {str(e)}")
