"""
Notifier Lambda: Sends notifications via SNS and Slack
Handles both success and failure scenarios
"""
import json
import os
from typing import Dict, Any
import boto3
import requests
from utils import logger, format_success_response, format_error_response

# AWS clients
sns_client = boto3.client('sns')


def format_success_message(data: Dict[str, Any]) -> str:
    """
    Format success notification message
    
    Args:
        data: Pipeline execution data
        
    Returns:
        Formatted message string
    """
    schema_name = data.get('schema_name', 'Unknown')
    record_count = data.get('record_count', 0)
    curated_key = data.get('curated_key', 'N/A')
    
    message = f"""
✅ Data Pipeline Success

Schema: {schema_name}
Records Processed: {record_count}
Output Location: {curated_key}
Status: All quality checks passed

Pipeline completed successfully at {data.get('timestamp', 'N/A')}
"""
    return message.strip()


def format_failure_message(event: Dict[str, Any]) -> str:
    """
    Format failure notification message
    
    Args:
        event: Pipeline event with error details
        
    Returns:
        Formatted message string
    """
    error = event.get('error', 'Unknown error')
    details = event.get('details', {})
    
    message = f"""
❌ Data Pipeline Failure

Error: {error}

Details:
"""
    
    # Add relevant details
    if 'bucket' in details:
        message += f"- Bucket: {details['bucket']}\n"
    if 'key' in details:
        message += f"- File: {details['key']}\n"
    if 'schema_name' in details:
        message += f"- Schema: {details['schema_name']}\n"
    if 'quarantined' in details:
        message += f"- Quarantined: Yes\n"
    if 'failed_checks' in details:
        message += f"- Failed Checks: {len(details['failed_checks'])}\n"
        for check in details['failed_checks']:
            message += f"  • {check['check']}: {check['reason']}\n"
    
    message += f"\nTimestamp: {event.get('timestamp', 'N/A')}"
    
    return message.strip()


def send_sns_notification(topic_arn: str, subject: str, message: str) -> bool:
    """
    Send notification via SNS
    
    Args:
        topic_arn: SNS topic ARN
        subject: Message subject
        message: Message body
        
    Returns:
        True if sent successfully
    """
    try:
        response = sns_client.publish(
            TopicArn=topic_arn,
            Subject=subject,
            Message=message
        )
        
        logger.info(f"SNS notification sent: {response['MessageId']}")
        return True
        
    except Exception as e:
        logger.error(f"Error sending SNS notification: {str(e)}")
        return False


def send_slack_notification(webhook_url: str, message: str, is_success: bool = True) -> bool:
    """
    Send notification to Slack
    
    Args:
        webhook_url: Slack webhook URL
        message: Message text
        is_success: Whether this is a success notification
        
    Returns:
        True if sent successfully
    """
    try:
        # Format for Slack
        color = 'good' if is_success else 'danger'
        icon = '✅' if is_success else '❌'
        title = 'Pipeline Success' if is_success else 'Pipeline Failure'
        
        payload = {
            'attachments': [
                {
                    'color': color,
                    'title': f'{icon} {title}',
                    'text': message,
                    'footer': 'Data Pipeline',
                    'ts': int(os.environ.get('CURRENT_TIMESTAMP', '0'))
                }
            ]
        }
        
        response = requests.post(webhook_url, json=payload, timeout=10)
        response.raise_for_status()
        
        logger.info("Slack notification sent successfully")
        return True
        
    except Exception as e:
        logger.error(f"Error sending Slack notification: {str(e)}")
        return False


def lambda_handler(event: Dict[str, Any], context: Any) -> Dict[str, Any]:
    """
    Main Lambda handler for notifications
    
    Args:
        event: Step Functions input (success or failure branch)
        context: Lambda context
        
    Returns:
        Notification result
    """
    try:
        # Get configuration from environment
        sns_topic_arn = os.environ.get('SNS_TOPIC_ARN')
        slack_webhook_url = os.environ.get('SLACK_WEBHOOK_URL')
        
        # Determine if this is success or failure notification
        status = event.get('status', 'unknown')
        is_success = status == 'success'
        
        # Format message based on status
        if is_success:
            message = format_success_message(event.get('data', {}))
            subject = '✅ Data Pipeline Success'
        else:
            message = format_failure_message(event)
            subject = '❌ Data Pipeline Failure'
        
        logger.info(f"Sending {status} notification")
        
        # Send notifications
        notifications_sent = []
        
        # Send SNS
        if sns_topic_arn:
            sns_sent = send_sns_notification(sns_topic_arn, subject, message)
            notifications_sent.append({
                'channel': 'SNS',
                'sent': sns_sent
            })
        else:
            logger.warning("SNS_TOPIC_ARN not configured")
        
        # Send Slack
        if slack_webhook_url:
            slack_sent = send_slack_notification(slack_webhook_url, message, is_success)
            notifications_sent.append({
                'channel': 'Slack',
                'sent': slack_sent
            })
        else:
            logger.info("SLACK_WEBHOOK_URL not configured, skipping Slack notification")
        
        # Check if any notification was sent
        any_sent = any(n['sent'] for n in notifications_sent)
        
        if any_sent:
            return format_success_response(
                'Notifications sent',
                {
                    'status': status,
                    'notifications': notifications_sent,
                    'message_preview': message[:100] + '...'
                }
            )
        else:
            return format_error_response(
                'Failed to send notifications',
                {
                    'status': status,
                    'notifications': notifications_sent
                }
            )
    
    except Exception as e:
        logger.error(f"Notification error: {str(e)}", exc_info=True)
        return format_error_response(f"Notification error: {str(e)}")
