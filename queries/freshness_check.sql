-- Freshness Check
-- Validates that the most recent data is within acceptable time window
-- Parameters: {table_name}, {date_column}

SELECT 
    MAX({date_column}) as latest_date,
    CURRENT_TIMESTAMP as current_time,
    DATE_DIFF('hour', MAX({date_column}), CURRENT_TIMESTAMP) as hours_old
FROM {table_name};
