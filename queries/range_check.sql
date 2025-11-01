-- Data Range Check
-- Validates that numeric values are within expected min/max range
-- Parameters: {table_name}, {column_name}, {min_value}, {max_value}

SELECT 
    COUNT(*) as total_rows,
    MIN({column_name}) as min_value,
    MAX({column_name}) as max_value,
    AVG({column_name}) as avg_value,
    SUM(CASE WHEN {column_name} < {min_value} OR {column_name} > {max_value} THEN 1 ELSE 0 END) as out_of_range_count
FROM {table_name}
WHERE {column_name} IS NOT NULL;
