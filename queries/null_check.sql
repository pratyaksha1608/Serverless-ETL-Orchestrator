-- NULL Check
-- Validates that NULL percentage in a column is below threshold
-- Parameters: {table_name}, {column_name}

SELECT 
    COUNT(*) as total_rows,
    SUM(CASE WHEN {column_name} IS NULL THEN 1 ELSE 0 END) as null_count,
    (SUM(CASE WHEN {column_name} IS NULL THEN 1 ELSE 0 END) * 100.0 / COUNT(*)) as null_percentage
FROM {table_name};
