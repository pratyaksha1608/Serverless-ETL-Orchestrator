-- Duplicate Check
-- Validates that there are no duplicate records based on key columns
-- Parameters: {table_name}, {key_columns} (comma-separated)

SELECT 
    COUNT(*) as total_rows,
    COUNT(DISTINCT {key_columns}) as unique_rows,
    COUNT(*) - COUNT(DISTINCT {key_columns}) as duplicate_count
FROM {table_name};
