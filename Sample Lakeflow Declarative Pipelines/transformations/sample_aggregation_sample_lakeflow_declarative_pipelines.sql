-- This file defines a sample transformation.
-- Edit the sample below or add new transformations
-- using "+ Add" in the file browser.

CREATE MATERIALIZED VIEW sample_aggregation_sample_lakeflow_declarative_pipelines AS
SELECT
    user_type,
    COUNT(user_type) AS total_count
FROM sample_users_sample_lakeflow_declarative_pipelines
GROUP BY user_type;
