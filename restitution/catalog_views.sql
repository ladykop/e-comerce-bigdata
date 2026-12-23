CREATE OR REPLACE VIEW v_catalog_summary AS
SELECT layer, COUNT(*) AS tables, SUM(row_count) AS total_rows,
       SUM(documented_columns) AS documented_columns, SUM(total_columns) AS total_columns,
       ROUND(100.0 * SUM(documented_columns) / NULLIF(SUM(total_columns), 0), 1) AS documented_pct
FROM catalog_tables GROUP BY layer;

CREATE OR REPLACE VIEW v_catalog_pii AS
SELECT pii_class, COUNT(*) AS columns
FROM catalog_columns GROUP BY pii_class ORDER BY columns DESC;