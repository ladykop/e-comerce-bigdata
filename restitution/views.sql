CREATE OR REPLACE VIEW v_kpi AS
SELECT units, orders, revenue, ROUND((revenue / NULLIF(orders, 0))::numeric, 2) AS avg_basket
FROM gold_sales_cube WHERE g_month = 1 AND g_category = 1 AND g_state = 1;

CREATE OR REPLACE VIEW v_revenue_by_month AS
SELECT month, units, orders, revenue
FROM gold_sales_cube WHERE g_month = 0 AND g_category = 1 AND g_state = 1;

CREATE OR REPLACE VIEW v_revenue_by_category AS
SELECT category, units, revenue
FROM gold_sales_cube WHERE g_month = 1 AND g_category = 0 AND g_state = 1;

CREATE OR REPLACE VIEW v_revenue_by_state AS
SELECT customer_state, units, revenue
FROM gold_sales_cube WHERE g_month = 1 AND g_category = 1 AND g_state = 0;

CREATE OR REPLACE VIEW v_forecast_vs_actual AS
SELECT week, SUM(units) AS actual, ROUND(SUM(prediction)::numeric, 1) AS forecast_gbt,
       ROUND(SUM(pred_mean4)::numeric, 1) AS forecast_moving_avg
FROM gold_demand_forecast GROUP BY week ORDER BY week;

CREATE OR REPLACE VIEW v_forecast_by_category AS
SELECT category, SUM(units) AS actual, ROUND(SUM(prediction)::numeric, 1) AS forecast_gbt,
       ROUND(SUM(pred_mean4)::numeric, 1) AS forecast_moving_avg
FROM gold_demand_forecast GROUP BY category ORDER BY actual DESC;