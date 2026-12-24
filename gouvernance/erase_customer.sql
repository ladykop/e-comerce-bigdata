BEGIN;
CREATE TEMP TABLE erase_ids AS
  SELECT customer_id FROM customers WHERE customer_unique_id = :'uid';
DELETE FROM order_payments WHERE order_id IN
  (SELECT order_id FROM orders WHERE customer_id IN (SELECT customer_id FROM erase_ids));
DELETE FROM order_items WHERE order_id IN
  (SELECT order_id FROM orders WHERE customer_id IN (SELECT customer_id FROM erase_ids));
DELETE FROM orders WHERE customer_id IN (SELECT customer_id FROM erase_ids);
DELETE FROM customers WHERE customer_id IN (SELECT customer_id FROM erase_ids);
COMMIT;