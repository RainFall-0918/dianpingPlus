-- Apply this once to an existing db_hmdp database before enabling the reliable consumer.
-- The ALTER intentionally fails if historical duplicate orders exist; inspect and resolve
-- those rows explicitly instead of deleting order data automatically.
SET @index_exists = (
    SELECT COUNT(1)
    FROM information_schema.statistics
    WHERE table_schema = DATABASE()
      AND table_name = 'tb_voucher_order'
      AND index_name = 'uk_voucher_order_user_voucher'
);

SET @add_index_sql = IF(
    @index_exists = 0,
    'ALTER TABLE tb_voucher_order ADD UNIQUE INDEX uk_voucher_order_user_voucher (user_id, voucher_id)',
    'SELECT ''uk_voucher_order_user_voucher already exists'''
);

PREPARE add_index_statement FROM @add_index_sql;
EXECUTE add_index_statement;
DEALLOCATE PREPARE add_index_statement;
