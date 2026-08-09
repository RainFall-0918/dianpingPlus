-- Repeatable MySQL 5.7 migration for voucher order timeout closing.
SET @version_column_exists = (
    SELECT COUNT(1)
    FROM information_schema.columns
    WHERE table_schema = DATABASE()
      AND table_name = 'tb_voucher_order'
      AND column_name = 'version'
);

SET @add_version_sql = IF(
    @version_column_exists = 0,
    'ALTER TABLE tb_voucher_order ADD COLUMN version INT(10) UNSIGNED NOT NULL DEFAULT 0 COMMENT ''乐观锁版本号'' AFTER status',
    'SELECT ''tb_voucher_order.version already exists'''
);

PREPARE add_version_statement FROM @add_version_sql;
EXECUTE add_version_statement;
DEALLOCATE PREPARE add_version_statement;

SET @timeout_index_exists = (
    SELECT COUNT(1)
    FROM information_schema.statistics
    WHERE table_schema = DATABASE()
      AND table_name = 'tb_voucher_order'
      AND index_name = 'idx_voucher_order_timeout'
);

SET @add_timeout_index_sql = IF(
    @timeout_index_exists = 0,
    'ALTER TABLE tb_voucher_order ADD INDEX idx_voucher_order_timeout (status, create_time, id)',
    'SELECT ''idx_voucher_order_timeout already exists'''
);

PREPARE add_timeout_index_statement FROM @add_timeout_index_sql;
EXECUTE add_timeout_index_statement;
DEALLOCATE PREPARE add_timeout_index_statement;
