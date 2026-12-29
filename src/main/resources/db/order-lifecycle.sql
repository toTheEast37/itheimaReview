-- 已有库升级用，暂停旧版建单后执行一次。新库使用 hmdp.sql 即可。
-- 启用扫描前请核实旧订单状态：已过期的 status=1 订单会被关单并归还库存。
ALTER TABLE `tb_voucher_order`
  ADD COLUMN `expire_time` timestamp NULL DEFAULT NULL COMMENT '支付截止时间' AFTER `create_time`;

UPDATE `tb_voucher_order`
SET `expire_time` = DATE_ADD(`create_time`, INTERVAL 15 MINUTE), `update_time` = `update_time`
WHERE `expire_time` IS NULL;

ALTER TABLE `tb_voucher_order`
  MODIFY COLUMN `expire_time` timestamp NOT NULL COMMENT '支付截止时间',
  ADD KEY `idx_order_expire` (`status`, `expire_time`);

CREATE TABLE `tb_stock_outbox` (
  `order_id` bigint(20) NOT NULL COMMENT '一笔关单只产生一次库存归还',
  `user_id` bigint(20) UNSIGNED NOT NULL,
  `voucher_id` bigint(20) UNSIGNED NOT NULL,
  `end_time` timestamp NOT NULL COMMENT '关单时的活动截止时间',
  `status` tinyint UNSIGNED NOT NULL DEFAULT 0 COMMENT '0 待处理，1 已处理或已无需归还',
  `retry_count` int UNSIGNED NOT NULL DEFAULT 0 COMMENT '处理失败次数',
  `next_retry_time` timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP,
  `create_time` timestamp NOT NULL DEFAULT CURRENT_TIMESTAMP,
  PRIMARY KEY (`order_id`),
  KEY `idx_stock_due` (`status`, `next_retry_time`)
) ENGINE = InnoDB DEFAULT CHARSET = utf8mb4 COMMENT = '关单后归还 Redis 库存';
