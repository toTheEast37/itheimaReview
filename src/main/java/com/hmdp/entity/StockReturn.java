package com.hmdp.entity;

import lombok.Data;

/** 归还 Redis 库存所需的订单信息和活动结束时间（秒）。 */
@Data
public class StockReturn {
    private Long orderId;
    private Long userId;
    private Long voucherId;
    private Long endEpoch;
}
