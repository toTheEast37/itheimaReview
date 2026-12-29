package com.hmdp.dto;

import com.hmdp.entity.VoucherOrder;
import lombok.Data;

@Data
public class SeckillMessageDTO {
    private Long orderId;
    private Long userId;
    private Long goodsId;

    public boolean matches(VoucherOrder order) {
        return order != null && orderId != null && userId != null && goodsId != null
                && orderId.equals(order.getId()) && userId.equals(order.getUserId())
                && goodsId.equals(order.getVoucherId());
    }
}
