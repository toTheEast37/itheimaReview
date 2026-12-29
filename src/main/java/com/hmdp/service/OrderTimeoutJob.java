package com.hmdp.service;

import com.hmdp.entity.VoucherOrder;
import com.hmdp.mapper.VoucherOrderMapper;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.util.Assert;

import java.time.LocalDateTime;
import java.util.List;

@Slf4j
@Component
public class OrderTimeoutJob {
    private final VoucherOrderMapper orders;
    private final IVoucherOrderService service;
    private final int batchSize;

    public OrderTimeoutJob(VoucherOrderMapper orders, IVoucherOrderService service,
                           @Value("${seckill.order.batch-size:100}") int batchSize) {
        Assert.isTrue(batchSize > 0, "关单批量大小必须为正数");
        this.orders = orders;
        this.service = service;
        this.batchSize = batchSize;
    }

    @Scheduled(fixedDelayString = "${seckill.order.scan-interval-ms:10000}")
    public void closeExpiredOrders() {
        // 固定本轮上界。下一轮从头扫描，失败的订单仍有重试机会。
        LocalDateTime cutoff = orders.currentTime();
        VoucherOrder cursor = null;
        while (true) {
            List<VoucherOrder> page = orders.findExpired(cutoff, cursor, batchSize);
            for (VoucherOrder order : page) {
                try {
                    // 逐单通过 Spring 代理开启事务，多个实例同时扫到同一笔也只有一次更新成功。
                    service.closeExpiredOrder(order.getId());
                } catch (RuntimeException ex) {
                    log.error("超时关单失败，下一轮重试。orderId={}", order.getId(), ex);
                }
            }
            if (page.size() < batchSize) {
                return;
            }
            cursor = page.get(page.size() - 1);
        }
    }
}
