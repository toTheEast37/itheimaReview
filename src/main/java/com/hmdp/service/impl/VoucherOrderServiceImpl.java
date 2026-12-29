package com.hmdp.service.impl;

import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.dto.Result;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.mapper.VoucherOrderMapper;
import com.hmdp.service.ISeckillVoucherService;
import com.hmdp.service.IVoucherOrderService;
import com.hmdp.service.SeckillOutbox;
import com.hmdp.utils.RedisIdWorker;
import com.hmdp.utils.UserHolder;
import lombok.RequiredArgsConstructor;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

@Service
@RequiredArgsConstructor
public class VoucherOrderServiceImpl extends ServiceImpl<VoucherOrderMapper, VoucherOrder> implements IVoucherOrderService {

    private final ISeckillVoucherService iSeckillVoucherService;
    private final RedisIdWorker redisIdWorker;
    private final SeckillOutbox outbox;

    @Value("${seckill.rate-limit.window-seconds:10}")
    private long rateLimitWindowSeconds;

    @Value("${seckill.rate-limit.max-requests:100}")
    private long rateLimitMaxRequests;

    @Override
    public Result seckillVoucher(Long voucherId) {
        Long userId = UserHolder.getUser().getId();
        // 先分配 ID，用于滑动窗口、待发记录和最终订单。补发时始终复用该 ID。
        Long orderId = redisIdWorker.nextId("order");
        int code = outbox.reserveAndSend(orderId, userId, voucherId, rateLimitWindowSeconds, rateLimitMaxRequests);
        switch (code) {
            case -1:
                return Result.fail("秒杀券数据或限流配置异常");
            case 0:
                // 已受理。实际建单由 Kafka 消费者异步完成。
                return Result.ok(orderId);
            case 1:
                return Result.fail("秒杀尚未开始！");
            case 2:
                return Result.fail("秒杀已经结束！");
            case 3:
                return Result.fail("库存不足");
            case 4:
                return Result.fail("一人一单啦♪(^∇^*)");
            case 5:
                return Result.fail("当前抢购人数过多，请稍后再试");
            default:
                return Result.fail("秒杀失败，请重试");
        }
    }


    @Override
    @Transactional
    public void createVoucherOrder(Long orderId, Long userId, Long voucherId) {
        VoucherOrder voucherOrder = new VoucherOrder();
        voucherOrder.setId(orderId);
        voucherOrder.setUserId(userId);
        voucherOrder.setVoucherId(voucherId);
        if (!save(voucherOrder)) {
            throw new IllegalStateException("订单保存失败");
        }

        boolean success = iSeckillVoucherService.update()
                .setSql("stock = stock - 1")
                .eq("voucher_id", voucherId)
                .gt("stock", 0)
                .update();

        if (!success) {
            throw new IllegalStateException("库存不足");
        }
    }
}
