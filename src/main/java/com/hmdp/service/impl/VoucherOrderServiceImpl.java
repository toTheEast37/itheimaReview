package com.hmdp.service.impl;

import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.dto.Result;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.mapper.StockOutboxMapper;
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
    private final StockOutboxMapper stockOutbox;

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
        if (baseMapper.insertPending(orderId, userId, voucherId) != 1) {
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

    @Override
    public Result queryOrder(Long orderId) {
        VoucherOrder order = findOwnOrder(orderId);
        // Kafka 可能仍在建单。用户不能通过响应区分别人的订单和不存在的订单。
        return order == null ? Result.fail("订单不存在或尚未生成") : Result.ok(order);
    }

    @Override
    public Result payOrder(Long orderId) {
        if (baseMapper.pay(orderId, UserHolder.getUser().getId()) == 1) {
            return Result.ok();
        }
        VoucherOrder order = findOwnOrder(orderId);
        // 重复确认不改写首次支付时间。
        return order != null && order.getStatus() == 2 ? Result.ok() : Result.fail("订单不存在、已过期或不可支付");
    }

    @Override
    @Transactional
    public Result cancelOrder(Long orderId) {
        if (baseMapper.cancel(orderId, UserHolder.getUser().getId()) == 1) {
            restoreStock(orderId);
            return Result.ok();
        }
        VoucherOrder order = findOwnOrder(orderId);
        return order != null && order.getStatus() == 4 ? Result.ok() : Result.fail("订单不存在或不可取消");
    }

    @Override
    @Transactional
    public boolean closeExpiredOrder(Long orderId) {
        if (baseMapper.closeExpired(orderId) == 0) {
            return false;
        }
        restoreStock(orderId);
        return true;
    }

    private VoucherOrder findOwnOrder(Long orderId) {
        return lambdaQuery().eq(VoucherOrder::getId, orderId)
                .eq(VoucherOrder::getUserId, UserHolder.getUser().getId()).one();
    }

    // 仅状态更新成功的事务能走到这里。事务内不访问 Redis。
    private void restoreStock(Long orderId) {
        VoucherOrder order = baseMapper.selectById(orderId);
        if (!iSeckillVoucherService.update().setSql("stock = stock + 1")
                .eq("voucher_id", order.getVoucherId()).update()) {
            throw new IllegalStateException("订单关联的秒杀库存不存在，回滚关单。orderId=" + orderId);
        }
        stockOutbox.enqueueIfActive(order);
    }
}
