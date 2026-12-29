package com.hmdp.mapper;

import com.hmdp.entity.StockReturn;
import com.hmdp.entity.VoucherOrder;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.util.List;

public interface StockOutboxMapper {
    // 库存行已在同一事务内更新。活动结束后无需再释放 Redis 抢购资格。
    @Insert("INSERT INTO tb_stock_outbox(order_id, user_id, voucher_id, end_time) " +
            "SELECT #{id}, #{userId}, voucher_id, end_time FROM tb_seckill_voucher " +
            "WHERE voucher_id = #{voucherId} AND end_time > NOW()")
    int enqueueIfActive(VoucherOrder order);

    @Select("SELECT order_id, user_id, voucher_id, UNIX_TIMESTAMP(end_time) AS end_epoch " +
            "FROM tb_stock_outbox WHERE status = 0 AND next_retry_time <= NOW() " +
            "ORDER BY next_retry_time, order_id LIMIT #{limit}")
    List<StockReturn> findDue(@Param("limit") int limit);

    // 先推迟下次处理时间。进程中途退出也不会永久占住任务。
    @Update("UPDATE tb_stock_outbox SET next_retry_time = DATE_ADD(NOW(), INTERVAL #{seconds} SECOND) " +
            "WHERE order_id = #{id} AND status = 0 AND next_retry_time <= NOW()")
    int claim(@Param("id") Long id, @Param("seconds") int seconds);

    @Update("UPDATE tb_stock_outbox SET status = 1 WHERE order_id = #{id} AND status = 0")
    int complete(@Param("id") Long id);

    @Update("UPDATE tb_stock_outbox SET retry_count = retry_count + 1 WHERE order_id = #{id} AND status = 0")
    int recordFailure(@Param("id") Long id);
}
