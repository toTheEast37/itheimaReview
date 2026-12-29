package com.hmdp.mapper;

import com.hmdp.entity.VoucherOrder;
import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import org.apache.ibatis.annotations.Insert;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.time.LocalDateTime;
import java.util.List;

/**
 * <p>
 *  Mapper 接口
 * </p>
 *
 * @author 虎哥
 * @since 2021-12-22
 */
public interface VoucherOrderMapper extends BaseMapper<VoucherOrder> {

    // create_time 默认 CURRENT_TIMESTAMP。两者取同一条语句的数据库时间。
    @Insert("INSERT INTO tb_voucher_order(id, user_id, voucher_id, expire_time) " +
            "VALUES (#{id}, #{userId}, #{voucherId}, DATE_ADD(NOW(), INTERVAL 15 MINUTE))")
    int insertPending(@Param("id") Long id, @Param("userId") Long userId, @Param("voucherId") Long voucherId);

    @Update("UPDATE tb_voucher_order SET status = 2, pay_time = NOW() " +
            "WHERE id = #{id} AND user_id = #{userId} AND status = 1 AND expire_time > NOW()")
    int pay(@Param("id") Long id, @Param("userId") Long userId);

    @Update("UPDATE tb_voucher_order SET status = 4 " +
            "WHERE id = #{id} AND user_id = #{userId} AND status = 1")
    int cancel(@Param("id") Long id, @Param("userId") Long userId);

    @Update("UPDATE tb_voucher_order SET status = 4 " +
            "WHERE id = #{id} AND status = 1 AND expire_time <= NOW()")
    int closeExpired(@Param("id") Long id);

    @Select("SELECT NOW()")
    LocalDateTime currentTime();

    @Select("<script>" +
            "SELECT id, expire_time FROM tb_voucher_order " +
            "WHERE status = 1 AND expire_time &lt;= #{cutoff} " +
            "<if test='cursor != null'>" +
            "AND (expire_time > #{cursor.expireTime} OR (expire_time = #{cursor.expireTime} AND id > #{cursor.id})) " +
            "</if>" +
            "ORDER BY expire_time, id LIMIT #{limit}" +
            "</script>")
    List<VoucherOrder> findExpired(@Param("cutoff") LocalDateTime cutoff, @Param("cursor") VoucherOrder cursor,
                                   @Param("limit") int limit);
}
