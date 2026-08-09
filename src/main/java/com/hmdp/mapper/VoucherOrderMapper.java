package com.hmdp.mapper;

import com.hmdp.entity.VoucherOrder;
import com.baomidou.mybatisplus.core.mapper.BaseMapper;
import org.apache.ibatis.annotations.Param;
import org.apache.ibatis.annotations.Select;
import org.apache.ibatis.annotations.Update;

import java.time.LocalDateTime;
import java.util.List;


public interface VoucherOrderMapper extends BaseMapper<VoucherOrder> {

    @Update("UPDATE tb_voucher_order " +
            "SET status = 2, pay_time = #{payTime}, version = version + 1 " +
            "WHERE id = #{orderId} AND user_id = #{userId} " +
            "AND status = 1 AND version = #{version}")
    int markPaid(@Param("orderId") Long orderId,
                 @Param("userId") Long userId,
                 @Param("version") Integer version,
                 @Param("payTime") LocalDateTime payTime);

    @Update("UPDATE tb_voucher_order " +
            "SET status = 4, version = version + 1 " +
            "WHERE id = #{orderId} AND status = 1 AND version = #{version}")
    int markCanceled(@Param("orderId") Long orderId,
                     @Param("version") Integer version);

    @Select({
            "<script>",
            "SELECT id, user_id, voucher_id, status, create_time, version",
            "FROM tb_voucher_order",
            "WHERE status = 1 AND create_time &lt;= #{cutoff}",
            "<if test='cursorCreateTime != null'>",
            "  AND (create_time &gt; #{cursorCreateTime}",
            "       OR (create_time = #{cursorCreateTime} AND id &gt; #{cursorId}))",
            "</if>",
            "ORDER BY create_time, id",
            "LIMIT #{limit}",
            "</script>"
    })
    List<VoucherOrder> findExpiredUnpaidOrders(
            @Param("cutoff") LocalDateTime cutoff,
            @Param("cursorCreateTime") LocalDateTime cursorCreateTime,
            @Param("cursorId") Long cursorId,
            @Param("limit") int limit
    );
}
