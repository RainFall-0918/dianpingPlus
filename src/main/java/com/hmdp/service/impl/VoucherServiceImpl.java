package com.hmdp.service.impl;

import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.dto.Result;
import com.hmdp.entity.SeckillVoucher;
import com.hmdp.entity.Voucher;
import com.hmdp.mapper.VoucherMapper;
import com.hmdp.service.ISeckillVoucherService;
import com.hmdp.service.IVoucherService;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;
import org.springframework.transaction.annotation.Transactional;

import javax.annotation.Resource;
import java.time.ZoneId;
import java.util.Date;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static com.hmdp.utils.constants.RedisConstants.SECKILL_STOCK_KEY;

/**
 * <p>
 *  服务实现类
 * </p>
 *
 * @author 虎哥
 * @since 2021-12-22
 */
@Slf4j
@Service
public class VoucherServiceImpl extends ServiceImpl<VoucherMapper, Voucher> implements IVoucherService {

    private static final ZoneId SECKILL_ZONE = ZoneId.of("Asia/Shanghai");

    @Resource
    private ISeckillVoucherService seckillVoucherService;
    @Resource
    private StringRedisTemplate stringRedisTemplate;

    @Override
    public Result queryVoucherOfShop(Long shopId) {
        // 查询优惠券信息
        List<Voucher> vouchers = getBaseMapper().queryVoucherOfShop(shopId);
        // 返回结果
        return Result.ok(vouchers);
    }

    @Override
    @Transactional
    public void addSeckillVoucher(Voucher voucher) {
        // 保存优惠券
        save(voucher);
        // 保存秒杀信息
        SeckillVoucher seckillVoucher = new SeckillVoucher();
        seckillVoucher.setVoucherId(voucher.getId());
        seckillVoucher.setStock(voucher.getStock());
        seckillVoucher.setBeginTime(voucher.getBeginTime());
        seckillVoucher.setEndTime(voucher.getEndTime());
        seckillVoucherService.save(seckillVoucher);
        writeSeckillStock(voucher);
    }

    private void writeSeckillStock(Voucher voucher) {
        String stockKey = SECKILL_STOCK_KEY + voucher.getId();
        long beginTime = voucher.getBeginTime().atZone(SECKILL_ZONE).toEpochSecond();
        long endTime = voucher.getEndTime().atZone(SECKILL_ZONE).toEpochSecond();

        Map<String, String> stockInfo = new HashMap<>();
        stockInfo.put("stock", String.valueOf(voucher.getStock()));
        stockInfo.put("beginTime", String.valueOf(beginTime));
        stockInfo.put("endTime", String.valueOf(endTime));

        // Delete the legacy JSON value before changing this key to a Redis hash.
        stringRedisTemplate.delete(stockKey);
        stringRedisTemplate.opsForHash().putAll(stockKey, stockInfo);
        stringRedisTemplate.expireAt(
                stockKey,
                Date.from(voucher.getEndTime().plusDays(1).atZone(SECKILL_ZONE).toInstant())
        );
    }
}
