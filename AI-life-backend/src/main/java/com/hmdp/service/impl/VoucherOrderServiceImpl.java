package com.hmdp.service.impl;

import com.baomidou.mybatisplus.extension.service.impl.ServiceImpl;
import com.hmdp.dto.Result;
import com.hmdp.entity.VoucherOrder;
import com.hmdp.mapper.VoucherOrderMapper;
import com.hmdp.mq.KafkaOrderProducer;
import com.hmdp.mq.SeckillOrderMessage;
import com.hmdp.service.ISeckillVoucherService;
import com.hmdp.service.IVoucherOrderService;
import com.hmdp.utils.RedisConstants;
import com.hmdp.utils.RedisIdWorker;
import com.hmdp.utils.UserHolder;
import jakarta.annotation.PostConstruct;
import jakarta.annotation.Resource;
import lombok.extern.slf4j.Slf4j;
import org.redisson.api.RLock;
import org.redisson.api.RedissonClient;
import org.springframework.core.io.ClassPathResource;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;
import org.springframework.transaction.support.TransactionTemplate;

import java.util.Collections;

@Slf4j
@Service
public class VoucherOrderServiceImpl extends ServiceImpl<VoucherOrderMapper, VoucherOrder> implements IVoucherOrderService {

    @Resource
    private ISeckillVoucherService seckillVoucherService;
    @Resource
    private RedisIdWorker redisIdWorker;
    @Resource
    private RedissonClient redissonClient;
    @Resource
    private StringRedisTemplate stringRedisTemplate;
    @Resource
    private TransactionTemplate transactionTemplate;
    @Resource
    private KafkaOrderProducer kafkaOrderProducer;

    private static final DefaultRedisScript<Long> SECKILL_SCRIPT;

    static {
        SECKILL_SCRIPT = new DefaultRedisScript<>();
        SECKILL_SCRIPT.setLocation(new ClassPathResource("seckill.lua"));
        SECKILL_SCRIPT.setResultType(Long.class);
    }

    @PostConstruct
    private void init() {
        preloadSeckillStock();
    }

    /** 启动时把数据库库存同步到 Redis。 */
    private void preloadSeckillStock() {
        try {
            seckillVoucherService.list().forEach(voucher -> {
                if (voucher.getVoucherId() != null && voucher.getStock() != null) {
                    stringRedisTemplate.opsForValue().set(
                            RedisConstants.SECKILL_STOCK_KEY + voucher.getVoucherId(),
                            voucher.getStock().toString());
                }
            });
        } catch (Exception e) {
            log.warn("秒杀库存预热失败，后续新增秒杀券仍会写入 Redis", e);
        }
    }

    /**
     * 在同一个数据库事务内完成幂等校验、库存扣减和订单写入。
     * Kafka 消费者会调用该方法；重复消息在这里被拦截。
     */
    @Override
    public boolean createVoucherOrder(VoucherOrder voucherOrder) {
        Long userId = voucherOrder.getUserId();
        if (userId == null || voucherOrder.getVoucherId() == null) {
            return false;
        }

        // 使用分布式锁确保用户操作的幂等性
        RLock redisLock = redissonClient.getLock("lock:order:" + userId);
        boolean isLock = redisLock.tryLock();
        if (!isLock) {
            log.error("不允许重复下单！用户ID: {}", userId);
            return false;
        }

        try {
            return Boolean.TRUE.equals(transactionTemplate.execute(status -> {
                // 再次查询订单，作为 Lua 之外的数据库幂等兜底。
                Long count = query().eq("user_id", userId).eq("voucher_id", voucherOrder.getVoucherId()).count();
                if (count > 0) {
                    log.warn("数据库已存在该订单，不允许重复下单！用户ID: {}", userId);
                    return false;
                }

                boolean success = seckillVoucherService.update()
                        .setSql("stock = stock - 1")
                        .eq("voucher_id", voucherOrder.getVoucherId()).gt("stock", 0)
                        .update();
                if (!success) {
                    log.warn("数据库库存不足，订单不会创建，voucherId={}", voucherOrder.getVoucherId());
                    return false;
                }
                boolean saved = save(voucherOrder);
                if (!saved) {
                    status.setRollbackOnly();
                }
                return saved;
            }));
        } finally {
            if (redisLock.isHeldByCurrentThread()) {
                redisLock.unlock();
            }
        }
    }

    @Override
    public Result seckillVoucher(Long voucherId) {
        if (voucherId == null || voucherId <= 0 || UserHolder.getUser() == null) {
            return Result.fail("请先登录并选择有效的优惠券");
        }
        Long userId = UserHolder.getUser().getId();
        long orderId = redisIdWorker.nextId("order");

        // 1. Lua 原子校验库存、一人一单，并预扣库存。
        Long result = stringRedisTemplate.execute(
                SECKILL_SCRIPT,
                Collections.emptyList(),
                voucherId.toString(), userId.toString(), String.valueOf(orderId)
        );
        int r = result == null ? 1 : result.intValue();
        if (r != 0) {
            return Result.fail(r == 1 ? "库存不足" : "不能重复下单");
        }

        // 2. 把创建订单任务投递到 Kafka；消费者异步落库。
        try {
            kafkaOrderProducer.send(new SeckillOrderMessage(orderId, userId, voucherId));
        } catch (Exception e) {
            // 投递失败时补偿 Redis 预扣结果，避免“扣了库存但没有订单”。
            rollbackSeckill(voucherId, userId);
            log.error("秒杀订单投递 Kafka 失败，已回滚 Redis 预扣，orderId={}", orderId, e);
            return Result.fail("系统繁忙，请稍后重试");
        }

        return Result.ok(orderId);
    }

    /** Kafka 投递失败时回滚 Redis 中的库存和一人一单标记。 */
    private void rollbackSeckill(Long voucherId, Long userId) {
        try {
            stringRedisTemplate.opsForValue().increment(RedisConstants.SECKILL_STOCK_KEY + voucherId);
            stringRedisTemplate.opsForSet().remove(
                    RedisConstants.SECKILL_ORDER_KEY + voucherId, userId.toString());
        } catch (Exception e) {
            log.error("秒杀预扣回滚失败，voucherId={}, userId={}", voucherId, userId, e);
        }
    }
}
