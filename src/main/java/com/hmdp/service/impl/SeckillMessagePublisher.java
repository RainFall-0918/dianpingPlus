package com.hmdp.service.impl;

import com.hmdp.config.KafkaConfig;
import com.hmdp.dto.SeckillMessage;
import com.hmdp.utils.constants.RedisConstants;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Component;
import org.springframework.util.concurrent.ListenableFutureCallback;

import javax.annotation.Resource;
import java.time.Instant;
import java.util.Arrays;
import java.util.Map;
import java.util.Set;

@Slf4j
@Component
public class SeckillMessagePublisher {

    private static final DefaultRedisScript<Long> ACK_PENDING_SCRIPT;

    static {
        ACK_PENDING_SCRIPT = new DefaultRedisScript<>();
        ACK_PENDING_SCRIPT.setScriptText(
                "redis.call('del', KEYS[1]); " +
                "redis.call('zrem', KEYS[2], ARGV[1]); " +
                "return 1"
        );
        ACK_PENDING_SCRIPT.setResultType(Long.class);
    }

    @Resource
    private KafkaTemplate<String, Object> kafkaTemplate;
    @Resource
    private StringRedisTemplate stringRedisTemplate;

    @Value("${seckill.publisher.batch-size:100}")
    private int batchSize;
    @Value("${seckill.publisher.retry-delay-ms:5000}")
    private long retryDelayMs;

    public void publish(SeckillMessage message) {
        try {
            deferNextAttempt(String.valueOf(message.getOrderId()));
            kafkaTemplate.send(
                    KafkaConfig.SECKILL_ORDER_TOPIC,
                    String.valueOf(message.getOrderId()),
                    message
            ).addCallback(new ListenableFutureCallback<SendResult<String, Object>>() {
                @Override
                public void onFailure(Throwable throwable) {
                    log.error("Failed to send pending seckill order: {}", message, throwable);
                }

                @Override
                public void onSuccess(SendResult<String, Object> result) {
                    try {
                        acknowledgePending(message.getOrderId());
                    } catch (RuntimeException e) {
                        log.error("Kafka accepted the order but pending cleanup failed: {}", message, e);
                    }
                }
            });
        } catch (RuntimeException e) {
            log.error("Failed to start sending pending seckill order: {}", message, e);
        }
    }

    @Scheduled(
            initialDelayString = "${seckill.publisher.initial-delay-ms:5000}",
            fixedDelayString = "${seckill.publisher.retry-delay-ms:5000}"
    )
    public void retryPendingOrders() {
        long now = Instant.now().getEpochSecond();
        Set<String> orderIds = stringRedisTemplate.opsForZSet().rangeByScore(
                RedisConstants.SECKILL_PENDING_INDEX_KEY,
                0,
                now,
                0,
                batchSize
        );
        if (orderIds == null || orderIds.isEmpty()) {
            return;
        }

        for (String orderId : orderIds) {
            String pendingKey = RedisConstants.SECKILL_PENDING_KEY + orderId;
            Map<Object, Object> values = stringRedisTemplate.opsForHash().entries(pendingKey);
            if (values.isEmpty()) {
                stringRedisTemplate.opsForZSet().remove(RedisConstants.SECKILL_PENDING_INDEX_KEY, orderId);
                continue;
            }

            try {
                SeckillMessage message = new SeckillMessage(
                        Long.valueOf(String.valueOf(values.get("userId"))),
                        Long.valueOf(String.valueOf(values.get("voucherId"))),
                        Long.valueOf(String.valueOf(values.get("orderId")))
                );
                publish(message);
            } catch (RuntimeException e) {
                log.error("Invalid pending seckill order data, orderId={}", orderId, e);
            }
        }
    }

    private void deferNextAttempt(String orderId) {
        long nextAttempt = Instant.now().getEpochSecond() + Math.max(1L, retryDelayMs / 1000L);
        stringRedisTemplate.opsForZSet().add(
                RedisConstants.SECKILL_PENDING_INDEX_KEY,
                orderId,
                nextAttempt
        );
    }

    private void acknowledgePending(Long orderId) {
        stringRedisTemplate.execute(
                ACK_PENDING_SCRIPT,
                Arrays.asList(
                        RedisConstants.SECKILL_PENDING_KEY + orderId,
                        RedisConstants.SECKILL_PENDING_INDEX_KEY
                ),
                String.valueOf(orderId)
        );
        log.info("Seckill order accepted by Kafka, orderId={}", orderId);
    }
}
