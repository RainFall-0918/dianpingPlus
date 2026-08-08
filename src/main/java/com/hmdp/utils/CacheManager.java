package com.hmdp.utils;

import com.hmdp.config.KafkaConfig;
import com.hmdp.dto.CacheUpdateMessage;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.stereotype.Component;
import org.springframework.util.concurrent.ListenableFuture;

import javax.annotation.Resource;

@Slf4j
@Component
public class CacheManager {

    @Resource
    private CacheClient cacheClient;

    @Resource
    private KafkaTemplate<String, Object> kafkaTemplate;

    public void invalidateAfterCommit(CacheUpdateMessage message) {
        String key = message.getCacheKey();
        cacheClient.invalidateLocal(key);
        try {
            cacheClient.invalidateRedis(key);
            log.info("CACHE INVALIDATE_SUCCESS eventId={}, key={}", message.getEventId(), key);
        } catch (RuntimeException e) {
            log.error("CACHE L2_INVALIDATE_FAILED eventId={}, key={}", message.getEventId(), key, e);
            sendCacheCleanMessage(message);
        } finally {
            cacheClient.invalidateLocal(key);
        }
    }

    /**
     * Used by the Kafka consumer. Redis failures deliberately propagate so the
     * container error handler can seek and redeliver the record.
     */
    public void deleteCache(String key) {
        cacheClient.invalidateLocal(key);
        try {
            cacheClient.invalidateRedis(key);
        } finally {
            cacheClient.invalidateLocal(key);
        }
    }

    public void sendCacheCleanMessage(String key) {
        sendCacheCleanMessage(CacheUpdateMessage.delete(key));
    }

    public void sendCacheCleanMessage(CacheUpdateMessage message) {
        ListenableFuture<SendResult<String, Object>> future;
        try {
            future = kafkaTemplate.send(
                    KafkaConfig.CACHE_CLEAN_TOPIC,
                    message.getCacheKey(),
                    message
            );
        } catch (RuntimeException e) {
            log.error("CACHE CLEAN_SEND_REJECTED eventId={}, key={}",
                    message.getEventId(), message.getCacheKey(), e);
            return;
        }

        future.addCallback(
                result -> log.info("CACHE CLEAN_SEND_SUCCESS eventId={}, key={}, partition={}, offset={}",
                        message.getEventId(),
                        message.getCacheKey(),
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset()),
                error -> log.error("CACHE CLEAN_SEND_FAILED eventId={}, key={}",
                        message.getEventId(), message.getCacheKey(), error)
        );
    }
}
