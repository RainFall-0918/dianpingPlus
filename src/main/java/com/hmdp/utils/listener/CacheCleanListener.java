package com.hmdp.utils.listener;

import com.hmdp.config.KafkaConfig;
import com.hmdp.dto.CacheUpdateMessage;
import com.hmdp.utils.CacheManager;
import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.stereotype.Component;

import javax.annotation.Resource;

@Slf4j
@Component
public class CacheCleanListener {

    @Resource
    private CacheManager cacheManager;

    @KafkaListener(
            id = KafkaConfig.CACHE_CLEAN_LISTENER_ID,
            topics = KafkaConfig.CACHE_CLEAN_TOPIC,
            groupId = "cache_clean_group",
            containerFactory = "cacheCleanKafkaListenerContainerFactory"
    )
    public void listenCacheClean(ConsumerRecord<String, CacheUpdateMessage> record, Acknowledgment ack) {
        CacheUpdateMessage message = record.value();
        validate(message);

        try {
            cacheManager.deleteCache(message.getCacheKey());
            ack.acknowledge();
            log.info("CACHE CLEAN_SUCCESS eventId={}, key={}",
                    message.getEventId(), message.getCacheKey());
        } catch (RuntimeException e) {
            log.error("CACHE CLEAN_FAILED eventId={}, key={}",
                    message.getEventId(), message.getCacheKey(), e);
            throw e;
        }
    }

    private void validate(CacheUpdateMessage message) {
        if (message == null
                || !CacheUpdateMessage.TYPE_DELETE.equals(message.getType())
                || message.getCacheKey() == null
                || message.getCacheKey().trim().isEmpty()) {
            throw new IllegalArgumentException("Invalid cache clean message: " + message);
        }
    }
}
