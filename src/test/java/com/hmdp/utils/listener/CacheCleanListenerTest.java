package com.hmdp.utils.listener;

import com.hmdp.config.KafkaConfig;
import com.hmdp.dto.CacheUpdateMessage;
import com.hmdp.utils.CacheManager;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;

class CacheCleanListenerTest {

    private CacheManager cacheManager;
    private CacheCleanListener listener;
    private Acknowledgment acknowledgment;

    @BeforeEach
    void setUp() {
        cacheManager = mock(CacheManager.class);
        acknowledgment = mock(Acknowledgment.class);
        listener = new CacheCleanListener();
        ReflectionTestUtils.setField(listener, "cacheManager", cacheManager);
    }

    @Test
    void acknowledgesOnlyAfterSuccessfulDeletion() {
        CacheUpdateMessage message = CacheUpdateMessage.delete("cache:shop:1");

        listener.listenCacheClean(record(message), acknowledgment);

        verify(cacheManager).deleteCache(message.getCacheKey());
        verify(acknowledgment).acknowledge();
    }

    @Test
    void redisFailureIsRethrownWithoutAcknowledgment() {
        CacheUpdateMessage message = CacheUpdateMessage.delete("cache:shop:1");
        doThrow(new RedisConnectionFailureException("redis unavailable"))
                .when(cacheManager).deleteCache(message.getCacheKey());

        assertThrows(
                RedisConnectionFailureException.class,
                () -> listener.listenCacheClean(record(message), acknowledgment)
        );

        verify(acknowledgment, never()).acknowledge();
    }

    @Test
    void laterDeliveryDeletesCacheAndAcknowledgesOnce() {
        CacheUpdateMessage message = CacheUpdateMessage.delete("cache:shop:1");
        AtomicInteger deliveries = new AtomicInteger();
        doAnswer(invocation -> {
            if (deliveries.incrementAndGet() < 3) {
                throw new RedisConnectionFailureException("redis unavailable");
            }
            return null;
        }).when(cacheManager).deleteCache(message.getCacheKey());

        assertThrows(
                RedisConnectionFailureException.class,
                () -> listener.listenCacheClean(record(message), acknowledgment)
        );
        assertThrows(
                RedisConnectionFailureException.class,
                () -> listener.listenCacheClean(record(message), acknowledgment)
        );
        listener.listenCacheClean(record(message), acknowledgment);

        verify(cacheManager, times(3)).deleteCache(message.getCacheKey());
        verify(acknowledgment, times(1)).acknowledge();
    }

    private ConsumerRecord<String, CacheUpdateMessage> record(CacheUpdateMessage message) {
        return new ConsumerRecord<>(KafkaConfig.CACHE_CLEAN_TOPIC, 0, 1L, message.getCacheKey(), message);
    }
}
