package com.hmdp.utils;

import com.hmdp.config.KafkaConfig;
import com.hmdp.dto.CacheUpdateMessage;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.mockito.InOrder;
import org.springframework.data.redis.RedisConnectionFailureException;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.SendResult;
import org.springframework.test.util.ReflectionTestUtils;
import org.springframework.util.concurrent.FailureCallback;
import org.springframework.util.concurrent.ListenableFuture;
import org.springframework.util.concurrent.SuccessCallback;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;

class CacheManagerTest {

    private CacheClient cacheClient;
    private KafkaTemplate<String, Object> kafkaTemplate;
    private CacheManager cacheManager;

    @BeforeEach
    @SuppressWarnings("unchecked")
    void setUp() {
        cacheClient = mock(CacheClient.class);
        kafkaTemplate = mock(KafkaTemplate.class);
        cacheManager = new CacheManager();
        ReflectionTestUtils.setField(cacheManager, "cacheClient", cacheClient);
        ReflectionTestUtils.setField(cacheManager, "kafkaTemplate", kafkaTemplate);
    }

    @Test
    void successfulInvalidationClearsL1ThenL2ThenL1WithoutKafka() {
        CacheUpdateMessage message = CacheUpdateMessage.delete("cache:shop:1");

        cacheManager.invalidateAfterCommit(message);

        InOrder order = inOrder(cacheClient);
        order.verify(cacheClient).invalidateLocal(message.getCacheKey());
        order.verify(cacheClient).invalidateRedis(message.getCacheKey());
        order.verify(cacheClient).invalidateLocal(message.getCacheKey());
        verify(kafkaTemplate, never()).send(any(), any(), any());
    }

    @Test
    @SuppressWarnings({"unchecked", "rawtypes"})
    void redisFailureSendsKafkaFallbackAndRegistersAsyncCallbacks() {
        CacheUpdateMessage message = CacheUpdateMessage.delete("cache:shop:1");
        ListenableFuture<SendResult<String, Object>> future = mock(ListenableFuture.class);
        doThrow(new RedisConnectionFailureException("redis unavailable"))
                .when(cacheClient).invalidateRedis(message.getCacheKey());
        org.mockito.Mockito.when(kafkaTemplate.send(
                KafkaConfig.CACHE_CLEAN_TOPIC,
                message.getCacheKey(),
                message
        )).thenReturn(future);

        cacheManager.invalidateAfterCommit(message);

        verify(kafkaTemplate).send(KafkaConfig.CACHE_CLEAN_TOPIC, message.getCacheKey(), message);
        verify(future).addCallback(any(SuccessCallback.class), any(FailureCallback.class));
        verify(cacheClient, org.mockito.Mockito.times(2)).invalidateLocal(message.getCacheKey());
    }

    @Test
    void consumerDeletionPropagatesRedisFailureAndStillClearsL1Twice() {
        String key = "cache:shop:1";
        doThrow(new RedisConnectionFailureException("redis unavailable"))
                .when(cacheClient).invalidateRedis(key);

        assertThrows(RedisConnectionFailureException.class, () -> cacheManager.deleteCache(key));

        verify(cacheClient, org.mockito.Mockito.times(2)).invalidateLocal(key);
    }
}
