package com.hmdp.config;

import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.kafka.KafkaException;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.listener.SeekToCurrentErrorHandler;

import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoMoreInteractions;
import static org.mockito.Mockito.when;

class KafkaConfigCacheRetryTest {

    @Test
    @SuppressWarnings("unchecked")
    void retriesThreeTimesThenStopsContainerWithoutCommitting() {
        KafkaConfig config = new KafkaConfig();
        ObjectProvider<KafkaListenerEndpointRegistry> registryProvider = mock(ObjectProvider.class);
        KafkaListenerEndpointRegistry registry = mock(KafkaListenerEndpointRegistry.class);
        MessageListenerContainer failedContainer = mock(MessageListenerContainer.class);
        Consumer<Object, Object> consumer = mock(Consumer.class);
        MessageListenerContainer invokingContainer = mock(MessageListenerContainer.class);
        when(registryProvider.getIfAvailable()).thenReturn(registry);
        when(registry.getListenerContainer(KafkaConfig.CACHE_CLEAN_LISTENER_ID))
                .thenReturn(failedContainer);
        SeekToCurrentErrorHandler errorHandler = config.cacheCleanErrorHandler(registryProvider, 0L, 3L);
        ConsumerRecord<String, Object> record = new ConsumerRecord<>(
                KafkaConfig.CACHE_CLEAN_TOPIC, 0, 7L, "cache:shop:1", new Object());
        List<ConsumerRecord<?, ?>> records = Collections.<ConsumerRecord<?, ?>>singletonList(record);
        RuntimeException failure = new IllegalStateException("redis unavailable");

        for (int attempt = 0; attempt < 3; attempt++) {
            assertThrows(
                    KafkaException.class,
                    () -> errorHandler.handle(failure, records, consumer, invokingContainer)
            );
        }
        errorHandler.handle(failure, records, consumer, invokingContainer);

        assertFalse(errorHandler.isAckAfterHandle());
        verify(consumer, times(3)).seek(new TopicPartition(KafkaConfig.CACHE_CLEAN_TOPIC, 0), 7L);
        verifyNoMoreInteractions(consumer);
        verify(failedContainer).stop();
    }
}
