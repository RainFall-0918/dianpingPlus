package com.hmdp.config;

import org.apache.kafka.common.TopicPartition;
import lombok.extern.slf4j.Slf4j;
import org.springframework.boot.autoconfigure.kafka.ConcurrentKafkaListenerContainerFactoryConfigurer;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.listener.DeadLetterPublishingRecoverer;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.listener.SeekToCurrentErrorHandler;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.util.backoff.FixedBackOff;
import org.apache.kafka.clients.admin.NewTopic;

@Slf4j
@Configuration
public class KafkaConfig {

    public static final String SECKILL_ORDER_TOPIC = "seckill_order_topic";
    public static final String SECKILL_ORDER_DLT_TOPIC = "seckill_order_topic.DLT";
    public static final String CACHE_UPDATE_TOPIC = "cache_update_topic";
    public static final String CACHE_CLEAN_TOPIC = "cache_clean_topic";
    public static final String CACHE_CLEAN_LISTENER_ID = "cacheCleanListener";

    @Bean
    public NewTopic seckillOrderTopic() {
        return TopicBuilder.name(SECKILL_ORDER_TOPIC)
                .partitions(6)
                .replicas(1)
                .config("retention.ms", "86400000")
                .config("segment.bytes", "104857600")
                .build();
    }

    @Bean
    public NewTopic seckillOrderDltTopic() {
        return TopicBuilder.name(SECKILL_ORDER_DLT_TOPIC)
                .partitions(6)
                .replicas(1)
                .config("retention.ms", "604800000")
                .build();
    }

    @Bean
    public NewTopic cacheUpdateTopic() {
        return TopicBuilder.name(CACHE_UPDATE_TOPIC)
                .partitions(3)
                .replicas(1)
                .config("retention.ms", "43200000")
                .build();
    }

    @Bean
    public NewTopic cacheCleanTopic() {
        return TopicBuilder.name(CACHE_CLEAN_TOPIC)
                .partitions(2)
                .replicas(1)
                .config("retention.ms", "86400000")
                .build();
    }

    @Bean
    public SeekToCurrentErrorHandler seckillErrorHandler(KafkaTemplate<String, Object> kafkaTemplate) {
        DeadLetterPublishingRecoverer recoverer = new DeadLetterPublishingRecoverer(
                kafkaTemplate,
                (record, exception) -> new TopicPartition(SECKILL_ORDER_DLT_TOPIC, record.partition())
        );
        SeekToCurrentErrorHandler errorHandler = new SeekToCurrentErrorHandler(
                recoverer,
                new FixedBackOff(1000L, 3L)
        );
        errorHandler.setCommitRecovered(true);
        return errorHandler;
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<Object, Object> seckillKafkaListenerContainerFactory(
            ConcurrentKafkaListenerContainerFactoryConfigurer configurer,
            ConsumerFactory<Object, Object> consumerFactory,
            @Qualifier("seckillErrorHandler") SeekToCurrentErrorHandler seckillErrorHandler) {
        ConcurrentKafkaListenerContainerFactory<Object, Object> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        configurer.configure(factory, consumerFactory);
        factory.setErrorHandler(seckillErrorHandler);
        return factory;
    }

    @Bean
    public SeekToCurrentErrorHandler cacheCleanErrorHandler(
            ObjectProvider<KafkaListenerEndpointRegistry> registryProvider,
            @Value("${cache.clean.retry.interval-ms:1000}") long intervalMs,
            @Value("${cache.clean.retry.max-retries:3}") long maxRetries) {
        SeekToCurrentErrorHandler errorHandler = new SeekToCurrentErrorHandler(
                (record, exception) -> {
                    log.error("CACHE CLEAN_RETRIES_EXHAUSTED topic={}, partition={}, offset={}, key={}",
                            record.topic(), record.partition(), record.offset(), record.key(), exception);
                    KafkaListenerEndpointRegistry registry = registryProvider.getIfAvailable();
                    MessageListenerContainer container = registry == null
                            ? null
                            : registry.getListenerContainer(CACHE_CLEAN_LISTENER_ID);
                    if (container == null) {
                        throw new IllegalStateException("Cache clean listener container is unavailable", exception);
                    }
                    container.stop();
                },
                new FixedBackOff(intervalMs, maxRetries)
        );
        errorHandler.setCommitRecovered(false);
        errorHandler.setAckAfterHandle(false);
        return errorHandler;
    }

    @Bean
    public ConcurrentKafkaListenerContainerFactory<Object, Object> cacheCleanKafkaListenerContainerFactory(
            ConcurrentKafkaListenerContainerFactoryConfigurer configurer,
            ConsumerFactory<Object, Object> consumerFactory,
            @Qualifier("cacheCleanErrorHandler") SeekToCurrentErrorHandler cacheCleanErrorHandler) {
        ConcurrentKafkaListenerContainerFactory<Object, Object> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        configurer.configure(factory, consumerFactory);
        factory.setErrorHandler(cacheCleanErrorHandler);
        return factory;
    }
}
