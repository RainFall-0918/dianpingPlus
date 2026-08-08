package com.hmdp.config;

import lombok.extern.slf4j.Slf4j;
import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.ObjectProvider;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.autoconfigure.kafka.ConcurrentKafkaListenerContainerFactoryConfigurer;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.config.TopicBuilder;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.listener.MessageListenerContainer;
import org.springframework.kafka.listener.SeekToCurrentErrorHandler;
import org.springframework.util.backoff.FixedBackOff;

@Slf4j
@Configuration
public class KafkaConfig {
    public static final String SECKILL_ORDER_TOPIC = "seckill_order_topic";
    public static final String CACHE_UPDATE_TOPIC = "cache_update_topic";
    public static final String CACHE_CLEAN_TOPIC = "cache_clean_topic";
    public static final String CACHE_CLEAN_LISTENER_ID = "cacheCleanListener";

    // 创建Kafka主题
    @Bean
    public NewTopic seckillOrderTopic(){
        return TopicBuilder.name(SECKILL_ORDER_TOPIC)
                .partitions(6)  // 增加分区数提高并发
                .replicas(1)
                .config("retention.ms", "86400000") // 保留24小时
                .config("segment.bytes", "104857600") // 100MB段大小
                .build();
    }

    // 创建缓存更新主题
    @Bean
    public NewTopic cacheUpdateTopic(){
        return TopicBuilder.name(CACHE_UPDATE_TOPIC)
                .partitions(3)
                .replicas(1)
                .config("retention.ms", "43200000") // 12小时
                .build();
    }

    // 创建缓存清理主题
    @Bean
    public NewTopic cacheCleanTopic(){
        return TopicBuilder.name(CACHE_CLEAN_TOPIC)
                .partitions(2)
                .replicas(1)
                .config("retention.ms", "86400000") // 24小时
                .build();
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
