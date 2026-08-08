package com.hmdp.utils.listener;

import com.hmdp.dto.CacheUpdateMessage;
import com.hmdp.utils.CacheClient;
import com.hmdp.utils.CacheManager;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.extension.ExtendWith;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.test.context.ContextConfiguration;
import org.springframework.test.context.junit.jupiter.SpringExtension;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.transaction.PlatformTransactionManager;
import org.springframework.transaction.TransactionDefinition;
import org.springframework.transaction.annotation.EnableTransactionManagement;
import org.springframework.transaction.support.AbstractPlatformTransactionManager;
import org.springframework.transaction.support.DefaultTransactionStatus;
import org.springframework.transaction.support.TransactionTemplate;

import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;

@ExtendWith(SpringExtension.class)
@ContextConfiguration(classes = {
        CacheUpdateListener.class,
        CacheUpdateListenerTransactionTest.TestConfig.class
})
class CacheUpdateListenerTransactionTest {

    @Autowired
    private ApplicationEventPublisher eventPublisher;

    @Autowired
    private PlatformTransactionManager transactionManager;

    @Autowired
    private CacheManager cacheManager;

    @BeforeEach
    void resetMock() {
        clearInvocations(cacheManager);
    }

    @Test
    void rollbackDoesNotInvalidateCache() {
        CacheUpdateMessage message = CacheUpdateMessage.delete("cache:shop:1");
        TransactionTemplate transactionTemplate = new TransactionTemplate(transactionManager);

        transactionTemplate.executeWithoutResult(status -> {
            eventPublisher.publishEvent(message);
            status.setRollbackOnly();
        });

        verifyNoInteractions(cacheManager);
    }

    @Test
    void commitInvalidatesCacheAfterTransactionCompletes() {
        CacheUpdateMessage message = CacheUpdateMessage.delete("cache:shop:1");
        TransactionTemplate transactionTemplate = new TransactionTemplate(transactionManager);

        transactionTemplate.executeWithoutResult(status -> eventPublisher.publishEvent(message));

        verify(cacheManager).invalidateAfterCommit(message);
    }

    @Configuration
    @EnableTransactionManagement
    static class TestConfig {

        @Bean
        CacheManager cacheManager() {
            return mock(CacheManager.class);
        }

        @Bean
        CacheClient cacheClient() {
            return mock(CacheClient.class);
        }

        @Bean
        @SuppressWarnings("unchecked")
        KafkaTemplate<String, Object> kafkaTemplate() {
            return mock(KafkaTemplate.class);
        }

        @Bean
        PlatformTransactionManager transactionManager() {
            return new StubTransactionManager();
        }
    }

    private static final class StubTransactionManager extends AbstractPlatformTransactionManager {

        @Override
        protected Object doGetTransaction() {
            return new Object();
        }

        @Override
        protected void doBegin(Object transaction, TransactionDefinition definition) {
        }

        @Override
        protected void doCommit(DefaultTransactionStatus status) {
        }

        @Override
        protected void doRollback(DefaultTransactionStatus status) {
        }
    }
}
