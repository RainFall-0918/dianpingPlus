package com.hmdp.utils.listener;

import com.hmdp.dto.CacheUpdateMessage;
import com.hmdp.utils.CacheManager;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Component;
import org.springframework.transaction.event.TransactionPhase;
import org.springframework.transaction.event.TransactionalEventListener;

import javax.annotation.Resource;

@Slf4j
@Component
public class CacheUpdateListener {

    @Resource
    private CacheManager cacheManager;

    @TransactionalEventListener(phase = TransactionPhase.AFTER_COMMIT)
    public void listenCacheUpdate(CacheUpdateMessage message) {
        log.info("CACHE INVALIDATE_AFTER_COMMIT eventId={}, key={}",
                message.getEventId(), message.getCacheKey());
        cacheManager.invalidateAfterCommit(message);
    }
}
