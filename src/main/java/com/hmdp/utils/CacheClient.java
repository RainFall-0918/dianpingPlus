package com.hmdp.utils;

import cn.hutool.core.util.BooleanUtil;
import cn.hutool.core.util.StrUtil;
import cn.hutool.json.JSONObject;
import cn.hutool.json.JSONUtil;
import com.github.benmanes.caffeine.cache.Cache;
import com.github.benmanes.caffeine.cache.Caffeine;
import lombok.extern.slf4j.Slf4j;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Component;

import javax.annotation.PreDestroy;
import java.time.LocalDateTime;
import java.util.Collections;
import java.util.UUID;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import static com.hmdp.utils.constants.RedisConstants.CACHE_NULL_TTL;
import static com.hmdp.utils.constants.RedisConstants.LOCK_SHOP_KEY;
import static com.hmdp.utils.constants.RedisConstants.LOCK_SHOP_TTL;

@Slf4j
@Component
public class CacheClient {

    private static final long LOCAL_CACHE_MAXIMUM_SIZE = 10_000L;
    private static final long LOCAL_CACHE_TTL_MINUTES = 1L;
    private static final long LOGICAL_CACHE_PHYSICAL_TTL_MULTIPLIER = 2L;
    private static final int CACHE_REBUILD_THREADS = 2;
    private static final int CACHE_REBUILD_QUEUE_CAPACITY = 100;

    private static final DefaultRedisScript<Long> UNLOCK_SCRIPT = new DefaultRedisScript<>(
            "if redis.call('get', KEYS[1]) == ARGV[1] then "
                    + "return redis.call('del', KEYS[1]) else return 0 end",
            Long.class
    );

    private final StringRedisTemplate stringRedisTemplate;
    private final Cache<String, String> localCache;
    private final ExecutorService cacheRebuildExecutor;

    public CacheClient(StringRedisTemplate stringRedisTemplate) {
        this.stringRedisTemplate = stringRedisTemplate;
        this.localCache = Caffeine.newBuilder()
                .maximumSize(LOCAL_CACHE_MAXIMUM_SIZE)
                .expireAfterWrite(LOCAL_CACHE_TTL_MINUTES, TimeUnit.MINUTES)
                .build();
        this.cacheRebuildExecutor = new ThreadPoolExecutor(
                CACHE_REBUILD_THREADS,
                CACHE_REBUILD_THREADS,
                0L,
                TimeUnit.MILLISECONDS,
                new ArrayBlockingQueue<>(CACHE_REBUILD_QUEUE_CAPACITY),
                new CacheRebuildThreadFactory(),
                new ThreadPoolExecutor.AbortPolicy()
        );
    }

    public void set(String key, Object value, Long time, TimeUnit unit) {
        stringRedisTemplate.opsForValue().set(key, JSONUtil.toJsonStr(value), time, unit);
    }

    public void setWithLogicalExpire(String key, Object value, Long time, TimeUnit unit) {
        RedisData redisData = new RedisData();
        redisData.setData(value);
        redisData.setExpireTime(LocalDateTime.now().plusSeconds(unit.toSeconds(time)));
        long physicalTtl = Math.multiplyExact(time, LOGICAL_CACHE_PHYSICAL_TTL_MULTIPLIER);
        stringRedisTemplate.opsForValue().set(key, JSONUtil.toJsonStr(redisData), physicalTtl, unit);
    }

    public <R, ID> R queryWithPassThrough(
            String keyPrefix, ID id, Class<R> type, Function<ID, R> dbFallback,
            Long time, TimeUnit unit) {
        String key = keyPrefix + id;
        String json = stringRedisTemplate.opsForValue().get(key);
        if (StrUtil.isNotBlank(json)) {
            return JSONUtil.toBean(json, type);
        }
        if (json != null) {
            return null;
        }

        R value = dbFallback.apply(id);
        if (value == null) {
            cacheNull(key);
            return null;
        }
        set(key, value, time, unit);
        return value;
    }

    public <R, ID> R queryWithLogicalExpire(
            String keyPrefix, ID id, Class<R> type, Function<ID, R> dbFallback,
            Long time, TimeUnit unit) {
        String key = keyPrefix + id;

        String localJson = localCache.getIfPresent(key);
        if (localJson != null) {
            log.debug("CACHE L1_HIT key={}", key);
            return JSONUtil.toBean(localJson, type);
        }

        String redisJson = stringRedisTemplate.opsForValue().get(key);
        if (redisJson == null) {
            log.debug("CACHE L2_MISS key={}", key);
            return loadFromDb(key, id, dbFallback, time, unit);
        }
        if (redisJson.isEmpty()) {
            log.debug("CACHE L2_HIT_NULL key={}", key);
            return null;
        }

        R value;
        LocalDateTime expireTime;
        try {
            JSONObject root = JSONUtil.parseObj(redisJson);
            if (!isLogicalCacheValue(root)) {
                R legacyValue = JSONUtil.toBean(redisJson, type);
                setWithLogicalExpire(key, legacyValue, time, unit);
                putLocal(key, legacyValue);
                log.debug("CACHE L2_HIT_LEGACY key={}", key);
                return legacyValue;
            }

            RedisData redisData = root.toBean(RedisData.class);
            value = toBean(redisData.getData(), type);
            expireTime = redisData.getExpireTime();
        } catch (RuntimeException e) {
            log.warn("CACHE L2_INVALID key={}, fallback to DB", key, e);
            invalidate(key);
            return loadFromDb(key, id, dbFallback, time, unit);
        }

        if (expireTime != null && expireTime.isAfter(LocalDateTime.now())) {
            putLocal(key, value);
            log.debug("CACHE L2_HIT key={}", key);
            return value;
        }

        log.debug("CACHE L2_HIT_STALE key={}", key);
        rebuildExpiredValue(key, id, dbFallback, time, unit);
        return value;
    }

    public void invalidate(String key) {
        invalidateLocal(key);
        try {
            invalidateRedis(key);
        } finally {
            invalidateLocal(key);
        }
        log.debug("CACHE INVALIDATE key={}", key);
    }

    public void invalidateLocal(String key) {
        localCache.invalidate(key);
    }

    public void invalidateRedis(String key) {
        stringRedisTemplate.delete(key);
    }

    public <R, ID> R queryWithMutex(
            String keyPrefix, ID id, Class<R> type, Function<ID, R> dbFallback,
            Long time, TimeUnit unit) {
        String key = keyPrefix + id;
        String json = stringRedisTemplate.opsForValue().get(key);
        if (StrUtil.isNotBlank(json)) {
            return JSONUtil.toBean(json, type);
        }
        if (json != null) {
            return null;
        }

        String lockKey = LOCK_SHOP_KEY + id;
        String lockToken = tryLock(lockKey);
        if (lockToken == null) {
            try {
                Thread.sleep(50L);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("Interrupted while waiting for cache rebuild", e);
            }
            return queryWithMutex(keyPrefix, id, type, dbFallback, time, unit);
        }

        try {
            String latestJson = stringRedisTemplate.opsForValue().get(key);
            if (StrUtil.isNotBlank(latestJson)) {
                return JSONUtil.toBean(latestJson, type);
            }
            if (latestJson != null) {
                return null;
            }

            R value = dbFallback.apply(id);
            if (value == null) {
                cacheNull(key);
                return null;
            }
            set(key, value, time, unit);
            return value;
        } finally {
            unlock(lockKey, lockToken);
        }
    }

    private <R, ID> R loadFromDb(
            String key, ID id, Function<ID, R> dbFallback,
            Long time, TimeUnit unit) {
        log.debug("CACHE DB_FALLBACK key={}", key);
        R value = dbFallback.apply(id);
        if (value == null) {
            cacheNull(key);
            localCache.invalidate(key);
            return null;
        }
        setWithLogicalExpire(key, value, time, unit);
        putLocal(key, value);
        return value;
    }

    private <R, ID> void rebuildExpiredValue(
            String key, ID id, Function<ID, R> dbFallback,
            Long time, TimeUnit unit) {
        String lockKey = LOCK_SHOP_KEY + id;
        String lockToken;
        try {
            lockToken = tryLock(lockKey);
            if (lockToken == null) {
                return;
            }
            String latestJson = stringRedisTemplate.opsForValue().get(key);
            if (!isExpiredLogicalValue(latestJson)) {
                unlock(lockKey, lockToken);
                return;
            }
        } catch (RuntimeException e) {
            log.warn("CACHE REBUILD_LOCK_FAILED key={}", key, e);
            return;
        }

        try {
            cacheRebuildExecutor.execute(() -> {
                try {
                    R newValue = dbFallback.apply(id);
                    if (newValue == null) {
                        cacheNull(key);
                        localCache.invalidate(key);
                    } else {
                        setWithLogicalExpire(key, newValue, time, unit);
                        putLocal(key, newValue);
                    }
                    log.debug("CACHE REBUILD_SUCCESS key={}", key);
                } catch (RuntimeException e) {
                    log.error("CACHE REBUILD_FAILED key={}", key, e);
                } finally {
                    unlock(lockKey, lockToken);
                }
            });
            log.debug("CACHE REBUILD_SUBMITTED key={}", key);
        } catch (RuntimeException e) {
            unlock(lockKey, lockToken);
            log.warn("CACHE REBUILD_REJECTED key={}", key, e);
        }
    }

    private boolean isExpiredLogicalValue(String json) {
        if (StrUtil.isBlank(json)) {
            return false;
        }
        try {
            JSONObject root = JSONUtil.parseObj(json);
            if (!isLogicalCacheValue(root)) {
                return false;
            }
            LocalDateTime expireTime = root.toBean(RedisData.class).getExpireTime();
            return expireTime == null || !expireTime.isAfter(LocalDateTime.now());
        } catch (RuntimeException e) {
            return false;
        }
    }

    private boolean isLogicalCacheValue(JSONObject root) {
        return root.containsKey("expireTime") && root.containsKey("data");
    }

    private <R> R toBean(Object value, Class<R> type) {
        return JSONUtil.toBean(JSONUtil.toJsonStr(value), type);
    }

    private void putLocal(String key, Object value) {
        if (value != null) {
            localCache.put(key, JSONUtil.toJsonStr(value));
        }
    }

    private void cacheNull(String key) {
        stringRedisTemplate.opsForValue().set(key, "", CACHE_NULL_TTL, TimeUnit.MINUTES);
    }

    private String tryLock(String key) {
        String token = UUID.randomUUID().toString();
        Boolean success = stringRedisTemplate.opsForValue()
                .setIfAbsent(key, token, LOCK_SHOP_TTL, TimeUnit.SECONDS);
        return BooleanUtil.isTrue(success) ? token : null;
    }

    private void unlock(String key, String token) {
        stringRedisTemplate.execute(UNLOCK_SCRIPT, Collections.singletonList(key), token);
    }

    @PreDestroy
    public void shutdown() {
        cacheRebuildExecutor.shutdown();
    }

    private static final class CacheRebuildThreadFactory implements ThreadFactory {
        private final AtomicInteger sequence = new AtomicInteger();

        @Override
        public Thread newThread(Runnable runnable) {
            Thread thread = new Thread(runnable, "cache-rebuild-" + sequence.incrementAndGet());
            thread.setDaemon(true);
            return thread;
        }
    }
}
