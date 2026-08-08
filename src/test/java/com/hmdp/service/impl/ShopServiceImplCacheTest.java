package com.hmdp.service.impl;

import com.hmdp.dto.Result;
import com.hmdp.dto.CacheUpdateMessage;
import com.hmdp.entity.Shop;
import com.hmdp.utils.CacheClient;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import org.springframework.context.ApplicationEventPublisher;
import org.springframework.test.util.ReflectionTestUtils;

import java.util.concurrent.TimeUnit;
import java.util.function.Function;

import static com.hmdp.utils.constants.RedisConstants.CACHE_SHOP_KEY;
import static com.hmdp.utils.constants.RedisConstants.CACHE_SHOP_TTL;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class ShopServiceImplCacheTest {

    @Test
    @SuppressWarnings("unchecked")
    void queryByIdUsesTwoLevelLogicalExpireCache() {
        CacheClient cacheClient = mock(CacheClient.class);
        ShopServiceImpl shopService = new ShopServiceImpl();
        ReflectionTestUtils.setField(shopService, "cacheClient", cacheClient);
        Shop shop = new Shop().setId(1L).setName("cached-shop");
        when(cacheClient.queryWithLogicalExpire(
                eq(CACHE_SHOP_KEY), eq(1L), eq(Shop.class), any(Function.class),
                eq(CACHE_SHOP_TTL), eq(TimeUnit.MINUTES)))
                .thenReturn(shop);

        Result<?> result = shopService.queryById(1L);

        assertTrue(result.getSuccess());
        assertSame(shop, result.getData());
        verify(cacheClient).queryWithLogicalExpire(
                eq(CACHE_SHOP_KEY), eq(1L), eq(Shop.class), any(Function.class),
                eq(CACHE_SHOP_TTL), eq(TimeUnit.MINUTES));
    }

    @Test
    void updatePublishesCacheInvalidationEvent() {
        CacheClient cacheClient = mock(CacheClient.class);
        ApplicationEventPublisher eventPublisher = mock(ApplicationEventPublisher.class);
        ShopServiceImpl shopService = spy(new ShopServiceImpl());
        ReflectionTestUtils.setField(shopService, "cacheClient", cacheClient);
        ReflectionTestUtils.setField(shopService, "applicationEventPublisher", eventPublisher);
        Shop shop = new Shop().setId(1L).setName("updated-shop");
        doReturn(true).when(shopService).updateById(shop);

        Result<?> result = shopService.update(shop);

        assertTrue(result.getSuccess());
        ArgumentCaptor<CacheUpdateMessage> eventCaptor = ArgumentCaptor.forClass(CacheUpdateMessage.class);
        verify(eventPublisher).publishEvent(eventCaptor.capture());
        assertEquals(CacheUpdateMessage.TYPE_DELETE, eventCaptor.getValue().getType());
        assertEquals(CACHE_SHOP_KEY + 1L, eventCaptor.getValue().getCacheKey());
        verify(cacheClient, never()).invalidate(CACHE_SHOP_KEY + 1L);
    }

    @Test
    void failedUpdateDoesNotPublishCacheInvalidationEvent() {
        ApplicationEventPublisher eventPublisher = mock(ApplicationEventPublisher.class);
        ShopServiceImpl shopService = spy(new ShopServiceImpl());
        ReflectionTestUtils.setField(shopService, "applicationEventPublisher", eventPublisher);
        Shop shop = new Shop().setId(1L).setName("updated-shop");
        doReturn(false).when(shopService).updateById(shop);

        Result<?> result = shopService.update(shop);

        assertFalse(result.getSuccess());
        verify(eventPublisher, never()).publishEvent(any());
    }
}
