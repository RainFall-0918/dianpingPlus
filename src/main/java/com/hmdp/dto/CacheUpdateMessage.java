package com.hmdp.dto;

import lombok.AllArgsConstructor;
import lombok.Data;
import lombok.NoArgsConstructor;

import java.io.Serializable;
import java.util.UUID;

@Data
@NoArgsConstructor
@AllArgsConstructor
public class CacheUpdateMessage implements Serializable {
    private static final long serialVersionUID = 1L;

    public static final String TYPE_DELETE = "DELETE";

    private Integer schemaVersion;
    private String eventId;
    private String type;
    private String cacheKey;
    private Long occurredAt;

    public static CacheUpdateMessage delete(String cacheKey) {
        return new CacheUpdateMessage(
                1,
                UUID.randomUUID().toString(),
                TYPE_DELETE,
                cacheKey,
                System.currentTimeMillis()
        );
    }
}
