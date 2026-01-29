package com.offlix.reactive_cache_platform.eviction;
/**
 * Reasons for cache entry eviction.
 * Used for observability and debugging.
 */
public enum EvictionReason {
    /**
     * Entry evicted due to LRU policy (cache full).
     */
    LRU("Least Recently Used eviction"),

    /**
     * Entry expired based on TTL.
     */
    TTL_EXPIRED("Time-To-Live expired"),

    /**
     * Entry garbage collected (SoftReference cleared).
     */
    GC_COLLECTED("Garbage collected by JVM"),

    /**
     * Manual invalidation by application.
     */
    MANUAL("Manual Eviction"),

    /**
     * Rejected by cache policy (size, schema, quota).
     */
    POLICY_REJECTED("Policy violation"),

    /**
     * Invalidated via distributed event (Kafka).
     */
    INVALIDATED("Distributed invalidation"),

    /**
     * Replaced by newer version.
     */
    REPLACED("Replaced by newer entry"),

    /**
     * Evicted during cache clear operation.
     */
    CLEARED("Cache cleared");

    private final String description;
    EvictionReason(String description){
        this.description = description;
    }

    public String getDescription() {
        return description;
    }

    /**
     * Indicates if this eviction should trigger metrics alert.
     */
    public boolean isAnomalous(){
        return this == POLICY_REJECTED;
    }
}
