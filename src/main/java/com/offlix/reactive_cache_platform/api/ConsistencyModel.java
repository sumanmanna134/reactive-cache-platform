package com.offlix.reactive_cache_platform.api;

/**
 * Explicit consistency models for cache operations.
 * Each model defines latency/cost/freshness trade-offs.
 */
public enum ConsistencyModel {

    /**
     * Guarantees read-your-writes within same JVM.
     * L1 hit → return immediately
     * L1 miss → sync L2, update L1, return
     *
     * Latency: ~1ms (L1) / ~5ms (L2)
     * Cost: Low (Redis read on miss)
     * Use case: User session data, feature flags
     */
    STRONG("Strong consistency with read-your-writes guarantee"),
    /**
     * Reads may lag writes by <10s across regions.
     * L1 hit with version check → return if fresh
     * Version mismatch → async refresh in background
     *
     * Latency: ~1ms (stale) / ~5ms (on refresh)
     * Cost: Medium (background invalidations)
     * Use case: Product catalog, config data
     */
    CASUAL("Causal consistency with version tracking"),
    /**
     * Best-effort synchronization via Kafka invalidations.
     * L1 hit → always return (even if stale)
     * Async invalidation convergence in <30s
     *
     * Latency: <1ms (always L1)
     * Cost: Very low
     * Use case: Recommendation feeds, analytics dashboards
     */
    EVENTUAL("Eventual consistency with async convergence"),
    /**
     * Serve stale data while revalidating in background.
     * L1 hit beyond soft TTL → return + async refresh
     * Hard TTL enforced as safety boundary
     *
     * Latency: <1ms (stale data immediately)
     * Cost: Low (background refresh amortized)
     * Use case: Homepage feeds, trending content
     */
    STALE_WHILE_REVALIDATE("Serve stale while revalidating");

    private final String description;

    ConsistencyModel(String description){
        this.description = description;
    }

    public String getDescription() {
        return description;
    }

    /**
     * Determines if this consistency model allows serving stale data.
     */
    public boolean allowState(){
        return this==EVENTUAL || this == STALE_WHILE_REVALIDATE;
    }

    /**
     * Determines if this consistency model requires synchronous validation.
     */
    public boolean requireSyncValidation(){
        return this == STRONG;
    }

}
