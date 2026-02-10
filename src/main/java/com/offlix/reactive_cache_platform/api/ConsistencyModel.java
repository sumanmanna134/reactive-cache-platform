package com.offlix.reactive_cache_platform.api;

/**
 * Explicit consistency models for cache operations.
 * Each model defines latency/cost/freshness trade-offs.
 */
public enum ConsistencyModel {

    /**
     * <p><b>Strong Consistency:</b> Guarantees read-your-writes within the same JVM instance.</p>
     * <ul>
     * <li><b>Mechanism:</b> L1 hit returns immediately; L1 miss syncs with L2 before returning.</li>
     * <li><b>Latency:</b> ~1ms (L1) / ~5ms (L2)</li>
     * </ul>
     * <p><b>Example:</b> Use for <i>User Permissions</i> or <i>Bank Balances</i>. If a user upgrades to 'Premium',
     * the very next request must see that change to avoid access errors.</p>
     */
    STRONG("Strong consistency with read-your-writes guarantee"),
    /**
     * <p><b>Causal Consistency:</b> Ensures related events appear in order, even if lagging by &lt;10s.</p>
     * <ul>
     * <li><b>Mechanism:</b> L1 hit with version check. Background refresh on version mismatch.</li>
     * <li><b>Latency:</b> ~1ms (stale) / ~5ms (on refresh)</li>
     * </ul>
     * <p><b>Example:</b> Use for <i>Comment Threads</i>. You shouldn't see a "Reply" (Effect) before
     * the "Original Post" (Cause), even if the whole thread is a few seconds behind the master DB.</p>
     */
    CASUAL("Causal consistency with version tracking"),
    /**
     * <p><b>Eventual Consistency:</b> Best-effort synchronization via Kafka/Pub-Sub invalidations.</p>
     * <ul>
     * <li><b>Mechanism:</b> Always returns L1 hit immediately. Convergence usually in &lt;30s.</li>
     * <li><b>Latency:</b> &lt;1ms (Always L1)</li>
     * </ul>
     * <p><b>Example:</b> Use for <i>Social Media "Likes" Count</i> or <i>View Counters</i>. It doesn't matter
     * if one user sees 1,000 likes and another sees 1,005; they will both see the same number eventually.</p>
     */
    EVENTUAL("Eventual consistency with async convergence"),
    /**
     * <p><b>Stale-While-Revalidate:</b> Serves cached data while updating the source in the background.</p>
     * <ul>
     * <li><b>Mechanism:</b> Returns stale L1 data immediately if beyond soft TTL, then triggers async refresh.</li>
     * <li><b>Latency:</b> &lt;1ms</li>
     * </ul>
     * <p><b>Example:</b> Use for <i>Homepage Trending Products</i>. Users get a fast-loading page with
     * "last-known" trending items, while the system quietly fetches the latest list for the next visitor.</p>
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
     * <p>Checks if this model requires a blocking call to L2/Source to ensure data integrity.</p>
     * @return {@code true} if the request must wait for validation.
     */
    public boolean requireSyncValidation(){
        return this == STRONG;
    }

}
