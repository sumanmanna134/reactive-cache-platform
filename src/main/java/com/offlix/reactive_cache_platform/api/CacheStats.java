package com.offlix.reactive_cache_platform.api;

import com.offlix.reactive_cache_platform.eviction.EvictionReason;

import java.time.Instant;
import java.util.Map;

public record CacheStats(
        String cacheName,
        long hitCount,
        long missCount,
        long loadSuccessCount,
        long loadFailureCount,
        long evictionCount,
        Map<EvictionReason, Long> evictionsByReason,
        long currentSize,
        long maxSize,
        double hitRatio,
        double averageLoadTimeMillis,
        Instant snapshotTime
) {

    public CacheStats{
        if(hitRatio<0 || hitRatio>1){
            throw new IllegalArgumentException("hitRatio must be between 0 and 1");
        }
    }

    public long totalRequest(){
        return hitCount + missCount;
    }

    public double missRatio(){
        return 1.0 - hitRatio;
    }

    public double loadSuccessRatio(){
        return ratioOf(loadSuccessCount);
    }

    public double loadFailureRatio(){
        return ratioOf(loadFailureCount);
    }

    private double ratioOf(long loadCount){
        long totalLoads = totalLoads();
        return totalLoads == 0 ?0.0 : (double) loadCount/totalLoads * 100;
    }

    private long totalLoads(){
        return loadSuccessCount + loadFailureCount;
    }

    public double utilizationPercentage(){
        return maxSize==0?0.0: (double) currentSize/maxSize * 100;
    }


    @Override
    public String toString() {
       return String.format(
               "{cache: %s, hitRatio: %.2f%%, size: %d/%d (%.1f%%), evictions: %d, avgLoadTime: %.2fms}",
               cacheName, hitRatio * 100, currentSize, maxSize, utilizationPercentage(), evictionCount, averageLoadTimeMillis
       );
    }

    public static Builder builder(){
        return new Builder();
    }



    public static class Builder{
        private String cacheName;
        private long hitCount;
        private long missCount;
        private long loadSuccessCount;
        private long loadFailureCount;
        private long evictionCount;
        private Map<EvictionReason, Long> evictionsByReason = Map.of();
        private long currentSize;
        private long maxSize;
        private double averageLoadTimeMillis;


        public Builder cacheName(String name){
            this.cacheName = cacheName;
            return this;
        }

        public Builder hitCount(long hitCount){
            this.hitCount = hitCount;
            return this;
        }

        public Builder missCount(long missCount){
            this.missCount = missCount;
            return this;
        }

        public Builder loadSuccessCount(long loadSuccessCount){
            this.loadSuccessCount = loadSuccessCount;
            return this;
        }

        public Builder loadFailureCount(long loadFailureCount){
            this.loadFailureCount = loadFailureCount;
            return this;
        }

        public Builder evictionCount(long evictionCount) {
            this.evictionCount = evictionCount;
            return this;
        }

        public Builder evictionsByReason(Map<EvictionReason, Long> evictionsByReason) {
            this.evictionsByReason = evictionsByReason;
            return this;
        }

        public Builder currentSize(long currentSize) {
            this.currentSize = currentSize;
            return this;
        }

        public Builder maxSize(long maxSize) {
            this.maxSize = maxSize;
            return this;
        }

        public Builder averageLoadTimeMillis(double averageLoadTimeMillis) {
            this.averageLoadTimeMillis = averageLoadTimeMillis;
            return this;
        }

        public CacheStats build(){
            long total = hitCount+missCount;
            double hitRatio = total==0?0.0: (double) hitCount/total;
            return new CacheStats(cacheName, hitCount, missCount,
                    loadSuccessCount, loadFailureCount, evictionCount, evictionsByReason,
                    currentSize, maxSize, hitRatio, averageLoadTimeMillis, Instant.now());
        }


    }

}
