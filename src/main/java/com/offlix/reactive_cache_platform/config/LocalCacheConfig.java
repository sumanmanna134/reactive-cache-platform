package com.offlix.reactive_cache_platform.config;

import com.offlix.reactive_cache_platform.eviction.EvictionListener;

import java.time.Duration;
/**
 * Configuration for local (L1) cache.
 */
public record LocalCacheConfig(
        String cacheName,
        int maxSize,
        Duration defaultTtl,
        Duration reaperInterval,
        EvictionListener<?,?> evictionListener
) {
    public LocalCacheConfig{
        if(cacheName==null || cacheName.isBlank()){
            throw new IllegalArgumentException("cacheName cannot be null or blank");
        }
        if(maxSize<=0){
            throw new IllegalArgumentException("maxSize must be positive");
        }
        if(reaperInterval==null || reaperInterval.isNegative()){
            throw new IllegalArgumentException("reaperInterval must be positive");
        }
    }


    public static Builder builder(){
        return new Builder();
    }
    public static class Builder {
        private String cacheName;
        private int maxSize = 10000;
        private Duration defaultTtl = Duration.ofMinutes(30);
        private Duration reaperInterval = Duration.ofSeconds(10);
        private EvictionListener<?,?> evictionListener = EvictionListener.noop();

        public Builder cacheName(String cacheName){
            this.cacheName = cacheName;
            return this;
        }

        public Builder maxSize(int maxSize){
            this.maxSize = maxSize;
            return this;
        }
        public Builder defaultTtl(Duration defaultTtl){
            this.defaultTtl = defaultTtl;
            return this;
        }
        public Builder reaperInterval(Duration reaperInterval){
            this.reaperInterval = reaperInterval;
            return this;
        }

        public Builder evictionListener(EvictionListener<?,?> evictionListener){
            this.evictionListener = evictionListener;
            return this;
        }

        public LocalCacheConfig build(){
            return new LocalCacheConfig(
                    cacheName, maxSize, defaultTtl, reaperInterval, evictionListener
            );
        }
    }
}
