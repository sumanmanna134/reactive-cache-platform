package com.offlix.reactive_cache_platform.core;

import com.offlix.reactive_cache_platform.api.CacheEntry;

import java.lang.ref.SoftReference;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;

public class Stripe<K,V>{
    private final Map<K, SoftReference<CacheEntry<K,V>>> map;
    private final int maxSize;

    public Stripe(int maxSize){
        this.maxSize = maxSize;
        this.map = Collections.synchronizedMap(
                new LinkedHashMap<>(16, 0.75f, true)
        );
    }

    public int getMaxSize() {
        return maxSize;
    }

    public Map<K, SoftReference<CacheEntry<K, V>>> getMap() {
        return map;
    }
}
