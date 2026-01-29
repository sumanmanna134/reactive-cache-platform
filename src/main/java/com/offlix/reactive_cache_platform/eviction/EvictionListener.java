package com.offlix.reactive_cache_platform.eviction;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.util.EventListener;

@FunctionalInterface
public interface EvictionListener<K,V> {
    static final Logger log = LoggerFactory.getLogger(EvictionListener.class);
    /**
     * Called when an entry is evicted from cache.
     *
     * @param key Evicted key
     * @param value Evicted value (may be null if GC'd)
     * @param reason Why the entry was evicted
     */
    void onEviction(K key, V value, EvictionReason reason);

    static <K,V> EvictionListener<K,V> noop(){
        return (k,v, r)-> {};
    }

    static <K,V> EvictionListener<K,V> compose(EvictionListener<K,V>...listeners){
        return (k,v,r)->{
            for (EvictionListener<K,V> listener: listeners){
                try {
                    listener.onEviction(k,v,r);
                }catch (Exception e){
                    log.info("Exception Occurred: {}", e.getMessage());
                }
            }
        };
    }

}
