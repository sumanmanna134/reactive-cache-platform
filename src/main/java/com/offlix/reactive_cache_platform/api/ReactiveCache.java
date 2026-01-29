package com.offlix.reactive_cache_platform.api;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.Map;
import java.util.function.Function;

public interface ReactiveCache<K,V>{
    /**
     * Fetch value with default consistency (EVENTUAL).
     * @return Mono.empty() on cache miss
     */
    Mono<V> get(K key);

    Mono<V> get(K key, ConsistencyModel consistency);



    Flux<CacheEntry<K,V>> getAll(Iterable<K> keys);

    Mono<Void> put(K key, V value);

    Mono<Void> put(K key, V value, Duration ttl);

    Mono<Void> putAll(Map<K,V> entries);

    Mono<Void> invalidate(K key);

    /**
     * Batch invalidation.
     */
    Mono<Void> invalidateAll(Iterable<K> keys);

    Mono<Boolean> exists(K key);

    /**
     * Read-through with loader. Includes stampede protection.
     * If key exists, returns cached value.
     * If key missing, invokes loader, caches result, and returns.
     */
    Mono<V> getOrLoad(K key, Function<K, Mono<V>> loader);

    Mono<Void> clear();

    String name();

    Mono<CacheStats> stats();




}
