package com.offlix.reactive_cache_platform.api;

import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;

import java.time.Duration;
import java.util.Map;
import java.util.function.Function;

public class ReactiveCacheFacade<K,V> {
    private final ReactiveCache<K,V> cache;
    private final ConsistencyModel defaultConsistencyModel;


    public ReactiveCacheFacade(ReactiveCache<K, V> reactiveCache, ConsistencyModel defaultConsistencyModel) {
        this.cache = reactiveCache;
        this.defaultConsistencyModel = defaultConsistencyModel;
    }

    public ReactiveCacheFacade(ReactiveCache<K, V> reactiveCache) {
        this.cache = reactiveCache;
        this.defaultConsistencyModel = ConsistencyModel.EVENTUAL;
    }

    public Mono<V> get(K key){
        return cache.get(key);
    }

    public Mono<V> getWithConsistency(K key, ConsistencyModel model){
        return cache.get(key, defaultConsistencyModel);
    }

    public Mono<Void> put(K key, V value){
        return cache.put(key, value);
    }

    public Mono<Void> putWithTTL(K key, V value, Duration ttl){
        return cache.put(key, value, ttl);
    }

    public Mono<V> getOrCompute(K key, Function<K, Mono<V>> compute){
        return cache.getOrLoad(key, compute);
    }
    public Flux<V> getAll(Iterable<K> keys){
        return cache.getAll(keys).map(CacheEntry::value);
    }

    public Mono<Void> putAll(Map<K,V> entries){
        return cache.putAll(entries);
    }

    public Mono<Boolean> exists(K key){
        return cache.exists(key);
    }

    public Mono<CacheStats> stats(){
        return cache.stats();
    }

    public Mono<Void> clear(){
        return cache.clear();
    }

    public Mono<Void> invalidate(K key){
        return cache.invalidate(key);
    }

    public String name(){
        return cache.name();
    }
}
