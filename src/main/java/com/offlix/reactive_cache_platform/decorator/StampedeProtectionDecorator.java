package com.offlix.reactive_cache_platform.decorator;

import com.offlix.reactive_cache_platform.api.CacheEntry;
import com.offlix.reactive_cache_platform.api.CacheStats;
import com.offlix.reactive_cache_platform.api.ConsistencyModel;
import com.offlix.reactive_cache_platform.api.ReactiveCache;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.publisher.Sinks;

import java.time.Duration;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.Function;

public class StampedeProtectionDecorator<K,V> implements ReactiveCache<K,V> {
    private final static Logger log = LoggerFactory.getLogger(StampedeProtectionDecorator.class);

    private final ReactiveCache<K,V> delegate;
    private final ConcurrentHashMap<K, Sinks.One<V>> inFlightLoads = new ConcurrentHashMap<>();
    private long coalesced = 0;
    public StampedeProtectionDecorator(ReactiveCache<K,V> delegate){
        this.delegate = delegate;
    }
    /**
     * Fetch value with default consistency (EVENTUAL).
     *
     * @param key
     * @return Mono.empty() on cache miss
     */
    @Override
    public Mono<V> get(K key) {
        return delegate.get(key);
    }

    @Override
    public Mono<V> get(K key, ConsistencyModel consistency) {
        return delegate.get(key, consistency);
    }

    @Override
    public Flux<CacheEntry<K, V>> getAll(Iterable<K> keys) {
        return delegate.getAll(keys);
    }

    @Override
    public Mono<Void> put(K key, V value) {
        return delegate.put(key, value);
    }

    @Override
    public Mono<Void> put(K key, V value, Duration ttl) {
        return delegate.put(key, value, ttl);
    }

    @Override
    public Mono<Void> putAll(Map<K, V> entries) {
        return delegate.putAll(entries);
    }

    @Override
    public Mono<Void> invalidate(K key) {
        return delegate.invalidate(key);
    }

    /**
     * Batch invalidation.
     *
     * @param keys
     */
    @Override
    public Mono<Void> invalidateAll(Iterable<K> keys) {
        return delegate.invalidateAll(keys);
    }

    @Override
    public Mono<Boolean> exists(K key) {
        return delegate.exists(key);
    }

    /**
     * Core stampede protection logic.
     * Single-flight pattern: only one request loads, others wait.
     */
    @Override
    public Mono<V> getOrLoad(K key, Function<K, Mono<V>> loader) {
        return Mono.defer(()->{
            //is Someone already loading this key ? if yes we wait, no made any op
            Sinks.One<V> existingSink = inFlightLoads.get(key);
            if(existingSink!=null){
                coalesced++;
                log.debug("Coalescing request for key: {} (total coalesced: {})",
                        key, coalesced);
                return existingSink.asMono();
            }

            //create a new sink for others to wait
            Sinks.One<V> newSink = Sinks.one();

            Sinks.One<V> raceSink = inFlightLoads.putIfAbsent(key, newSink);
            //raceSink ==0 won // some else own
            if(raceSink!=null){
                //lost the race - wait on winners sink
                coalesced++;
                return raceSink.asMono();
            }

            return delegate.get(key)
                    .switchIfEmpty(loader.apply(key).flatMap(v -> delegate.put(key, v).thenReturn(v)))
                    .doOnSuccess(value->{
                        newSink.tryEmitValue(value);
                        log.debug("Load completed for key: {}", key);
                    })
                    .doOnError(error->{
                        newSink.tryEmitError(error);
                        log.error("Load failed for key: {}", key, error);
                    })
                    .doFinally(sig -> {
                        inFlightLoads.remove(key);
                        log.debug("Removed in-flight tracker for key: {}", key);
                    });


        });
    }

    @Override
    public Mono<Void> clear() {
        return delegate.clear();
    }

    @Override
    public String name() {
        return delegate.name();
    }

    @Override
    public Mono<CacheStats> stats() {
        return delegate.stats();
    }

    public long getCoalescedCount(){
        return coalesced;
    }

    public int getInFlightCount(){
        return inFlightLoads.size();
    }
}
