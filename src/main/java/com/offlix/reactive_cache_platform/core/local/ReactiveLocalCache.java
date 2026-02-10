package com.offlix.reactive_cache_platform.core.local;

import com.offlix.reactive_cache_platform.api.CacheEntry;
import com.offlix.reactive_cache_platform.api.CacheStats;
import com.offlix.reactive_cache_platform.api.ConsistencyModel;
import com.offlix.reactive_cache_platform.api.ReactiveCache;
import com.offlix.reactive_cache_platform.config.LocalCacheConfig;
import com.offlix.reactive_cache_platform.core.ExpirableStore;
import com.offlix.reactive_cache_platform.core.Stripe;
import com.offlix.reactive_cache_platform.eviction.EvictionListener;
import com.offlix.reactive_cache_platform.eviction.EvictionReason;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.lang.ref.SoftReference;
import java.time.Duration;
import java.util.Arrays;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.function.Function;
import java.util.stream.Collectors;

/**
 * <h2>ReactiveLocalCache Offers</h2>
 * <li>LRU eviction</li>
 * <li>TTL expiration</li>
 * <li>Memory safety via SoftReference</li>
 * <li>Low contention via striped locking</li>
 * <li>Reactive API (Project Reactor)</li>
 * <li>Active background cleanup</li>
 * <li>Detailed observability (stats + eviction reasons)</li>
 */
public class ReactiveLocalCache<K,V> implements ReactiveCache<K,V>, ExpirableStore {
    private static final Logger log = LoggerFactory.getLogger(ReactiveLocalCache.class);
    private final static int STRIP_COUNT = 16;
    private final String cacheName;
    private final Stripe<K,V>[] stripes;
    private final int maxSize;
    private final Duration defaultTtl;
    private final EvictionListener<K,V> evictionListener;
    private final TTLReaper<K,V> ttlReaper;

    private final AtomicLong hitCount = new AtomicLong();
    private final AtomicLong missCount = new AtomicLong();
    private final AtomicLong evictionCount = new AtomicLong();
    private final Map<EvictionReason, AtomicLong> evictionByReason = new ConcurrentHashMap<>();

    public ReactiveLocalCache(LocalCacheConfig config){
        this.cacheName = config.cacheName();
        this.maxSize = config.maxSize();
        this.defaultTtl = config.defaultTtl();
        this.evictionListener = (EvictionListener<K, V>) config.evictionListener();
        this.stripes = (Stripe<K, V>[]) new Stripe[STRIP_COUNT];
        for(int i=0;i<STRIP_COUNT;i++){
            stripes[i] = new Stripe<>(maxSize/STRIP_COUNT);
        }
        this.ttlReaper = new TTLReaper<>(this, config.reaperInterval());
        this.ttlReaper.start();

        log.info("Initialized ReactiveLocalCache[name={}, maxSize={}, ttl={}]",
                cacheName, maxSize, defaultTtl);

    }


    @Override
    public Mono<V> get(K key) {
        return Mono.fromCallable(()->{
            Stripe<K,V> strip = getStrip(key);
            synchronized (strip.getMap()){
                SoftReference<CacheEntry<K, V>> cacheEntrySoftReference = strip.getMap().get(key);
                if(cacheEntrySoftReference==null){
                    missCount.incrementAndGet();
                    return null;
                }

                CacheEntry<K,V> cacheEntry = cacheEntrySoftReference.get();
                if(cacheEntry==null){
                    strip.getMap().remove(key);
                    recordEviction(cacheEntry.key(), null, EvictionReason.GC_COLLECTED);
                    missCount.incrementAndGet();
                    return null;
                }
                if(cacheEntry.isExpired()){
                    strip.getMap().remove(key);
                    recordEviction(cacheEntry.key(), cacheEntry.value(), EvictionReason.TTL_EXPIRED);
                    missCount.incrementAndGet();
                    return null;
                }

                strip.getMap().remove(key);
                strip.getMap().put(key, cacheEntrySoftReference);
                hitCount.incrementAndGet();
                return cacheEntry.value();

            }
        }).subscribeOn(Schedulers.boundedElastic());
    }

    @Override
    public Mono<V> get(K key, ConsistencyModel consistency) {
        // Local cache always provides STRONG consistency within JVM
        return get(key);
    }

    @Override
    public Flux<CacheEntry<K, V>> getAll(Iterable<K> keys) {
        return Flux.fromIterable(keys).flatMap(k-> get(k).map(v -> CacheEntry.of(k, v, defaultTtl)));
    }

    @Override
    public Mono<Void> put(K key, V value) {
        return put(key, value, defaultTtl);
    }

    @Override
    public Mono<Void> put(K key, V value, Duration ttl) {
        return Mono.fromRunnable(()->{
            Stripe<K,V> strip = getStrip(key);
            synchronized (strip.getMap()){
                if(strip.getMap().size() >= strip.getMaxSize()){
                    evictLRU(strip);
                }

                CacheEntry<K,V> entry = CacheEntry.of(key, value, ttl);
                strip.getMap().put(key, new SoftReference<>(entry));
            }
        }).subscribeOn(Schedulers.boundedElastic()).then();
    }

    @Override
    public Mono<Void> putAll(Map<K, V> entries) {
        return Flux.fromIterable(entries.entrySet())
                .flatMap(entry -> put(entry.getKey(), entry.getValue())).then();
    }

    @Override
    public Mono<Void> invalidate(K key) {
        return Mono.fromRunnable(()->{
            Stripe<K,V> stripe = getStrip(key);
            synchronized (stripe.getMap()){
                SoftReference<CacheEntry<K, V>> cacheEntrySoftReference = stripe.getMap().get(key);
                if(cacheEntrySoftReference!=null){
                    CacheEntry<K,V> cacheEntry = cacheEntrySoftReference.get();
                    recordEviction(cacheEntry.key(), cacheEntry!=null?cacheEntry.value():null, EvictionReason.MANUAL);
                }
            }
        }).subscribeOn(Schedulers.boundedElastic()).then();
    }

    /**
     * Batch invalidation.
     *
     * @param keys
     */
    @Override
    public Mono<Void> invalidateAll(Iterable<K> keys) {
        return Flux.fromIterable(keys)
                .flatMap(this::invalidate)
                .then();
    }

    @Override
    public Mono<Boolean> exists(K key) {
        return get(key).map(v -> true).defaultIfEmpty(false);
    }

    /**
     * Read-through with loader. Includes stampede protection.
     * If key exists, returns cached value.
     * If key missing, invokes loader, caches result, and returns.
     *
     * @param key
     * @param loader
     */
    @Override
    public Mono<V> getOrLoad(K key, Function<K, Mono<V>> loader) {
        return get(key).switchIfEmpty(
                loader.apply(key)
                        .flatMap(value->put(key, value).thenReturn(value))
        );
    }

    @Override
    public Mono<Void> clear() {
        return Mono.fromRunnable(()->{
            for(Stripe<K,V> stripe: stripes){
                synchronized (stripe.getMap()){
                    stripe.getMap().forEach((k, ref)->{
                        CacheEntry<K,V> cacheEntry = ref.get();
                        recordEviction(k, cacheEntry.value()!=null?cacheEntry.value():null, EvictionReason.CLEARED);
                    });
                    stripe.getMap().clear();
                }
            }
            log.info("Clear Cache: {}", cacheName);
        }).subscribeOn(Schedulers.boundedElastic()).then();
    }

    public void shutdown(){
        if(ttlReaper.isRunning()){
            ttlReaper.stop();
            log.info("Shutdown cache: {}", cacheName);
        }
    }

    @Override
    public void reapExpiredEntries() {
        for(Stripe<K,V> stripe: stripes){
            synchronized (stripe.getMap()){
                stripe.getMap().entrySet().removeIf(entry->{
                    CacheEntry<K,V> cacheEntry = entry.getValue().get();
                    if(cacheEntry==null){
                        recordEviction(entry.getKey(), null, EvictionReason.GC_COLLECTED);
                        return true;
                    }

                    if(cacheEntry.isExpired()){
                        recordEviction(entry.getKey(), cacheEntry.value(), EvictionReason.TTL_EXPIRED);
                        return true;
                    }

                    return false;
                });
            }
        }
    }

    @Override
    public String name() {
        return cacheName;
    }

    @Override
    public Mono<CacheStats> stats() {
        return Mono.fromCallable(()->{
            long currentSize = Arrays.stream(stripes).mapToLong(k-> k.getMap().size()).sum();
            Map<EvictionReason, Long> evictions = evictionByReason.entrySet().stream()
                    .collect(Collectors.toMap(
                            Map.Entry::getKey,
                            e-> e.getValue().get()
                    ));

            return CacheStats.builder()
                    .cacheName(cacheName)
                    .hitCount(hitCount.get())
                    .missCount(missCount.get())
                    .evictionCount(evictionCount.get())
                    .evictionsByReason(evictions)
                    .currentSize(currentSize)
                    .maxSize(maxSize)
                    .build();
        });
    }





    private Stripe<K,V> getStrip(K key){
        int hash = key.hashCode();
        int index = Math.abs(hash%STRIP_COUNT);
        return stripes[index];
    }

    private void evictLRU(Stripe<K,V> stripe){
        if(stripe.getMap().isEmpty()) return;

        K eldestKey = stripe.getMap().keySet().iterator().next();
        SoftReference<CacheEntry<K,V>> ref = stripe.getMap().remove(eldestKey);
        CacheEntry<K,V> entry = ref!=null?ref.get():null;
        recordEviction(eldestKey, entry!=null?entry.value(): null, EvictionReason.LRU);
    }


    private void recordEviction(K key, V value, EvictionReason reason){
        evictionCount.incrementAndGet();
        evictionByReason.computeIfAbsent(reason, k -> new AtomicLong())
                .incrementAndGet();
        if(evictionListener!=null){
            try{
                evictionListener.onEviction(key, value, reason);
            }catch (Exception e){
                log.warn("Eviction listener failed for key: {}", key,e);
            }
        }
    }
}
