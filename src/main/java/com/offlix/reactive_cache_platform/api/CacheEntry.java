package com.offlix.reactive_cache_platform.api;

import com.offlix.reactive_cache_platform.eviction.EvictionReason;

import java.time.Duration;
import java.time.Instant;
import java.util.Objects;

public record CacheEntry<K,V>(K key, V value, Instant writtenAt, Instant expiresAt, long version, String writerId, EvictionReason reason) {
    public CacheEntry{
        Objects.requireNonNull(key, "key cannot be null");
        Objects.requireNonNull(writtenAt, "writtenAt cannot be null");
        Objects.requireNonNull(expiresAt, "expiresAt cannot be null");
    }

    public boolean isExpired(){
        return Instant.now().isAfter(expiresAt);
    }

    public boolean isStale(Duration staleTolerance){
        return writtenAt.plus(staleTolerance).isBefore(Instant.now());
    }

    public long ageMillis(){
        return Duration.between(writtenAt, Instant.now()).toMillis();
    }

    public long getRemainingTTLMillis(){
        long remaining = Duration.between(expiresAt, Instant.now()).toMillis();
        return Math.max(0, remaining);
    }

    public boolean isNewerThan(CacheEntry<K,V> other){
        if(other==null) return true;
        return this.version>other.version;
    }

    public CacheEntry<K,V> withIncrementedVersion(){
        return new CacheEntry<>(key, value, writtenAt, expiresAt, version+1, writerId, reason);
    }

    public CacheEntry<K,V> withExtendedTTL(Duration extension){
        return new CacheEntry<>(key, value, writtenAt, expiresAt.plus(extension), version, writerId, reason);
    }

    public static <K,V> CacheEntry<K,V> of(K key, V value, Duration ttl){
        return of(key, value, ttl, 0L, null);
    }

    public static<K,V> CacheEntry<K,V> of(K key, V value, Duration ttl, long version, String writerId){
        Instant now = Instant.now();
        return new CacheEntry<>(key, value, now, now.plus(ttl), version, writerId, null);
    }

}
