package com.offlix.reactive_cache_platform.exception;

import com.offlix.reactive_cache_platform.eviction.EvictionReason;

public class CacheException extends RuntimeException{
    public CacheException(String message){
        super(message);
    }
    public CacheException(String message, Throwable cause) {
        super(message, cause);
    }

}
