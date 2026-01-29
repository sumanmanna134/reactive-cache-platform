package com.offlix.reactive_cache_platform.core;

public interface ExpirableStore {

    void reapExpiredEntries();

    String name();
}
