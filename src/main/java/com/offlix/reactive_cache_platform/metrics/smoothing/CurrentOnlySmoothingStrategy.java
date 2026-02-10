package com.offlix.reactive_cache_platform.metrics.smoothing;

public class CurrentOnlySmoothingStrategy implements RateSmoothingStrategy{
    @Override
    public long smooth(long current, long previous) {
        return current;
    }
}
