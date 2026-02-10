package com.offlix.reactive_cache_platform.metrics.smoothing;

public class AverageSmoothingStrategy implements RateSmoothingStrategy{
    @Override
    public long smooth(long current, long previous) {
        return (current+previous)/2;
    }
}
