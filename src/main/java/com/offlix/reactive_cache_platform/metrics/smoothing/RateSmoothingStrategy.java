package com.offlix.reactive_cache_platform.metrics.smoothing;

/**
 * Strategy interface for smoothing request rates
 * across time windows.
 */
public interface RateSmoothingStrategy {
    long smooth(long current, long previous);
}
