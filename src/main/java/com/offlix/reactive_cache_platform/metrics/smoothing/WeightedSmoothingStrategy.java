package com.offlix.reactive_cache_platform.metrics.smoothing;

public class WeightedSmoothingStrategy implements RateSmoothingStrategy {
    public final double currentWeight;

    public WeightedSmoothingStrategy(double currentWeight) {
        if(currentWeight<0 || currentWeight>1){
            throw new IllegalArgumentException("Weight must be b/w 0 and 1 ");
        }
        this.currentWeight = currentWeight;
    }


    @Override
    public long smooth(long current, long previous) {
        return (long) (currentWeight * current + (1-currentWeight) * previous);
    }
}
