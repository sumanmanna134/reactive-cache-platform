package com.offlix.reactive_cache_platform.metrics;

import com.offlix.reactive_cache_platform.metrics.smoothing.AverageSmoothingStrategy;
import com.offlix.reactive_cache_platform.metrics.smoothing.RateSmoothingStrategy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.scheduler.Schedulers;

import java.time.Duration;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.LongAdder;
import java.util.function.Consumer;

public class SlidingWindowCounter<K> {
    private static final Logger log = LoggerFactory.getLogger(SlidingWindowCounter.class);
    private final ConcurrentHashMap<K, LongAdder> currentWindow = new ConcurrentHashMap<>();
    private final ConcurrentHashMap<K, LongAdder> previousWindow = new ConcurrentHashMap<>();

    private final Duration windowDuration;
    private Disposable windowRotation;

    private final long hotKeyThreshold;
    private final Consumer<K> hotKeyListener;

    private final RateSmoothingStrategy rateSmoothingStrategy;


    public SlidingWindowCounter(Duration windowDuration, RateSmoothingStrategy smoothingStrategy){
        this.windowDuration = windowDuration;
        this.rateSmoothingStrategy = smoothingStrategy;
        this.hotKeyListener = this::defaultConsumerLog;
        this.hotKeyThreshold = 500;

    }

    public SlidingWindowCounter(Duration windowDuration, RateSmoothingStrategy smoothingStrategy, long hotKeyThreshold){
        this.windowDuration = windowDuration;
        this.rateSmoothingStrategy = smoothingStrategy;
        this.hotKeyThreshold = hotKeyThreshold;
        this.hotKeyListener = key-> defaultConsumerLog(key);
    }

    public SlidingWindowCounter(Duration windowDuration, RateSmoothingStrategy smoothingStrategy, long hotKeyThreshold, Consumer<K> hotKeyListener){
        this.windowDuration = windowDuration;
        this.rateSmoothingStrategy = smoothingStrategy;
        this.hotKeyThreshold = hotKeyThreshold;
        this.hotKeyListener = hotKeyListener;
    }

    public SlidingWindowCounter(Duration windowDuration){
        this.windowDuration = windowDuration;
        this.rateSmoothingStrategy = new AverageSmoothingStrategy();
        this.hotKeyListener = this::defaultConsumerLog;
        this.hotKeyThreshold = 500;
    }




    public void start(){
        if(isRunning()){
            return;
        }
        windowRotation = Flux.interval(windowDuration, Schedulers.single())
                .subscribe(tick-> rotateWindow());
    }

    public void stop(){
        if(isRunning()){
            windowRotation.dispose();
        }
    }

    public void increment(K key){
        currentWindow.computeIfAbsent(key, k -> new LongAdder()).increment();

    }

    public long getRate(K key){
        LongAdder current = currentWindow.get(key);
        LongAdder previous = previousWindow.get(key);
        long currentCount = current!=null?current.sum():0;
        long previousCount = previous!=null?previous.sum():0;
        long smooth = rateSmoothingStrategy.smooth(currentCount, previousCount);
        log.info("Smooth: {}", smooth);
        return smooth;
    }

    public void reset(K key){
        currentWindow.remove(key);
        previousWindow.remove(key);
    }

    public void clear(){
        currentWindow.clear();
        previousWindow.clear();
    }

    private boolean isRunning(){
        return windowRotation !=null && !windowRotation.isDisposed();
    }

    private void rotateWindow(){
        previousWindow.clear();
        previousWindow.putAll(currentWindow);
        currentWindow.clear();
    }

    private void defaultConsumerLog(K key){
        log.info("🔥 Hot key: {}" ,key);
    }
}
