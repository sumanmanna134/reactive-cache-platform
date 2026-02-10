package com.offlix.reactive_cache_platform.core.local;

import com.offlix.reactive_cache_platform.core.ExpirableStore;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.scheduler.Schedulers;

import java.time.Duration;

public class TTLReaper<K,V>{
    private static final Logger log = LoggerFactory.getLogger(TTLReaper.class);

    private final Duration interval;
    private  Disposable subscription;
    private final ExpirableStore store;

    public TTLReaper(ExpirableStore store, Duration interval){
        this.interval = interval;
        this.store = store;
    }

    public synchronized void start(){
        if(isRunning()){
            log.warn("TTL reaper already running for cache: {}", store.name());
        }

        subscription = Flux.interval(interval, Schedulers.newSingle("ttl-reaper-" + store.name()))
                .doOnNext(tick -> doCleanUp()).subscribe();

        log.info("Started TTL reaper for store: {} (interval={})",
                store.name(), interval);
    }

    private void doCleanUp(){
        try{
            store.reapExpiredEntries();
            log.debug("TTL reaper cycle completed for store: {}", store.name());

        }catch (Exception e){
            log.error("TTL reaper failed for store: {}", store.name(), e);
        }
    }

    public synchronized void stop(){
        if(subscription!=null){
            subscription.dispose();
            subscription=null;
            log.info("Stopped TTL reaper for store: {}", store.name());
        }
    }

    public boolean isRunning(){
        return subscription!=null && !subscription.isDisposed();
    }




}
