package com.offlix.reactive_cache_platform;

import com.offlix.reactive_cache_platform.api.ReactiveCache;
import com.offlix.reactive_cache_platform.api.ReactiveCacheFacade;
import com.offlix.reactive_cache_platform.config.LocalCacheConfig;
import com.offlix.reactive_cache_platform.core.local.ReactiveLocalCache;
import com.offlix.reactive_cache_platform.metrics.SlidingWindowCounter;
import com.offlix.reactive_cache_platform.metrics.smoothing.AverageSmoothingStrategy;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import reactor.core.publisher.Flux;
import reactor.core.scheduler.Schedulers;

import java.time.Duration;
import java.util.Comparator;
import java.util.HashMap;
import java.util.PriorityQueue;
import java.util.Random;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.IntStream;

@SpringBootApplication
public class ReactiveCachePlatformApplication implements CommandLineRunner {

    private static final Logger log = LoggerFactory.getLogger(ReactiveCachePlatformApplication.class);

    public static void main(String[] args) {
		SpringApplication.run(ReactiveCachePlatformApplication.class, args);
	}

    @Override
    public void run(String... args) throws Exception {
        LocalCacheConfig config = LocalCacheConfig.builder()
                .cacheName("TestCache")
                .maxSize(100)
                .defaultTtl(Duration.ofSeconds(10))
                .reaperInterval(Duration.ofSeconds(1))
                .build();

        ReactiveCacheFacade<String, String> cache = new ReactiveCacheFacade<>(new ReactiveLocalCache<>(config));



        IntStream.rangeClosed(1,50)
                        .forEach(i-> cache.put("user:"+i, "User-"+i).block());
        log.info("=== Reading 50 entries (HIT) ===");

        log.info("=== Reading missing entries (MISS) ===");

        // 4️⃣ Read missing keys → MISS
        IntStream.rangeClosed(1, 60)
                .forEach(i -> {
                    String v = cache.get("user:" + i).block();
                    log.debug("Fetched user:{} -> {}", i, v);
                });

        // 5️⃣ Print stats
        cache.stats()
                .doOnNext(stats -> log.info("CACHE STATS: {}", stats))
                .block();


    }



}
