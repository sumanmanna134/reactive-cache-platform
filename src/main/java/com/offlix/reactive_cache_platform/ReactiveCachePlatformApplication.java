package com.offlix.reactive_cache_platform;

import com.offlix.reactive_cache_platform.api.ReactiveCache;
import com.offlix.reactive_cache_platform.config.LocalCacheConfig;
import com.offlix.reactive_cache_platform.core.ReactiveLocalCache;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.boot.CommandLineRunner;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import reactor.core.Disposable;
import reactor.core.publisher.Flux;
import reactor.core.publisher.Mono;
import reactor.core.scheduler.Schedulers;

import java.time.Duration;
import java.util.List;
import java.util.Set;
import java.util.Stack;
import java.util.concurrent.CompletableFuture;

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

        ReactiveCache<String, String> cache = new ReactiveLocalCache<>(config);
        log.info("--- Starting Put ---");
        cache.put("user:1", "Alice").block(); // block() waits for the result

        log.info("--- Starting Get ---");
        String value = cache.get("user:1").block();
        log.info("Retrieved value: {}", value);

        cache.clear().subscribe();


//        // 4. Test LRU Eviction (assuming maxSize=2 for this test)
//        cache.put("a", "1").block();
//        cache.put("b", "2").block();
//        cache.put("c", "3").block(); // This should trigger eviction of 'a'
//
//        Boolean exists = cache.exists("a").block();
//        System.out.println("Does 'a' still exist? " + exists);







    }
}
