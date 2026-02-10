package com.offlix.reactive_cache_platform.metrics;

import com.offlix.reactive_cache_platform.metrics.smoothing.CurrentOnlySmoothingStrategy;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import static org.assertj.core.api.Assertions.*;


import java.time.Duration;

public class SlidingWindowCounterTest {
    private SlidingWindowCounter<String> counter;


    @AfterEach
    void tearDown(){
        if(counter!=null){
            counter.stop();
        }
    }

    @Test
    void shouldIncrementAndReturnRate(){
        counter = new SlidingWindowCounter<>(Duration.ofSeconds(1));

        counter.increment("user:1");
        counter.increment("user:1");

        long rate = counter.getRate("user:1");

        counter.start();

        assertThat(rate).isEqualTo(1L);
    }

    @Test
    void shouldIncrementAndReturnRateWithCurrentOnlySmoothing(){
        counter = new SlidingWindowCounter<>(Duration.ofSeconds(1), new CurrentOnlySmoothingStrategy());
        counter.increment("user:1");
        counter.increment("user:2");

        long rate = counter.getRate("user:1");
        counter.start();

        assertThat(rate).isEqualTo(1L);
    }

}
