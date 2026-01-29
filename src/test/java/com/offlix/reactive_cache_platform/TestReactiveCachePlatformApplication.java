package com.offlix.reactive_cache_platform;

import org.springframework.boot.SpringApplication;

public class TestReactiveCachePlatformApplication {

	public static void main(String[] args) {
		SpringApplication.from(ReactiveCachePlatformApplication::main).with(TestcontainersConfiguration.class).run(args);
	}

}
