package com.example.executor;

import java.time.Duration;

public record ExecutorConfig(
        int poolSize,
        int queueCapacity,
        String threadNamePrefix,
        Duration shutdownTimeout) {

    public static ExecutorConfig defaults() {
        return new ExecutorConfig(
                Runtime.getRuntime().availableProcessors(),
                1024,
                "async-executor",
                Duration.ofSeconds(10));
    }
}
