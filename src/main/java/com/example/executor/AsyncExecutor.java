package com.example.executor;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;

public interface AsyncExecutor {

    void start();

    boolean submit(Task task);

    CompletableFuture<Void> submitAwaitable(Task task);

    void shutdown();

    boolean awaitTermination(Duration timeout);
}
