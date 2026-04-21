package com.example.executor;

import java.time.Duration;

public interface AsyncExecutor {

    void start();

    boolean submit(Task task);

    void shutdown();

    boolean awaitTermination(Duration timeout) throws InterruptedException;
}
