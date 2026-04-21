package com.example.executor;

public interface AsyncExecutorFactory {

    AsyncExecutor create(ExecutorConfig config, HandlerRegistry registry);
}
