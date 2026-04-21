package com.example.executor;

public class DefaultAsyncExecutorFactory implements AsyncExecutorFactory {

    @Override
    public AsyncExecutor create(ExecutorConfig config, HandlerRegistry registry) {
        return new QueuedAsyncExecutor(config, registry);
    }
}
