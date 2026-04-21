package com.example.executor;

@FunctionalInterface
public interface TaskHandler<T extends Task> {
    void handle(T task) throws Exception;
}
