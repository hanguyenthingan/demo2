package com.example.executor;

import java.util.List;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CopyOnWriteArrayList;

public class HandlerRegistry {

    private final Map<String, List<TaskHandler<? extends Task>>> handlers = new ConcurrentHashMap<>();

    public <T extends Task> void register(String type, TaskHandler<T> handler) {
        handlers.computeIfAbsent(type, k -> new CopyOnWriteArrayList<>()).add(handler);
    }

    public List<TaskHandler<? extends Task>> lookup(String type) {
        return handlers.getOrDefault(type, List.of());
    }
}
