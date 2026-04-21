package com.example.executor;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.ThreadFactory;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

final class QueuedAsyncExecutor implements AsyncExecutor {

    private static final Logger log = LoggerFactory.getLogger(QueuedAsyncExecutor.class);
    private static final long POLL_INTERVAL_MS = 100L;

    private final ExecutorConfig config;
    private final HandlerRegistry registry;
    private final BlockingQueue<Task> queue;
    private final ExecutorService pool;
    private final Thread dispatcher;
    private volatile boolean running;

    QueuedAsyncExecutor(ExecutorConfig config, HandlerRegistry registry) {
        this.config = config;
        this.registry = registry;
        this.queue = new ArrayBlockingQueue<>(config.queueCapacity());
        this.pool = Executors.newFixedThreadPool(
                config.poolSize(),
                workerThreadFactory(config.threadNamePrefix()));
        this.dispatcher = new Thread(this::dispatchLoop,
                config.threadNamePrefix() + "-dispatcher");
        this.dispatcher.setDaemon(true);
    }

    @Override
    public synchronized void start() {
        if (running) {
            return;
        }
        running = true;
        dispatcher.start();
        log.info("async executor started (poolSize={}, queueCapacity={})",
                config.poolSize(), config.queueCapacity());
    }

    @Override
    public boolean submit(Task task) {
        if (!running) {
            throw new IllegalStateException("executor is not running");
        }
        return queue.offer(task);
    }

    @Override
    public void shutdown() {
        running = false;
    }

    @Override
    public boolean awaitTermination(Duration timeout) throws InterruptedException {
        long deadlineNanos = System.nanoTime() + timeout.toNanos();
        dispatcher.join(Math.max(1L, timeout.toMillis()));
        if (dispatcher.isAlive()) {
            dispatcher.interrupt();
        }
        pool.shutdown();
        long remaining = deadlineNanos - System.nanoTime();
        if (remaining <= 0) {
            pool.shutdownNow();
            return false;
        }
        return pool.awaitTermination(remaining, TimeUnit.NANOSECONDS)
                && !dispatcher.isAlive();
    }

    private void dispatchLoop() {
        while (running || !queue.isEmpty()) {
            try {
                Task task = queue.poll(POLL_INTERVAL_MS, TimeUnit.MILLISECONDS);
                if (task == null) {
                    continue;
                }
                dispatch(task);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        log.debug("dispatcher exiting");
    }

    private void dispatch(Task task) {
        List<TaskHandler<? extends Task>> handlers = registry.lookup(task.type());
        if (handlers.isEmpty()) {
            log.warn("no handler registered for task type '{}'", task.type());
            return;
        }
        for (TaskHandler<? extends Task> handler : handlers) {
            try {
                pool.submit(() -> invoke(handler, task));
            } catch (RuntimeException e) {
                log.error("failed to submit handler for task type '{}'", task.type(), e);
            }
        }
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private void invoke(TaskHandler handler, Task task) {
        try {
            handler.handle(task);
        } catch (Exception e) {
            log.error("handler failed for task type '{}'", task.type(), e);
        }
    }

    private static ThreadFactory workerThreadFactory(String prefix) {
        AtomicInteger idx = new AtomicInteger();
        return r -> {
            Thread t = new Thread(r, prefix + "-worker-" + idx.getAndIncrement());
            t.setDaemon(true);
            return t;
        };
    }
}
