package com.example.executor;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.RejectedExecutionException;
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
    private final BlockingQueue<Envelope> queue;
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
            log.warn("submit rejected: executor is not running");
            return false;
        }
        return queue.offer(new Envelope(task, null));
    }

    @Override
    public CompletableFuture<Void> submitAwaitable(Task task) {
        CompletableFuture<Void> completion = new CompletableFuture<>();
        if (!running) {
            completion.completeExceptionally(new IllegalStateException("executor is not running"));
            return completion;
        }
        if (!queue.offer(new Envelope(task, completion))) {
            completion.completeExceptionally(new RejectedExecutionException(
                    "queue is full (capacity=" + config.queueCapacity() + ")"));
        }
        return completion;
    }

    @Override
    public void shutdown() {
        running = false;
    }

    @Override
    public boolean awaitTermination(Duration timeout) {
        long deadlineNanos = System.nanoTime() + timeout.toNanos();
        try {
            dispatcher.join(Math.max(1L, timeout.toMillis()));
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
        if (dispatcher.isAlive()) {
            dispatcher.interrupt();
        }
        pool.shutdown();
        long remaining = deadlineNanos - System.nanoTime();
        if (remaining <= 0) {
            pool.shutdownNow();
            return false;
        }
        try {
            return pool.awaitTermination(remaining, TimeUnit.NANOSECONDS)
                    && !dispatcher.isAlive();
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            return false;
        }
    }

    private void dispatchLoop() {
        while (running || !queue.isEmpty()) {
            try {
                Envelope env = queue.poll(POLL_INTERVAL_MS, TimeUnit.MILLISECONDS);
                if (env == null) {
                    continue;
                }
                dispatch(env);
            } catch (InterruptedException e) {
                Thread.currentThread().interrupt();
                break;
            }
        }
        log.debug("dispatcher exiting");
    }

    private void dispatch(Envelope env) {
        Task task = env.task();
        CompletableFuture<Void> completion = env.completion();
        List<TaskHandler<? extends Task>> handlers = registry.lookup(task.type());

        if (handlers.isEmpty()) {
            log.warn("no handler registered for task type '{}'", task.type());
            if (completion != null) {
                completion.complete(null);
            }
            return;
        }

        List<CompletableFuture<Void>> futures = new ArrayList<>(handlers.size());
        for (TaskHandler<? extends Task> handler : handlers) {
            futures.add(runHandler(handler, task));
        }

        if (completion != null) {
            CompletableFuture.allOf(futures.toArray(CompletableFuture[]::new))
                    .whenComplete((v, ex) -> {
                        if (ex != null) {
                            completion.completeExceptionally(unwrap(ex));
                        } else {
                            completion.complete(null);
                        }
                    });
        } else {
            for (CompletableFuture<Void> f : futures) {
                f.exceptionally(ex -> {
                    log.error("handler failed for task type '{}'", task.type(), unwrap(ex));
                    return null;
                });
            }
        }
    }

    private CompletableFuture<Void> runHandler(TaskHandler<? extends Task> handler, Task task) {
        try {
            return CompletableFuture.runAsync(() -> invoke(handler, task), pool);
        } catch (RejectedExecutionException e) {
            CompletableFuture<Void> failed = new CompletableFuture<>();
            failed.completeExceptionally(e);
            return failed;
        }
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    private void invoke(TaskHandler handler, Task task) {
        try {
            handler.handle(task);
        } catch (Exception e) {
            throw new CompletionException(e);
        }
    }

    private static Throwable unwrap(Throwable t) {
        return (t instanceof CompletionException && t.getCause() != null) ? t.getCause() : t;
    }

    private static ThreadFactory workerThreadFactory(String prefix) {
        AtomicInteger idx = new AtomicInteger();
        return r -> {
            Thread t = new Thread(r, prefix + "-worker-" + idx.getAndIncrement());
            t.setDaemon(true);
            return t;
        };
    }

    private record Envelope(Task task, CompletableFuture<Void> completion) {
    }
}
