package com.example.executor;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

class AsyncExecutorTest {

    private HandlerRegistry registry;
    private AsyncExecutor executor;

    @BeforeEach
    void setUp() {
        registry = new HandlerRegistry();
        executor = new DefaultAsyncExecutorFactory().create(ExecutorConfig.defaults(), registry);
        executor.start();
    }

    @AfterEach
    void tearDown() {
        executor.shutdown();
        executor.awaitTermination(Duration.ofSeconds(5));
    }

    @Test
    void multipleHandlersForOneTypeAllInvoked() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(2);
        registry.register("ping", (PingTask t) -> latch.countDown());
        registry.register("ping", (PingTask t) -> latch.countDown());

        assertThat(executor.submit(new PingTask("x"))).isTrue();
        assertThat(latch.await(2, TimeUnit.SECONDS)).isTrue();
    }

    @Test
    void handlersOnlyRunForMatchingType() throws InterruptedException {
        AtomicInteger pingCount = new AtomicInteger();
        AtomicInteger pongCount = new AtomicInteger();
        CountDownLatch pingRan = new CountDownLatch(1);

        registry.register("ping", (PingTask t) -> {
            pingCount.incrementAndGet();
            pingRan.countDown();
        });
        registry.register("pong", (PongTask t) -> pongCount.incrementAndGet());

        executor.submit(new PingTask("x"));

        assertThat(pingRan.await(2, TimeUnit.SECONDS)).isTrue();
        Thread.sleep(100);
        assertThat(pingCount.get()).isEqualTo(1);
        assertThat(pongCount.get()).isZero();
    }

    @Test
    void handlerFailureDoesNotBlockOthers() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);
        registry.register("ping", (PingTask t) -> {
            throw new RuntimeException("boom");
        });
        registry.register("ping", (PingTask t) -> latch.countDown());

        executor.submit(new PingTask("x"));
        assertThat(latch.await(2, TimeUnit.SECONDS)).isTrue();
    }

    @Test
    void unknownTypeIsIgnoredWithoutError() throws InterruptedException {
        assertThat(executor.submit(new PingTask("x"))).isTrue();
        Thread.sleep(200);
    }

    @Test
    void submitBeforeStartDoesNotThrow() {
        AsyncExecutor fresh = new DefaultAsyncExecutorFactory()
                .create(ExecutorConfig.defaults(), new HandlerRegistry());

        assertThat(fresh.submit(new PingTask("x"))).isFalse();

        CompletableFuture<Void> future = fresh.submitAwaitable(new PingTask("x"));
        assertThat(future).isCompletedExceptionally();
        assertThatThrownBy(() -> future.get(1, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasRootCauseInstanceOf(IllegalStateException.class);
    }

    @Test
    void submitAwaitableCompletesWhenAllHandlersFinish() throws Exception {
        AtomicInteger counter = new AtomicInteger();
        registry.register("ping", (PingTask t) -> counter.incrementAndGet());
        registry.register("ping", (PingTask t) -> counter.incrementAndGet());

        CompletableFuture<Void> future = executor.submitAwaitable(new PingTask("x"));
        future.get(2, TimeUnit.SECONDS);

        assertThat(future).isCompleted();
        assertThat(counter.get()).isEqualTo(2);
    }

    @Test
    void submitAwaitablePropagatesHandlerException() {
        registry.register("ping", (PingTask t) -> {
            throw new RuntimeException("boom");
        });

        CompletableFuture<Void> future = executor.submitAwaitable(new PingTask("x"));

        assertThatThrownBy(() -> future.get(2, TimeUnit.SECONDS))
                .isInstanceOf(ExecutionException.class)
                .hasRootCauseMessage("boom");
    }

    @Test
    void submitAwaitableCompletesWhenNoHandlersRegistered() throws Exception {
        CompletableFuture<Void> future = executor.submitAwaitable(new PingTask("x"));
        future.get(2, TimeUnit.SECONDS);
        assertThat(future).isCompleted();
    }

    @Test
    void shutdownDrainsInFlightWork() {
        CountDownLatch ran = new CountDownLatch(3);
        registry.register("ping", (PingTask t) -> ran.countDown());

        executor.submit(new PingTask("1"));
        executor.submit(new PingTask("2"));
        executor.submit(new PingTask("3"));

        executor.shutdown();
        assertThat(executor.awaitTermination(Duration.ofSeconds(5))).isTrue();
        assertThat(ran.getCount()).isZero();
    }

    record PingTask(String value) implements Task {
        @Override
        public String type() {
            return "ping";
        }
    }

    record PongTask(String value) implements Task {
        @Override
        public String type() {
            return "pong";
        }
    }
}
