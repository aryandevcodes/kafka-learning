package com.learn.aryandevcodes.kafkaorder.service;

import static org.assertj.core.api.Assertions.assertThat;

import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import org.junit.jupiter.api.Test;

class ProcessedEventStoreTest {

    private final ProcessedEventStore store = new ProcessedEventStore();

    @Test
    void newEventIsNotProcessedUntilItIsMarked() {
        assertThat(store.isEventProcessed("event-1")).isFalse();

        assertThat(store.markEventAsProcessed("event-1")).isTrue();

        assertThat(store.isEventProcessed("event-1")).isTrue();
    }

    @Test
    void markingTheSameEventTwiceReportsDuplicate() {
        assertThat(store.markEventAsProcessed("event-1")).isTrue();

        assertThat(store.markEventAsProcessed("event-1")).isFalse();
        assertThat(store.isEventProcessed("event-1")).isTrue();
    }

    @Test
    void concurrentMarkingAllowsOnlyOneFirstInsert() throws Exception {
        int callers = 32;
        ExecutorService executor = Executors.newFixedThreadPool(callers);
        try {
            List<Callable<Boolean>> attempts = java.util.stream.IntStream.range(0, callers)
                    .<Callable<Boolean>>mapToObj(index -> () -> store.markEventAsProcessed("shared-event"))
                    .toList();

            long successfulInsertions = executor.invokeAll(attempts).stream()
                    .filter(future -> {
                        try {
                            return future.get();
                        } catch (Exception exception) {
                            throw new AssertionError("Concurrent event marking failed", exception);
                        }
                    })
                    .count();

            assertThat(successfulInsertions).isEqualTo(1);
            assertThat(store.isEventProcessed("shared-event")).isTrue();
        } finally {
            executor.shutdownNow();
        }
    }
}
