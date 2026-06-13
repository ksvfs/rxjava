package ru.ksvfs.rxjava;

import org.junit.jupiter.api.Test;
import ru.ksvfs.rxjava.core.Observable;
import ru.ksvfs.rxjava.schedulers.ComputationScheduler;
import ru.ksvfs.rxjava.schedulers.IOThreadScheduler;
import ru.ksvfs.rxjava.schedulers.SingleThreadScheduler;

import java.util.HashSet;
import java.util.List;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ObservableSchedulersTest {
    @Test
    void subscribeOnMovesSubscriptionToSchedulerThread() throws InterruptedException {
        SingleThreadScheduler scheduler = new SingleThreadScheduler();

        try {
            TestObserver<String> observer = new TestObserver<>();

            Observable.<String>create(emitter -> {
                emitter.onNext(Thread.currentThread().getName());
                emitter.onComplete();
            }).subscribeOn(scheduler).subscribe(observer);

            assertTrue(observer.await(2, TimeUnit.SECONDS));
            assertEquals(1, observer.getItems().size());
            assertTrue(observer.getItems().get(0).startsWith("single-scheduler"));
            assertTrue(observer.isCompleted());
            assertFalse(observer.getItems().isEmpty());
        } finally {
            scheduler.shutdown();
        }
    }

    @Test
    void observeOnMovesNotificationsToSchedulerThread() throws InterruptedException {
        SingleThreadScheduler scheduler = new SingleThreadScheduler();

        try {
            TestObserver<Integer> observer = new TestObserver<>();

            Observable.<Integer>create(emitter -> {
                emitter.onNext(1);
                emitter.onNext(2);
                emitter.onComplete();
            }).observeOn(scheduler).subscribe(observer);

            assertTrue(observer.await(2, TimeUnit.SECONDS));
            assertIterableEquals(List.of(1, 2), observer.getItems());
            assertTrue(observer.getOnNextThreads().stream().allMatch(name -> name.startsWith("single-scheduler")));
            assertTrue(observer.getCompletionThreadName().startsWith("single-scheduler"));
        } finally {
            scheduler.shutdown();
        }
    }

    @Test
    void ioThreadSchedulerExecutesTasks() throws InterruptedException {
        IOThreadScheduler scheduler = new IOThreadScheduler();

        try {
            CountDownLatch latch = new CountDownLatch(3);
            List<String> threadNames = new CopyOnWriteArrayList<>();

            for (int index = 0; index < 3; index++) {
                scheduler.execute(() -> {
                    threadNames.add(Thread.currentThread().getName());
                    latch.countDown();
                });
            }

            assertTrue(latch.await(2, TimeUnit.SECONDS));
            assertEquals(3, threadNames.size());
            assertTrue(threadNames.stream().allMatch(name -> name.startsWith("io-scheduler")));
        } finally {
            scheduler.shutdown();
        }
    }

    @Test
    void computationSchedulerExecutesTasks() throws InterruptedException {
        ComputationScheduler scheduler = new ComputationScheduler();

        try {
            CountDownLatch latch = new CountDownLatch(3);
            List<String> threadNames = new CopyOnWriteArrayList<>();

            for (int index = 0; index < 3; index++) {
                scheduler.execute(() -> {
                    threadNames.add(Thread.currentThread().getName());
                    latch.countDown();
                });
            }

            assertTrue(latch.await(2, TimeUnit.SECONDS));
            assertEquals(3, threadNames.size());
            assertTrue(threadNames.stream().allMatch(name -> name.startsWith("computation-scheduler")));
        } finally {
            scheduler.shutdown();
        }
    }

    @Test
    void singleThreadSchedulerUsesOneThread() throws InterruptedException {
        SingleThreadScheduler scheduler = new SingleThreadScheduler();

        try {
            CountDownLatch latch = new CountDownLatch(3);
            List<String> threadNames = new CopyOnWriteArrayList<>();

            for (int index = 0; index < 3; index++) {
                scheduler.execute(() -> {
                    threadNames.add(Thread.currentThread().getName());
                    latch.countDown();
                });
            }

            assertTrue(latch.await(2, TimeUnit.SECONDS));
            Set<String> uniqueThreads = new HashSet<>(threadNames);
            assertEquals(1, uniqueThreads.size());
            assertTrue(uniqueThreads.iterator().next().startsWith("single-scheduler"));
        } finally {
            scheduler.shutdown();
        }
    }

    private void assertIterableEquals(List<Integer> expected, List<Integer> actual) {
        assertEquals(expected, actual);
    }
}
