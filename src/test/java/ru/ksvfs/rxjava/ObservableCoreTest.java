package ru.ksvfs.rxjava;

import org.junit.jupiter.api.Test;
import ru.ksvfs.rxjava.core.Disposable;
import ru.ksvfs.rxjava.core.Observable;

import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertIterableEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ObservableCoreTest {
    @Test
    void createEmitsValuesAndCompletes() throws InterruptedException {
        TestObserver<Integer> observer = new TestObserver<>();

        Observable.<Integer>create(emitter -> {
            emitter.onNext(1);
            emitter.onNext(2);
            emitter.onNext(3);
            emitter.onComplete();
        }).subscribe(observer);

        assertTrue(observer.await(1, TimeUnit.SECONDS));
        assertIterableEquals(List.of(1, 2, 3), observer.getItems());
        assertNull(observer.getError());
        assertTrue(observer.isCompleted());
    }

    @Test
    void sourceErrorIsDeliveredToObserver() throws InterruptedException {
        TestObserver<Integer> observer = new TestObserver<>();

        Observable.<Integer>create(emitter -> {
            emitter.onNext(1);
            emitter.onError(new IllegalStateException("Ошибка"));
            emitter.onNext(2);
        }).subscribe(observer);

        assertTrue(observer.await(1, TimeUnit.SECONDS));
        assertIterableEquals(List.of(1), observer.getItems());
        assertInstanceOf(IllegalStateException.class, observer.getError());
        assertFalse(observer.isCompleted());
    }

    @Test
    void disposeStopsAsyncSequence() throws InterruptedException {
        CountDownLatch sourceCanStart = new CountDownLatch(1);
        CountDownLatch disposedLatch = new CountDownLatch(1);
        AtomicReference<Disposable> subscription = new AtomicReference<>();

        TestObserver<Integer> observer = new TestObserver<>(item -> {
            if (item == 3) {
                subscription.get().dispose();
                disposedLatch.countDown();
            }
        });

        Disposable disposable = Observable.<Integer>create(emitter -> {
            Thread worker = new Thread(() -> {
                try {
                    sourceCanStart.await();
                    for (int value = 1; value <= 10; value++) {
                        if (emitter.isDisposed()) {
                            return;
                        }

                        emitter.onNext(value);
                        Thread.sleep(20);
                    }

                    emitter.onComplete();
                } catch (InterruptedException exception) {
                    Thread.currentThread().interrupt();
                    emitter.onError(exception);
                }
            }, "async-source");

            worker.setDaemon(true);
            worker.start();
        }).subscribe(observer);

        subscription.set(disposable);
        sourceCanStart.countDown();

        assertTrue(disposedLatch.await(2, TimeUnit.SECONDS));
        Thread.sleep(150);

        assertEquals(List.of(1, 2, 3), observer.getItems());
        assertNull(observer.getError());
        assertFalse(observer.isCompleted());
        assertTrue(disposable.isDisposed());
    }
}
