package ru.ksvfs.rxjava;

import org.junit.jupiter.api.Test;
import ru.ksvfs.rxjava.core.Observable;

import java.util.List;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertIterableEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ObservableOperatorsTest {
    @Test
    void mapTransformsValues() throws InterruptedException {
        TestObserver<Integer> observer = new TestObserver<>();

        Observable.<Integer>create(emitter -> {
            emitter.onNext(1);
            emitter.onNext(2);
            emitter.onNext(3);
            emitter.onComplete();
        }).map(value -> value * 2).subscribe(observer);

        assertTrue(observer.await(1, TimeUnit.SECONDS));
        assertIterableEquals(List.of(2, 4, 6), observer.getItems());
        assertNull(observer.getError());
        assertTrue(observer.isCompleted());
    }

    @Test
    void filterDropsValues() throws InterruptedException {
        TestObserver<Integer> observer = new TestObserver<>();

        Observable.<Integer>create(emitter -> {
            for (int value = 1; value <= 5; value++) {
                emitter.onNext(value);
            }
            emitter.onComplete();
        }).filter(value -> value % 2 == 0).subscribe(observer);

        assertTrue(observer.await(1, TimeUnit.SECONDS));
        assertIterableEquals(List.of(2, 4), observer.getItems());
        assertNull(observer.getError());
        assertTrue(observer.isCompleted());
    }

    @Test
    void flatMapFlattensInnerObservables() throws InterruptedException {
        TestObserver<Integer> observer = new TestObserver<>();

        Observable.<Integer>create(emitter -> {
            emitter.onNext(1);
            emitter.onNext(2);
            emitter.onComplete();
        }).flatMap(value -> Observable.<Integer>create(emitter -> {
            emitter.onNext(value);
            emitter.onNext(value * 10);
            emitter.onComplete();
        })).subscribe(observer);

        assertTrue(observer.await(1, TimeUnit.SECONDS));
        assertIterableEquals(List.of(1, 10, 2, 20), observer.getItems());
        assertNull(observer.getError());
        assertTrue(observer.isCompleted());
    }

    @Test
    void mapperErrorIsDeliveredToObserver() throws InterruptedException {
        TestObserver<Integer> observer = new TestObserver<>();

        Observable.<Integer>create(emitter -> {
            emitter.onNext(1);
            emitter.onNext(2);
            emitter.onNext(3);
            emitter.onComplete();
        }).map(value -> {
            if (value == 2) {
                throw new IllegalArgumentException("Ошибка map");
            }
            return value * 10;
        }).subscribe(observer);

        assertTrue(observer.await(1, TimeUnit.SECONDS));
        assertIterableEquals(List.of(10), observer.getItems());
        assertInstanceOf(IllegalArgumentException.class, observer.getError());
        assertFalse(observer.isCompleted());
    }

    @Test
    void filterErrorIsDeliveredToObserver() throws InterruptedException {
        TestObserver<Integer> observer = new TestObserver<>();

        Observable.<Integer>create(emitter -> {
            emitter.onNext(1);
            emitter.onNext(2);
            emitter.onNext(3);
            emitter.onComplete();
        }).filter(value -> {
            if (value == 2) {
                throw new IllegalArgumentException("Ошибка filter");
            }
            return value > 0;
        }).subscribe(observer);

        assertTrue(observer.await(1, TimeUnit.SECONDS));
        assertIterableEquals(List.of(1), observer.getItems());
        assertInstanceOf(IllegalArgumentException.class, observer.getError());
        assertFalse(observer.isCompleted());
    }

    @Test
    void flatMapInnerErrorIsDeliveredToObserver() throws InterruptedException {
        TestObserver<Integer> observer = new TestObserver<>();

        Observable.<Integer>create(emitter -> {
            emitter.onNext(1);
            emitter.onNext(2);
            emitter.onComplete();
        }).flatMap(value -> Observable.<Integer>create(emitter -> {
            if (value == 2) {
                emitter.onError(new IllegalStateException("Ошибка flatMap"));
                return;
            }

            emitter.onNext(value);
            emitter.onComplete();
        })).subscribe(observer);

        assertTrue(observer.await(1, TimeUnit.SECONDS));
        assertIterableEquals(List.of(1), observer.getItems());
        assertInstanceOf(IllegalStateException.class, observer.getError());
        assertFalse(observer.isCompleted());
    }
}
