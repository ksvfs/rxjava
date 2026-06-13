package ru.ksvfs.rxjava;

import ru.ksvfs.rxjava.core.Observer;

import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

final class TestObserver<T> implements Observer<T> {
    private final List<T> items = new CopyOnWriteArrayList<>();
    private final List<String> onNextThreads = new CopyOnWriteArrayList<>();
    private final CountDownLatch terminalLatch = new CountDownLatch(1);
    private final Consumer<T> onNextAction;
    private volatile Throwable error;
    private volatile boolean completed;
    private volatile String errorThreadName;
    private volatile String completionThreadName;

    TestObserver() {
        this(item -> {
        });
    }

    TestObserver(Consumer<T> onNextAction) {
        this.onNextAction = onNextAction;
    }

    @Override
    public void onNext(T item) {
        items.add(item);
        onNextThreads.add(Thread.currentThread().getName());
        onNextAction.accept(item);
    }

    @Override
    public void onError(Throwable t) {
        error = t;
        errorThreadName = Thread.currentThread().getName();
        terminalLatch.countDown();
    }

    @Override
    public void onComplete() {
        completed = true;
        completionThreadName = Thread.currentThread().getName();
        terminalLatch.countDown();
    }

    boolean await(long timeout, TimeUnit unit) throws InterruptedException {
        return terminalLatch.await(timeout, unit);
    }

    List<T> getItems() {
        return items;
    }

    List<String> getOnNextThreads() {
        return onNextThreads;
    }

    Throwable getError() {
        return error;
    }

    boolean isCompleted() {
        return completed;
    }

    String getErrorThreadName() {
        return errorThreadName;
    }

    String getCompletionThreadName() {
        return completionThreadName;
    }
}
