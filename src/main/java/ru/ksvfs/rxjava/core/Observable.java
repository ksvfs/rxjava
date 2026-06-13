package ru.ksvfs.rxjava.core;

import java.util.Objects;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.function.Predicate;

public final class Observable<T> {
    private final OnSubscribe<T> onSubscribe;

    private Observable(OnSubscribe<T> onSubscribe) {
        this.onSubscribe = onSubscribe;
    }

    public static <T> Observable<T> create(ObservableOnSubscribe<T> source) {
        Objects.requireNonNull(source, "Источник не может быть null");
        return new Observable<>(observer -> {
            CreateEmitter<T> emitter = new CreateEmitter<>(observer);
            try {
                source.subscribe(emitter);
            } catch (Throwable throwable) {
                emitter.onError(throwable);
            }
            return emitter;
        });
    }

    public Disposable subscribe(Observer<? super T> observer) {
        Objects.requireNonNull(observer, "Наблюдатель не может быть null");

        SettableDisposable subscription = new SettableDisposable();
        SafeObserver<T> safeObserver = new SafeObserver<>(observer, subscription);

        try {
            Disposable upstream = Objects.requireNonNull(
                    onSubscribe.subscribe(safeObserver),
                    "Подписка вернула null"
            );
            subscription.set(upstream);
        } catch (Throwable throwable) {
            safeObserver.onError(throwable);
        }

        return subscription;
    }

    public <R> Observable<R> map(Function<? super T, ? extends R> mapper) {
        Objects.requireNonNull(mapper, "Функция map не может быть null");

        return new Observable<>(observer -> Observable.this.subscribe(new Observer<>() {
            @Override
            public void onNext(T item) {
                R mappedValue;
                try {
                    mappedValue = mapper.apply(item);
                } catch (Throwable throwable) {
                    observer.onError(throwable);
                    return;
                }
                observer.onNext(mappedValue);
            }

            @Override
            public void onError(Throwable t) {
                observer.onError(t);
            }

            @Override
            public void onComplete() {
                observer.onComplete();
            }
        }));
    }

    public Observable<T> filter(Predicate<? super T> predicate) {
        Objects.requireNonNull(predicate, "Предикат filter не может быть null");

        return new Observable<>(observer -> Observable.this.subscribe(new Observer<>() {
            @Override
            public void onNext(T item) {
                boolean accepted;
                try {
                    accepted = predicate.test(item);
                } catch (Throwable throwable) {
                    observer.onError(throwable);
                    return;
                }

                if (accepted) {
                    observer.onNext(item);
                }
            }

            @Override
            public void onError(Throwable t) {
                observer.onError(t);
            }

            @Override
            public void onComplete() {
                observer.onComplete();
            }
        }));
    }

    public <R> Observable<R> flatMap(Function<? super T, ? extends Observable<R>> mapper) {
        Objects.requireNonNull(mapper, "Функция flatMap не может быть null");

        return new Observable<>(observer -> {
            CompositeDisposable composite = new CompositeDisposable();
            AtomicInteger activeSources = new AtomicInteger(1);
            AtomicBoolean terminated = new AtomicBoolean();

            Disposable upstream = Observable.this.subscribe(new Observer<>() {
                @Override
                public void onNext(T item) {
                    if (terminated.get() || composite.isDisposed()) {
                        return;
                    }

                    Observable<R> innerObservable;
                    try {
                        innerObservable = Objects.requireNonNull(
                                mapper.apply(item),
                                "Функция flatMap вернула null"
                        );
                    } catch (Throwable throwable) {
                        onError(throwable);
                        return;
                    }

                    activeSources.incrementAndGet();

                    Disposable innerDisposable = innerObservable.subscribe(new Observer<R>() {
                        @Override
                        public void onNext(R innerItem) {
                            if (!terminated.get() && !composite.isDisposed()) {
                                observer.onNext(innerItem);
                            }
                        }

                        @Override
                        public void onError(Throwable t) {
                            if (terminated.compareAndSet(false, true)) {
                                composite.dispose();
                                observer.onError(t);
                            }
                        }

                        @Override
                        public void onComplete() {
                            if (activeSources.decrementAndGet() == 0 && terminated.compareAndSet(false, true)) {
                                observer.onComplete();
                            }
                        }
                    });

                    composite.add(innerDisposable);
                }

                @Override
                public void onError(Throwable t) {
                    if (terminated.compareAndSet(false, true)) {
                        composite.dispose();
                        observer.onError(t);
                    }
                }

                @Override
                public void onComplete() {
                    if (activeSources.decrementAndGet() == 0 && terminated.compareAndSet(false, true)) {
                        observer.onComplete();
                    }
                }
            });

            composite.add(upstream);
            return composite;
        });
    }

    public Observable<T> subscribeOn(Scheduler scheduler) {
        Objects.requireNonNull(scheduler, "Планировщик не может быть null");

        return new Observable<>(observer -> {
            SettableDisposable scheduledSubscription = new SettableDisposable();

            try {
                scheduler.execute(() -> {
                    if (scheduledSubscription.isDisposed()) {
                        return;
                    }

                    Disposable upstream = Observable.this.subscribe(new Observer<>() {
                        @Override
                        public void onNext(T item) {
                            observer.onNext(item);
                        }

                        @Override
                        public void onError(Throwable t) {
                            observer.onError(t);
                        }

                        @Override
                        public void onComplete() {
                            observer.onComplete();
                        }
                    });

                    scheduledSubscription.set(upstream);
                });
            } catch (Throwable throwable) {
                observer.onError(throwable);
            }

            return scheduledSubscription;
        });
    }

    public Observable<T> observeOn(Scheduler scheduler) {
        Objects.requireNonNull(scheduler, "Планировщик не может быть null");

        return new Observable<>(observer -> {
            CompositeDisposable composite = new CompositeDisposable();
            Queue<Signal<T>> signals = new ConcurrentLinkedQueue<>();
            AtomicInteger workInProgress = new AtomicInteger();
            AtomicBoolean terminated = new AtomicBoolean();

            Runnable drain = () -> {
                int missed = 1;

                while (true) {
                    if (composite.isDisposed()) {
                        signals.clear();
                        return;
                    }

                    Signal<T> signal;
                    while ((signal = signals.poll()) != null) {
                        if (composite.isDisposed()) {
                            signals.clear();
                            return;
                        }

                        if (signal.type == SignalType.ERROR) {
                            signals.clear();
                            observer.onError(signal.error);
                            return;
                        }

                        if (signal.type == SignalType.COMPLETE) {
                            signals.clear();
                            observer.onComplete();
                            return;
                        }

                        observer.onNext(signal.value);
                    }

                    missed = workInProgress.addAndGet(-missed);
                    if (missed == 0) {
                        return;
                    }
                }
            };

            Disposable upstream = Observable.this.subscribe(new Observer<>() {
                @Override
                public void onNext(T item) {
                    if (terminated.get() || composite.isDisposed()) {
                        return;
                    }

                    signals.offer(Signal.next(item));
                    scheduleDrain();
                }

                @Override
                public void onError(Throwable t) {
                    if (!terminated.compareAndSet(false, true)) {
                        return;
                    }

                    signals.offer(Signal.error(t));
                    scheduleDrain();
                }

                @Override
                public void onComplete() {
                    if (!terminated.compareAndSet(false, true)) {
                        return;
                    }

                    signals.offer(Signal.complete());
                    scheduleDrain();
                }

                private void scheduleDrain() {
                    if (workInProgress.getAndIncrement() != 0) {
                        return;
                    }

                    try {
                        scheduler.execute(drain);
                    } catch (Throwable throwable) {
                        signals.clear();
                        composite.dispose();
                        observer.onError(throwable);
                    }
                }
            });

            composite.add(upstream);

            return new Disposable() {
                @Override
                public void dispose() {
                    composite.dispose();
                    signals.clear();
                }

                @Override
                public boolean isDisposed() {
                    return composite.isDisposed();
                }
            };
        });
    }

    @FunctionalInterface
    private interface OnSubscribe<T> {
        Disposable subscribe(Observer<? super T> observer);
    }

    private static final class CreateEmitter<T> implements Emitter<T> {
        private final Observer<? super T> observer;
        private final AtomicBoolean disposed = new AtomicBoolean();
        private final AtomicBoolean terminated = new AtomicBoolean();

        private CreateEmitter(Observer<? super T> observer) {
            this.observer = observer;
        }

        @Override
        public void onNext(T item) {
            if (isDisposed() || terminated.get()) {
                return;
            }

            try {
                observer.onNext(item);
            } catch (Throwable throwable) {
                onError(throwable);
            }
        }

        @Override
        public void onError(Throwable t) {
            if (!terminated.compareAndSet(false, true)) {
                return;
            }

            Throwable error = normalizeError(t);

            try {
                if (!isDisposed()) {
                    observer.onError(error);
                }
            } finally {
                dispose();
            }
        }

        @Override
        public void onComplete() {
            if (!terminated.compareAndSet(false, true)) {
                return;
            }

            try {
                if (!isDisposed()) {
                    observer.onComplete();
                }
            } finally {
                dispose();
            }
        }

        @Override
        public void dispose() {
            disposed.set(true);
        }

        @Override
        public boolean isDisposed() {
            return disposed.get();
        }
    }

    private static final class SafeObserver<T> implements Observer<T> {
        private final Observer<? super T> downstream;
        private final Disposable subscription;
        private final AtomicBoolean terminated = new AtomicBoolean();

        private SafeObserver(Observer<? super T> downstream, Disposable subscription) {
            this.downstream = downstream;
            this.subscription = subscription;
        }

        @Override
        public void onNext(T item) {
            if (subscription.isDisposed() || terminated.get()) {
                return;
            }

            try {
                downstream.onNext(item);
            } catch (Throwable throwable) {
                onError(throwable);
            }
        }

        @Override
        public void onError(Throwable t) {
            if (!terminated.compareAndSet(false, true)) {
                return;
            }

            Throwable error = normalizeError(t);

            try {
                if (!subscription.isDisposed()) {
                    downstream.onError(error);
                }
            } catch (Throwable ignored) {
            } finally {
                subscription.dispose();
            }
        }

        @Override
        public void onComplete() {
            if (!terminated.compareAndSet(false, true)) {
                return;
            }

            try {
                if (!subscription.isDisposed()) {
                    downstream.onComplete();
                }
            } catch (Throwable ignored) {
            } finally {
                subscription.dispose();
            }
        }
    }

    private static final class SettableDisposable implements Disposable {
        private final AtomicReference<Disposable> current = new AtomicReference<>();
        private final AtomicBoolean disposed = new AtomicBoolean();

        @Override
        public void dispose() {
            if (!disposed.compareAndSet(false, true)) {
                return;
            }

            Disposable disposable = current.getAndSet(DisposedDisposable.INSTANCE);
            if (disposable != null && disposable != DisposedDisposable.INSTANCE) {
                disposable.dispose();
            }
        }

        @Override
        public boolean isDisposed() {
            return disposed.get();
        }

        private void set(Disposable disposable) {
            Objects.requireNonNull(disposable, "Disposable не может быть null");

            if (!current.compareAndSet(null, disposable)) {
                disposable.dispose();
                return;
            }

            if (disposed.get()) {
                Disposable currentDisposable = current.getAndSet(DisposedDisposable.INSTANCE);
                if (currentDisposable != null && currentDisposable != DisposedDisposable.INSTANCE) {
                    currentDisposable.dispose();
                }
            }
        }
    }

    private static final class CompositeDisposable implements Disposable {
        private final Queue<Disposable> disposables = new ConcurrentLinkedQueue<>();
        private final AtomicBoolean disposed = new AtomicBoolean();

        private void add(Disposable disposable) {
            Objects.requireNonNull(disposable, "Disposable не может быть null");

            if (disposed.get()) {
                disposable.dispose();
                return;
            }

            disposables.offer(disposable);

            if (disposed.get() && disposables.remove(disposable)) {
                disposable.dispose();
            }
        }

        @Override
        public void dispose() {
            if (!disposed.compareAndSet(false, true)) {
                return;
            }

            Disposable disposable;
            while ((disposable = disposables.poll()) != null) {
                disposable.dispose();
            }
        }

        @Override
        public boolean isDisposed() {
            return disposed.get();
        }
    }

    private enum SignalType {
        NEXT,
        ERROR,
        COMPLETE
    }

    private static final class Signal<T> {
        private final SignalType type;
        private final T value;
        private final Throwable error;

        private Signal(SignalType type, T value, Throwable error) {
            this.type = type;
            this.value = value;
            this.error = error;
        }

        private static <T> Signal<T> next(T value) {
            return new Signal<>(SignalType.NEXT, value, null);
        }

        private static <T> Signal<T> error(Throwable error) {
            return new Signal<>(SignalType.ERROR, null, normalizeError(error));
        }

        private static <T> Signal<T> complete() {
            return new Signal<>(SignalType.COMPLETE, null, null);
        }
    }

    private static Throwable normalizeError(Throwable throwable) {
        return throwable == null
                ? new NullPointerException("Ошибка потока не может быть null")
                : throwable;
    }

    private enum DisposedDisposable implements Disposable {
        INSTANCE;

        @Override
        public void dispose() {
        }

        @Override
        public boolean isDisposed() {
            return true;
        }
    }
}
