package ru.ksvfs.rxjava;

import ru.ksvfs.rxjava.core.Observable;
import ru.ksvfs.rxjava.core.Observer;
import ru.ksvfs.rxjava.schedulers.ComputationScheduler;
import ru.ksvfs.rxjava.schedulers.IOThreadScheduler;
import ru.ksvfs.rxjava.schedulers.SingleThreadScheduler;

import java.util.concurrent.CountDownLatch;

public final class Main {
    private Main() {
    }

    public static void main(String[] args) throws InterruptedException {
        IOThreadScheduler ioScheduler = new IOThreadScheduler();
        ComputationScheduler computationScheduler = new ComputationScheduler();
        SingleThreadScheduler singleThreadScheduler = new SingleThreadScheduler();
        CountDownLatch completionLatch = new CountDownLatch(1);

        System.out.println("Демонстрация");
        System.out.println("Результат цепочки:");

        Observable.<Integer>create(emitter -> {
                    for (int value = 1; value <= 5; value++) {
                        if (emitter.isDisposed()) {
                            return;
                        }

                        emitter.onNext(value);
                    }

                    emitter.onComplete();
                })
                .subscribeOn(ioScheduler)
                .map(value -> value * 2)
                .filter(value -> value % 4 == 0)
                .flatMap(value -> Observable.<String>create(emitter -> computationScheduler.execute(() -> {
                    if (emitter.isDisposed()) {
                        return;
                    }

                    emitter.onNext("Значение " + value + " обработано в потоке " + Thread.currentThread().getName());
                    emitter.onComplete();
                })))
                .observeOn(singleThreadScheduler)
                .subscribe(new Observer<>() {
                    @Override
                    public void onNext(String item) {
                        System.out.println(item + " -> наблюдатель: " + Thread.currentThread().getName());
                    }

                    @Override
                    public void onError(Throwable t) {
                        System.out.println("Ошибка: " + t.getMessage());
                        completionLatch.countDown();
                    }

                    @Override
                    public void onComplete() {
                        System.out.println("Поток завершен");
                        completionLatch.countDown();
                    }
                });

        completionLatch.await();
        ioScheduler.shutdown();
        computationScheduler.shutdown();
        singleThreadScheduler.shutdown();
    }
}
