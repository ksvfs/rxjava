package ru.ksvfs.rxjava.schedulers;

import ru.ksvfs.rxjava.core.Scheduler;

import java.util.Objects;
import java.util.concurrent.ExecutorService;

abstract class ExecutorScheduler implements Scheduler {
    private final ExecutorService executorService;

    protected ExecutorScheduler(ExecutorService executorService) {
        this.executorService = executorService;
    }

    @Override
    public void execute(Runnable task) {
        executorService.execute(Objects.requireNonNull(task, "Задача не может быть null"));
    }

    @Override
    public void shutdown() {
        executorService.shutdown();
    }
}
