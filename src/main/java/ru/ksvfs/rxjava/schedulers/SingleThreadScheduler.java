package ru.ksvfs.rxjava.schedulers;

import java.util.concurrent.Executors;

public final class SingleThreadScheduler extends ExecutorScheduler {
    public SingleThreadScheduler() {
        super(Executors.newSingleThreadExecutor(new NamedThreadFactory("single-scheduler")));
    }
}
