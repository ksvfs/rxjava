package ru.ksvfs.rxjava.schedulers;

import java.util.concurrent.Executors;

public final class IOThreadScheduler extends ExecutorScheduler {
    public IOThreadScheduler() {
        super(Executors.newCachedThreadPool(new NamedThreadFactory("io-scheduler")));
    }
}
