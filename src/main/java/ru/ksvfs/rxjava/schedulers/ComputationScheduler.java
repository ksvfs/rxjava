package ru.ksvfs.rxjava.schedulers;

import java.util.concurrent.Executors;

public final class ComputationScheduler extends ExecutorScheduler {
    public ComputationScheduler() {
        super(Executors.newFixedThreadPool(
                Math.max(1, Runtime.getRuntime().availableProcessors()),
                new NamedThreadFactory("computation-scheduler")
        ));
    }
}
