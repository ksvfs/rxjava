package ru.ksvfs.rxjava.core;

public interface Scheduler {
    void execute(Runnable task);

    default void shutdown() {
    }
}
