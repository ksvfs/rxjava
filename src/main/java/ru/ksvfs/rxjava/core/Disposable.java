package ru.ksvfs.rxjava.core;

public interface Disposable {
    void dispose();

    boolean isDisposed();
}
