package org.example.rx.scheduler;

public interface Scheduler {

    void execute(Runnable task);
}