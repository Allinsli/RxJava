package org.example.rx;

import org.example.rx.scheduler.IOThreadScheduler;
import org.example.rx.scheduler.SingleThreadScheduler;
import org.example.rx.scheduler.ComputationScheduler;

public class Main {

    public static void main(String[] args) throws InterruptedException {

        Observable<Integer> observable =
                Observable.<Integer>create(emitter -> {
                    System.out.println("Subscribe thread: " + Thread.currentThread().getName());

                    emitter.onNext(1);
                    emitter.onNext(2);
                    emitter.onNext(3);

                    emitter.onComplete();
                });

        observable
                .subscribeOn(new IOThreadScheduler())
                .observeOn(new SingleThreadScheduler())
                .observeOn(new SingleThreadScheduler())
                .map(item -> item * 10)
                .subscribe(new Observer<Integer>() {

                    @Override
                    public void onNext(Integer item) {
                        System.out.println("Received: " + item
                                + " on thread: " + Thread.currentThread().getName());
                    }

                    @Override
                    public void onError(Throwable throwable) {
                        System.out.println("Error: " + throwable.getMessage());
                    }

                    @Override
                    public void onComplete() {
                        System.out.println("Completed on thread: "
                                + Thread.currentThread().getName());
                    }
                });

        Thread.sleep(2000);
    }
}