package org.example.rx;

import org.example.rx.scheduler.IOThreadScheduler;
import org.example.rx.scheduler.SingleThreadScheduler;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

public class ObservableTest {

    @Test
    void mapShouldTransformItems() {
        List<Integer> result = new ArrayList<>();

        Observable.<Integer>create(emitter -> {
                    emitter.onNext(1);
                    emitter.onNext(2);
                    emitter.onComplete();
                })
                .map(item -> item * 10)
                .subscribe(new TestObserver<>(result));

        assertEquals(List.of(10, 20), result);
    }

    @Test
    void filterShouldSkipItems() {
        List<Integer> result = new ArrayList<>();

        Observable.<Integer>create(emitter -> {
                    emitter.onNext(1);
                    emitter.onNext(2);
                    emitter.onNext(3);
                    emitter.onComplete();
                })
                .filter(item -> item > 1)
                .subscribe(new TestObserver<>(result));

        assertEquals(List.of(2, 3), result);
    }

    @Test
    void flatMapShouldTransformItemsToObservable() {
        List<Integer> result = new ArrayList<>();

        Observable.<Integer>create(emitter -> {
                    emitter.onNext(1);
                    emitter.onNext(2);
                    emitter.onComplete();
                })
                .flatMap(item -> Observable.<Integer>create(inner -> {
                    inner.onNext(item);
                    inner.onNext(item * 10);
                    inner.onComplete();
                }))
                .subscribe(new TestObserver<>(result));

        assertEquals(List.of(1, 10, 2, 20), result);
    }

    @Test
    void errorShouldBePassedToObserver() {
        AtomicReference<String> errorMessage = new AtomicReference<>();

        Observable.<Integer>create(emitter -> {
                    throw new RuntimeException("test error");
                })
                .subscribe(new Observer<>() {

                    @Override
                    public void onNext(Integer item) {
                    }

                    @Override
                    public void onError(Throwable throwable) {
                        errorMessage.set(throwable.getMessage());
                    }

                    @Override
                    public void onComplete() {
                    }
                });

        assertEquals("test error", errorMessage.get());
    }

    @Test
    void disposableShouldChangeStateAfterDispose() {
        SimpleDisposable disposable = new SimpleDisposable();

        assertFalse(disposable.isDisposed());

        disposable.dispose();

        assertTrue(disposable.isDisposed());
    }

    @Test
    void subscribeOnShouldRunSubscriptionInAnotherThread() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<String> threadName = new AtomicReference<>();

        Observable.<Integer>create(emitter -> {
                    threadName.set(Thread.currentThread().getName());
                    emitter.onNext(1);
                    emitter.onComplete();
                    latch.countDown();
                })
                .subscribeOn(new IOThreadScheduler())
                .subscribe(new TestObserver<>(new ArrayList<>()));

        assertTrue(latch.await(2, java.util.concurrent.TimeUnit.SECONDS));
        assertNotEquals("main", threadName.get());
    }

    @Test
    void observeOnShouldRunObserverInAnotherThread() throws InterruptedException {
        CountDownLatch latch = new CountDownLatch(1);
        AtomicReference<String> threadName = new AtomicReference<>();

        Observable.<Integer>create(emitter -> {
                    emitter.onNext(1);
                    emitter.onComplete();
                })
                .observeOn(new SingleThreadScheduler())
                .subscribe(new Observer<>() {

                    @Override
                    public void onNext(Integer item) {
                        threadName.set(Thread.currentThread().getName());
                        latch.countDown();
                    }

                    @Override
                    public void onError(Throwable throwable) {
                    }

                    @Override
                    public void onComplete() {
                    }
                });

        assertTrue(latch.await(2, java.util.concurrent.TimeUnit.SECONDS));
        assertNotEquals("main", threadName.get());
    }

    private static class TestObserver<T> implements Observer<T> {

        private final List<T> result;

        private TestObserver(List<T> result) {
            this.result = result;
        }

        @Override
        public void onNext(T item) {
            result.add(item);
        }

        @Override
        public void onError(Throwable throwable) {
            fail(throwable);
        }

        @Override
        public void onComplete() {
        }
    }
}