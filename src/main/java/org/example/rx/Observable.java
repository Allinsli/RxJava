package org.example.rx;

import org.example.rx.scheduler.Scheduler;

import java.util.function.Function;
import java.util.function.Predicate;

public class Observable<T> {

    private final ObservableOnSubscribe<T> source;

    private Observable(ObservableOnSubscribe<T> source) {
        this.source = source;
    }

    public static <T> Observable<T> create(ObservableOnSubscribe<T> source) {
        return new Observable<>(source);
    }

    public Disposable subscribe(Observer<T> observer) {
        SimpleDisposable disposable = new SimpleDisposable();

        try {
            source.subscribe(new Emitter<>() {

                @Override
                public void onNext(T item) {
                    if (!disposable.isDisposed()) {
                        observer.onNext(item);
                    }
                }

                @Override
                public void onError(Throwable throwable) {
                    if (!disposable.isDisposed()) {
                        observer.onError(throwable);
                    }
                }

                @Override
                public void onComplete() {
                    if (!disposable.isDisposed()) {
                        observer.onComplete();
                    }
                }
            });
        } catch (Exception e) {
            observer.onError(e);
        }

        return disposable;
    }

    public <R> Observable<R> map(Function<T, R> mapper) {
        return Observable.create(emitter ->
                this.subscribe(new Observer<>() {

                    @Override
                    public void onNext(T item) {
                        try {
                            emitter.onNext(mapper.apply(item));
                        } catch (Exception e) {
                            emitter.onError(e);
                        }
                    }

                    @Override
                    public void onError(Throwable throwable) {
                        emitter.onError(throwable);
                    }

                    @Override
                    public void onComplete() {
                        emitter.onComplete();
                    }
                })
        );
    }

    public Observable<T> filter(Predicate<T> predicate) {
        return Observable.create(emitter ->
                this.subscribe(new Observer<>() {

                    @Override
                    public void onNext(T item) {
                        try {
                            if (predicate.test(item)) {
                                emitter.onNext(item);
                            }
                        } catch (Exception e) {
                            emitter.onError(e);
                        }
                    }

                    @Override
                    public void onError(Throwable throwable) {
                        emitter.onError(throwable);
                    }

                    @Override
                    public void onComplete() {
                        emitter.onComplete();
                    }
                })
        );
    }

    public <R> Observable<R> flatMap(Function<T, Observable<R>> mapper) {
        return Observable.create(emitter ->
                this.subscribe(new Observer<>() {

                    @Override
                    public void onNext(T item) {
                        try {
                            Observable<R> innerObservable = mapper.apply(item);

                            innerObservable.subscribe(new Observer<>() {

                                @Override
                                public void onNext(R innerItem) {
                                    emitter.onNext(innerItem);
                                }

                                @Override
                                public void onError(Throwable throwable) {
                                    emitter.onError(throwable);
                                }

                                @Override
                                public void onComplete() {
                                    // внутренний поток завершился
                                }
                            });
                        } catch (Exception e) {
                            emitter.onError(e);
                        }
                    }

                    @Override
                    public void onError(Throwable throwable) {
                        emitter.onError(throwable);
                    }

                    @Override
                    public void onComplete() {
                        emitter.onComplete();
                    }
                })
        );
    }
    public Observable<T> subscribeOn(Scheduler scheduler) {
        return Observable.create(emitter ->
                scheduler.execute(() ->
                        this.subscribe(new Observer<>() {

                            @Override
                            public void onNext(T item) {
                                emitter.onNext(item);
                            }

                            @Override
                            public void onError(Throwable throwable) {
                                emitter.onError(throwable);
                            }

                            @Override
                            public void onComplete() {
                                emitter.onComplete();
                            }
                        })
                )
        );
    }

    public Observable<T> observeOn(Scheduler scheduler) {
        return Observable.create(emitter ->
                this.subscribe(new Observer<>() {

                    @Override
                    public void onNext(T item) {
                        scheduler.execute(() -> emitter.onNext(item));
                    }

                    @Override
                    public void onError(Throwable throwable) {
                        scheduler.execute(() -> emitter.onError(throwable));
                    }

                    @Override
                    public void onComplete() {
                        scheduler.execute(emitter::onComplete);
                    }
                })
        );
    }
}