# RxJava

Упрощенная версия библиотеки RxJava. Реализованы паттерн Наблюдатель, поддержка асинхронного выполнения, обработка ошибок, отмена подписки и базовые операторы преобразования данных

## Запуск

```bash
docker compose up --build
```

## Архитектура

Основные элементы находятся в пакете `ru.ksvfs.rxjava.core`

- `Observer<T>` получает элементы потока через `onNext`, ошибки через `onError` и уведомление о завершении через `onComplete`
- `Observable<T>` описывает источник данных и содержит всю логику подписки и операторов
- `ObservableOnSubscribe<T>` задает поведение источника при создании через `Observable.create(...)`
- `Emitter<T>` используется внутри `create(...)` для отправки элементов, ошибок и завершения
- `Disposable` отвечает за отмену подписки
- `Scheduler` отвечает за запуск задач в нужном потоке

## Операторы

- `map(Function)` преобразует каждый элемент потока
- `filter(Predicate)` оставляет только подходящие элементы
- `flatMap(Function<T, Observable<R>>)` преобразует элемент в новый `Observable` и объединяет все внутренние потоки в один результирующий поток
- `subscribeOn(Scheduler)` переносит выполнение подписки на выбранный планировщик
- `observeOn(Scheduler)` переносит обработку элементов наблюдателем на выбранный планировщик

## Планировщики

Планировщики находятся в пакете `ru.ksvfs.rxjava.schedulers`

- `IOThreadScheduler` масштабируется под большое число коротких и блокирующих задач
- `ComputationScheduler` ограничивает параллелизм и не создает лишние потоки
- `SingleThreadScheduler` гарантирует выполнение задач в одном потоке

## Пример использования

```java
IOThreadScheduler ioScheduler = new IOThreadScheduler();
SingleThreadScheduler singleThreadScheduler = new SingleThreadScheduler();

Observable.<Integer>create(emitter -> {
    emitter.onNext(1);
    emitter.onNext(2);
    emitter.onNext(3);
    emitter.onComplete();
})
.subscribeOn(ioScheduler)
.map(value -> value * 2)
.filter(value -> value > 2)
.observeOn(singleThreadScheduler)
.subscribe(new Observer<>() {
    @Override
    public void onNext(Integer item) {
        System.out.println(item);
    }

    @Override
    public void onError(Throwable t) {
        System.out.println("Ошибка: " + t.getMessage());
    }

    @Override
    public void onComplete() {
        System.out.println("Поток завершен");
    }
});
```
