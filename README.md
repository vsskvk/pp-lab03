# Лабораторная работа № 3. Условная переменная, семафор, барьер и latch

Условная переменная использует счётчик поколений и мьютекс из лабораторной
№ 2. Семафор занимает разрешение атомарной операцией сравнения с обменом.
Барьер переиспользуется и выбирает одного лидера на фазу. Latch открывается
при нулевом счётчике. Ограниченная очередь работает на кольцевом буфере
с двумя условными переменными для производителей и потребителей.

## Сборка и тесты

Rust 1.85+ (edition 2024).

```sh
cargo build --release
cargo test --release
docker build -t pp-lab03 .
docker run --rm pp-lab03 info
```

## Команды harness

```text
info
semaphore <T> <permits> <N>
queue <P> <C> <items> <capacity>
barrier <T> <rounds>
latch <T>
notify-storm <C> <items>
stress <T> <N>
bench-queue <P> <C> <items> <capacity>
```
