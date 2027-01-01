# Потоковые типы

Потоки — обычные потоки Tokio с трейт-объектными границами, которые нужны движку.

```rust
pub trait AsyncReadWrite: AsyncRead + AsyncWrite + Unpin + Send {}
pub type BoxedStream = Pin<Box<dyn AsyncReadWrite + Send + Sync + 'static>>;
```

Любой тип с `AsyncRead + AsyncWrite + Unpin + Send` реализует `AsyncReadWrite`
через бланкетный impl.

## Входящие потоки

```rust
pub trait IncomingStream: Send {
    fn accept(&mut self) -> BoxFuture<'_, Option<BoxedStream>>;
}
pub type BoxedIncomingStream = Box<dyn IncomingStream>;
```

Это половина `Streams` в `Output`: слушатель возвращает акцептор, движок в
цикле вызывает `accept()` и на каждый принятый поток запускает остаток цепочки.
`None` означает, что слушатель закончил.

Про обёртки, которые трансформируют уже готовый поток, см.
[Написание потоковой обёртки](../stream-wrappers.md).
