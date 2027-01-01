# Написание потоковой обёртки

[Read in English ->](../../eng/core/stream-wrappers.md)

Обёртка держит внутренний поток и реализует `AsyncRead` и `AsyncWrite`.
Всё, что не меняешь, просто пробрасывай.

```rust
impl<S: AsyncWrite + Unpin> AsyncWrite for MyStream<S> {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &[u8])
        -> Poll<io::Result<usize>> {
        Pin::new(&mut self.inner).poll_write(cx, buf)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.inner).poll_shutdown(cx)
    }
}
```

## Правила

1. Возвращай число байт, взятых **из буфера вызывающего**.
2. Если часть байт уже взята, а внутренний поток вернул `Pending`, верни
   сколько взял.
3. Держи состояние в структуре: один poll может повториться на любом шаге.
4. Если добавляешь фрейминг, держи кадр в своём буфере и отправь его целиком,
   прежде чем брать новые данные, а также в `poll_flush` и `poll_shutdown`.
5. При чтении кадр может прийти кусками. Нужна машина состояний. Конец потока
   посреди кадра — ошибка.

## Примеры в коде

| Файл | Что показывает |
|---|---|
| `jitter.rs` | таймер перед каждой записью |
| `fragment.rs` | частичные записи |
| `pad.rs` | фрейминг, буфер записи, машина состояний чтения |
| `auth.rs` | проверка каждой записи |

`layers/tests/pad.rs` показывает, как тестировать на крошечной трубе, которая
вынуждает частичные записи.
