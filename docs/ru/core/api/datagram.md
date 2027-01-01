# Датаграммные типы и трейты

Датаграммные слои работают не с потоками: один poll — один пакет, границы
никогда не режутся и не склеиваются.

```rust
pub trait AsyncDatagramRead {
    fn poll_recv(&mut self, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>)
        -> Poll<io::Result<()>>;
}

pub trait AsyncDatagramWrite {
    fn poll_send(&mut self, cx: &mut Context<'_>, buf: &[u8])
        -> Poll<io::Result<()>>;

    fn poll_flush(&mut self, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

pub trait AsyncDatagram: AsyncDatagramRead + AsyncDatagramWrite + Unpin + Send {}
pub type BoxedDatagram = Pin<Box<dyn AsyncDatagram + Send + Sync + 'static>>;
```

`AsyncDatagramReadExt` и `AsyncDatagramWriteExt` добавляют async-хелперы:

```rust
let n = socket.recv(&mut buf).await?; // usize: байты одной датаграммы
socket.send(&packet).await?;          // весь буфер = одна датаграмма
socket.flush().await?;
```

## Семантика

* Один `poll_send` отправляет весь `buf` одним пакетом; резать его нельзя.
* Один `poll_recv` возвращает ровно один пакет в `ReadBuf::filled()`. Буфер
  должен вмещать самый большой принимаемый пакет (до 65535 байт для UDP).
* `BoxedDatagram` — эндпоинт: через него можно отправить/принять много пакетов,
  в отличие от одноразового значения-пакета.
* `IncomingDgram::accept()` возвращает `Option<BoxedDatagram>` для слушающих
  датаграммных источников.

Детали реализации пары в памяти и UDP-хелперов — в [../dgram.md](../dgram.md).
