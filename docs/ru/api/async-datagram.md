# Асинхронные датаграммные трейты

[Read in English ->](../../eng/api/async-datagram.md)

> **Стабильность:** API движка ещё не заморожен. Эта страница
> намеренно минимальна — формы трейтов и семантика, нужные авторам
> слоёв сегодня. Всё глубже (варианты дилера, внутренности слушателей)
> документируется пока только кодом и тестами, пока API не устаканится.

Датаграммные слои не работают со стримами: один poll — одна датаграмма.
Трейты живут в `core/src/api.rs`:

```rust
pub trait AsyncDatagramRead: Send {
    fn poll_recv(&mut self, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>)
        -> Poll<io::Result<()>>;
}

pub trait AsyncDatagramWrite: Send {
    fn poll_send(&mut self, cx: &mut Context<'_>, buf: &[u8])
        -> Poll<io::Result<()>>;
}

pub trait AsyncDatagram: AsyncDatagramRead + AsyncDatagramWrite + Unpin + Send {}
pub type BoxedDatagram = Pin<Box<dyn AsyncDatagram + Send + Sync + 'static>>;
```

Бланкетные async-хелперы (`AsyncDatagramReadExt` / `AsyncDatagramWriteExt`,
автоматически для каждого `Unpin`-реализатора):

```rust
let n = socket.recv(&mut buf).await?;   // -> usize: байты одной датаграммы
socket.send(&packet).await?;            // весь буфер = одна датаграмма
```

## Семантика

- **Один `poll_send` = одна датаграмма.** Весь `buf` уходит одной
  датаграммой; реализации не должны его резать. Core-обёртка над UDP
  сокетом ошибается `WriteZero` при короткой отправке.
- **Один `poll_recv` = одна датаграмма.** `ReadBuf::filled()` после
  `Ready(Ok)` — это ровно одна принятая датаграмма, частичных чтений
  как у стримов нет. Буфер выделяйте под самую большую принимаемую
  датаграмму (до 65535 байт для UDP).
- `DatagramDuplex` (внутренняя пара, `core/src/dgram.rs`) доставляет
  датаграммы целиком через mpsc-канал и ошибается `InvalidData`, если
  датаграмма не влезает в оставшийся буфер. Делится `into_parts()` на
  `DatagramTx` (пишущая половина) / `DatagramRx` (читающая), когда слою
  они нужны по отдельности.
- Core-`UdpSocket` оборачивает подключённый tokio UDP сокет и добавляет
  адресные хелперы (`recv_from`, `send_to`, `poll_recv_from`,
  `poll_send_to`, `connect`) для кода в стиле слушателя.
- Слушатели отдают датаграммные сокеты через
  `IncomingDgram::accept() -> Option<BoxedDatagram>` (на этом ездят
  per-peer сессии слоя `udp`). Роли портов (`SOURCE_DGRAM`,
  `LISTENER_DGRAM`, мосты) — см. [writing-layers.md](writing-layers.md).
