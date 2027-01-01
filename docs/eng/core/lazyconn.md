# `lazyconn.rs`: deferred outbound execution

`lazy_chain(chain, cx, input, label)` builds a chain of layers as nested lazy
inputs. Its purpose is **execution order** in the dialer, not saving work: the
top layer from the config (`uuid` in `uuid → tls → tcp`) is called first, and
each lower layer is called only when the layer above touches, reads, writes or
flushes the input it was given. A layer can therefore decide not to start the
layers below it by dropping its input.

The returned input is a `LazyInputStream` or `LazyInputDgram`:
`Pending(fut) → Up(Input) → Dead`. `call` starts when the input is first
polled (or during the initial flush below); an error moves it to `Dead` and
later calls return `BrokenPipe`. Shutting down an input that never started
cancels it without calling the layer.

`lazy_chain` flushes the built input once before returning it. With layers that
forward `poll_flush` to their input (the usual case), this starts the whole
chain, including the socket, in the dialog order during `dial_to`. Layers that
buffer until first data still start lower layers on the first read/write.

* A lazy layer must return `Stream`, `Datagram` or `Skip`.
* All layers of the chain share one `Cx` via `cx.shared()`, so a `put` in an
  upper layer is visible below.
* The world (stream or datagram) is resolved from the layers' ports
  (`at_world`); if the chain is all `Any`, from the starting input; with no
  input, from the `World` value in `Cx`.
