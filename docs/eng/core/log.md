# `log.rs`: logging

```rust
log_tag!(debug, "FRAG", "wrote {n} bytes");
```

The tag is the `tracing` target and a `[FRAG]` prefix. Use a short uppercase name.

* `init_logging()` reads `RUST_LOG`; the default level is `info`.
* `default_log_filter()` returns the default filter.

```bash
RUST_LOG=info,TLS=debug,FRAG=trace ./cray --config client.toml
```
