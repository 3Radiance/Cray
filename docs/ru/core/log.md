# `log.rs`: логирование

```rust
log_tag!(debug, "FRAG", "wrote {n} bytes");
```

Тег становится целью `tracing` и префиксом `[FRAG]`. Используй короткое имя
заглавными буквами.

* `init_logging()` читает `RUST_LOG`; уровень по умолчанию — `info`.
* `default_log_filter()` возвращает фильтр по умолчанию.

```bash
RUST_LOG=info,TLS=debug,FRAG=trace ./cray --config client.toml
```
