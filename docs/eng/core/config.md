# `config.rs`: the config file

```toml
[[chains]]
name = "main"

[chains.timeouts]
handshake = 10

[[chains.inbound.layers]]
type = "tcp"
addr = "127.0.0.1:1080"

[[chains.inbound.layers]]
type = "http-proxy"
timeout = "handshake"
```

(This shows the inbound side only.)

* `type` picks the layer. `timeout` is read by the engine. All other keys go to
  the layer's factory.
* `tag` names a chain that is not `main`; tags must be unique (case-insensitive)
  and other chains require one.
* A flat file with only `inbound` and `outbound` is read as one `main` chain.

## Timeouts

| `timeout` | Result |
|---|---|
| not set | the layer's `default_timeout()` |
| `0` | no timeout |
| number | seconds |
| `"name"` | seconds from the chain's `timeouts` table; unknown name is an error |

Dial stages (see [dial.md](dial.md)) run without a timeout.
