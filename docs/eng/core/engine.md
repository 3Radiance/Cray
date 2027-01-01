# `engine.rs`: building and running chains

## Chain names

* `main` is required (matched case-insensitively), has no tag, and starts.
* Every other chain needs a unique `tag`.

## Kinds of engine

| Kind | Shape |
|---|---|
| `Full` | inbound and outbound, with a protocol |
| `InLeg`, `OutLeg` | one side, with a protocol |
| `InBranch`, `OutBranch` | one side, no protocol |

* `run(input, cx)` works for `Full` and legs.
* `apply(cx, input)`, `apply_in`, `apply_out` work for branches and return one
  `Input`. An outbound branch is built lazily. `apply_in` and `apply_out` accept
  only their own side.

## Which layer is the terminal

The last inbound protocol. If inbound has none, the first outbound protocol (as
written). All other protocol layers are **stages**: each runs in its own task,
joined to the next one by an in-memory pipe (32 KiB for streams, 64 packets for
datagrams). The terminal must return `Output::Done`.

## What `run` does

1. Calls inbound layers one by one.
2. On `Streams` or `Datagrams`, starts a task per item with `cx.fork()`.
3. Starts the stages.
4. Calls the terminal.

`Consumed` stops the run. `Done` in the middle of a chain is an error.

## Helpers

* `build_chains(config, registry)`: builds `main`.
* `with_timeout(name, duration, future)`: fails with `name: timed out after ...`.
