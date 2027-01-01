# `registry.rs`: layer names

Maps the `type` string from the config to a factory.

* `add(name, factory)`: panics on a duplicate name.
* `get(name)`: the factory, if known.
* `names()`: all names, sorted.

Layers register with `submit_layer!`, see
[Writing a layer](writing-a-layer.md)..
