# Temporal SDK for Lean

A native [Temporal](https://temporal.io/) SDK for Lean 4. The project is in
early development; its initial architecture is described in
[SDK_CONCEPTS.md](SDK_CONCEPTS.md).

## Build

Bazel is the canonical build system:

```console
bazel build //lean:temporal
```

Lake provides a project model for Lean language servers and editor tooling.

