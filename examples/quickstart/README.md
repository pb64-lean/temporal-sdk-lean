# Temporal Lean SDK quickstart

This executable runs one Worker and one Client against an existing Temporal
server. It registers a typed Workflow and Activity, starts the Worker, then
drives a Query, Update, Signal, and typed Workflow result through the public
SDK APIs. The Workflow itself uses a durable Timer and a server Activity.

Set the endpoint explicitly; the other values have development-friendly
defaults:

```sh
TEMPORAL_ADDRESS=http://localhost:7233 \
  bazel run //examples/quickstart
```

The supported environment variables are:

- `TEMPORAL_ADDRESS` (required): `http[s]://host[:port]`
- `TEMPORAL_NAMESPACE` (default: `default`)
- `TEMPORAL_TASK_QUEUE` (default: `lean-quickstart`)
- `TEMPORAL_WORKFLOW_ID` (default: a fresh UUID-based ID)

For transport safety, plaintext `http` endpoints must resolve only to
loopback. Use `https` for a remote server, or connect through a trusted local
tunnel during development.

The example uses anonymous transport credentials, suitable for a local
development server. Production applications should supply credentials through
the connection access provider.
