# svod-plugin-history

Manual snapshots, change tracking, and periodic polling in PostgreSQL.

Add `HistoryPlugin::core()` after `PluginHost::core(root)`. The administrator sends `PUT /history/{id}/{name}/{variant}` with `args` and `mode`: `snapshot`, `update`, `interval` with `interval_seconds`, or `off`. `POST .../snapshot` accepts request arguments. Reading via `POST .../read` requires `queries.execute` and `history.read` on the connection. Specify `args` and, if needed, `from_ms`, `until_ms`, `limit`, `before`. Disabling does not erase accumulated history. Polling requires a `JobQueue` port, for example from `svod-plugin-jobs-pg`.

History is shared only when callers have access to the query and all of its declared query dependencies, including bound services. Changing the effective access scope starts a separate stream; configure a policy for that scope before collecting new samples. Personal queries and queries that can discover caller-specific imported commands do not support shared history. Upgrading keeps old unscoped snapshots in storage, but the history APIs cannot serve them because their original access requirements are unknown.

## Archiving and storing snapshots in BlobStore

`HistoryPlugin::core()` stores snapshots in PostgreSQL. To archive or store content in `BlobStore`, register the required extension after the history core and the default `BlobStore` provider:

```rust
Box::new(svod_plugin_history::HistoryArchivePlugin),
Box::new(svod_plugin_history::HistoryBlobStoragePlugin),
```

`HistoryArchivePlugin` adds `POST /api/v1/history/{id}/{name}/{variant}/archive`. Pass the same `args` as when reading, and the `sample_id` from the `/read` response, for example `{"args":{},"sample_id":42}`. Requires administrator permissions, `queries.execute`, and `history.read` on the connection. The `200` response contains the archive copy's `key` in the private `BlobStore`. The object's JSON matches the snapshot from `/read`. Repeated requests return the same key; if different data already exists under it, the server responds with `409`. A storage error does not delete the snapshot or change its settings. Without the module, neither the route nor its OpenAPI description is available.

`HistoryBlobStoragePlugin` stores results of new snapshots in BlobStore, while keeping dates, modes, versions, links, and change tracking in PostgreSQL. Enabling blob storage does not move existing snapshots. If an upload fails, the new snapshot is not committed. Keep access to the same storage to read snapshots already written there; a missing or unreadable object is not returned as an empty snapshot. If the request is interrupted after upload, an object may remain in storage without a PostgreSQL record. Such objects can be deleted after all writes are complete and you have reconciled against `query_history_samples.payload_blob`.

Both modules use the private namespace `history/v1/<UUID instance>/<UUID stream>/`. Do not expose this prefix through a public file gateway, and use separate storage for an environment copy. Back up PostgreSQL and BlobStore together.

## Build

Rust stable, edition 2024, PostgreSQL, `protoc`. Place `svod-kernel` 0.4 alongside, with `EventRouter`, `svod-plugin-host`, `svod-plugin-rbac`, `svod-plugin-protocol`, and `svod-plugin-sdk` for gRPC v3.

```sh
cargo test --locked
```

Integrating into the application from a sibling directory:

```toml
svod-plugin-history = { version = "0.1", path = "../svod-plugin-history" }
```

## License

Licensed under the [Apache License 2.0](LICENSE). See [NOTICE](NOTICE) for attribution.

Applications built on SVOD may optionally include the attribution **Powered by SVOD**.
