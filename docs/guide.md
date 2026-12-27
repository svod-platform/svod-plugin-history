# History integration guide

## Data model and authorization

A stream corresponds to a connection instance, query name and variant, contract version, current access scope, and validated argument set. History is shared only when callers have access to the query and all of its declared dependencies and bound services. Changing the effective access scope starts a separate stream; configure a policy for that scope before collecting samples. Personal queries and queries that can discover caller-specific imported commands do not support shared history. Old unscoped samples are retained during upgrades but are not served because their original access requirements are unknown.

Use the product's authentication mechanism. Management requires the admin capability plus `queries.execute` on the connection; reading additionally requires `history.read` on the connection as well as query access. Archiving requires both management and reading permissions. The host resolves current bindings and rechecks access before returning results.

## HTTP API

All paths below are relative to the standard host prefix `/api/v1`. Replace `local/runtime/current` with the connection ID, query name and variant present in your product.

| Method and route | Body / response |
| --- | --- |
| PUT `/history/{id}/{name}/{variant}` | Policy with args, mode, optional interval_seconds and retention_seconds; 204. |
| POST `/history/{id}/{name}/{variant}/snapshot` | Raw argument object, not an args wrapper; 201 with numeric sample ID. Requires snapshot mode. |
| POST `/history/{id}/{name}/{variant}/read` | Range with args and optional from_ms, until_ms, limit, before; 200 page. |
| POST `/history/{id}/{name}/{variant}/archive` | With archive extension; args and sample_id; 200 key. |

In an authenticated local test product, with an existing eligible variant taking no arguments:

```sh
HISTORY=http://localhost:3000/api/v1/history/local/runtime/current
curl -X PUT "$HISTORY" -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' -d '{"args":{},"mode":"snapshot"}'
curl -X POST "$HISTORY/snapshot" -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' -d '{}'
curl -X POST "$HISTORY/read" -H "Authorization: Bearer $TOKEN" \
  -H 'Content-Type: application/json' -d '{"args":{},"limit":10}'
```

Use the origin and authentication mechanism configured in your product. Query arguments must match the variant declaration. A 404 can mean no eligible stream is configured; a 409 can mean mode or access scope changed; 429 indicates a quota limit. Do not retry blindly on a configuration or authorization error.

### Periodic capture and completeness

Enable polling by setting mode to `interval` with `interval_seconds` 1–31,536,000; all other modes must omit the interval or set it to null. Set `retention_seconds` 1–315,360,000 to expire sample and gap data, or omit it to retain indefinitely. The core schedules `history.poll` and `history.prune` jobs when runtime scheduling is enabled. Worker retries and gaps are tracked; a long outage is not silently treated as full coverage.

A read page contains `mode`, `interval_seconds`, `samples`, `next_before` and `completeness`. Samples are newest first and include `id`, `captured_ms`, `mode`, `package_version`, and `rows`. Use Unix milliseconds for the half-open range [from_ms, until_ms); limit defaults to 10 and must be 1–20. Pass next_before as before to continue. Coverage is complete only for a bounded request entirely inside checked interval coverage with no gaps. Inspect `completeness.gaps`, `more_gaps`, `tracked_from_ms`, `checked_until_ms`, and `retention_seconds` separately from page size.

The history store registers a diagnostics probe reporting active, unloaded, stale and missed interval counts. PostgreSQL migrations manage history tables; do not manually delete them to disable the plugin.

## Archiving and storing snapshots in BlobStore

`HistoryPlugin::core()` stores snapshots in PostgreSQL. To archive or store content in `BlobStore`, register the required extension after the history core and the default `BlobStore` provider:

```rust
Box::new(svod_plugin_history::HistoryArchivePlugin),
Box::new(svod_plugin_history::HistoryBlobStoragePlugin),
```

`HistoryArchivePlugin` adds `POST /api/v1/history/{id}/{name}/{variant}/archive`. Pass the same `args` as when reading, and the `sample_id` from the `/read` response, for example `{"args":{},"sample_id":42}`. Requires administrator permissions, `queries.execute`, and `history.read` on the connection. The `200` response contains the archive copy's `key` in the private `BlobStore`. The object's JSON matches the snapshot from `/read`. Repeated requests return the same key; if different data already exists under it, the server responds with `409`. A storage error does not delete the snapshot or change its settings. Without the module, neither the route nor its OpenAPI description is available.

`HistoryBlobStoragePlugin` stores results of new snapshots in BlobStore, while keeping dates, modes, versions, links, and change tracking in PostgreSQL. Enabling blob storage does not move existing snapshots. If an upload fails, the new snapshot is not committed. Keep access to the same storage to read snapshots already written there; a missing or unreadable object is not returned as an empty snapshot. If the request is interrupted after upload, an object may remain in storage without a PostgreSQL record. Such objects can be deleted after all writes are complete and you have reconciled against `query_history_samples.payload_blob`.

Both modules use the private namespace `history/v1/<UUID instance>/<UUID stream>/`. Do not expose this prefix through a public file gateway, and use separate storage for an environment copy. Back up PostgreSQL and BlobStore together.
