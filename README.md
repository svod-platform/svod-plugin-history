# svod-plugin-history

Persist query snapshots, record changed results and poll dynamic integrations on a schedule. History is scoped to the query arguments, contract and effective access; the plugin is not a generic event log.

## Integrate

Add the history core to a product using the dynamic plugin host, RBAC, PostgreSQL and a JobQueue provider (for example [svod-plugin-jobs-pg](https://github.com/svod-platform/svod-plugin-jobs-pg)):

```rust
Box::new(svod_plugin_history::HistoryPlugin::core()),
```

The manifest ID is `history`; kernel 0.4, plugin-host 0.1, RBAC 0.1. The host runs the plugin's migrations. A PostgreSQL pool and a JobQueue port are required even if interval sampling is not configured.

## Usage

For an existing eligible dynamic query, an administrator configures the argument-specific policy and takes a sample or enables scheduled polling. Authorized readers retrieve samples and coverage information through the History API.

| Mode | Behavior |
| --- | --- |
| `off` | Stop new observations; retained history remains. |
| `snapshot` | Capture manually on request. |
| `update` | Record results as changes are observed through published query execution. |
| `interval` | Poll regularly using the job queue. |

See the [integration guide](docs/guide.md) for request examples, permissions, retention, coverage gaps and BlobStore extensions.

## Build from source

Use stable Rust (edition 2024) and install native prerequisites (Debian/Ubuntu: `sudo apt-get install libpq-dev protobuf-compiler`). Cargo uses sibling path dependencies, including optional dependencies of transitive manifests. Check out a mutually compatible set of SVOD revisions in the same parent directory:

```sh
for repo in svod-kernel svod-tracing svod-plugin-host svod-plugin-rbac svod-plugin-sdk svod-plugin-protocol svod-plugin-auth svod-plugin-notifications svod-plugin-history; do
  git clone "https://github.com/svod-platform/$repo.git"
done
cd svod-plugin-history
cargo test --locked
```

Some integration tests are ignored by default because they require a running PostgreSQL instance. To run them, point `SVOD_TEST_DATABASE_URL` at a disposable test database (never your production database) and run `cargo test --locked -- --ignored`.

To add this crate to a sibling product checkout, use:

```toml
svod-plugin-history = { version = "0.1", path = "../svod-plugin-history" }
```

See the [SVOD platform overview](https://github.com/svod-platform) for the architecture and other modules.

See the [SVOD workspace setup and dependency map](https://github.com/svod-platform/.github/blob/main/docs/workspace.md) for the full source checkout.

## License

Licensed under the [Apache License 2.0](LICENSE). See [NOTICE](NOTICE) for attribution.

Applications built on SVOD may optionally include the attribution **Powered by SVOD**.
