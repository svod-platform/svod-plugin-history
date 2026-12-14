# svod-plugin-history

Ручные снимки, фиксация изменений и регулярный опрос в PostgreSQL.

Добавьте `HistoryPlugin` после `PluginHost`. Администратор задаёт `PUT /history/{id}/{name}/{variant}` с `args` и `mode`: `snapshot`, `update`, `interval` с `interval_seconds` или `off`. `POST .../snapshot` принимает аргументы запроса. Для чтения через `POST .../read` нужны `queries.execute` и `history.read` на подключение. Укажите `args` и при необходимости `from_ms`, `until_ms`, `limit`, `before`. Отключение не стирает накопленную историю. Для опроса нужен порт `JobQueue`, например из `svod-plugin-jobs-pg`.

## Сборка

Rust stable, редакция 2024, PostgreSQL, `protoc`. Рядом с каталогом этого крейта разместите репозитории организации [svod-platform](https://github.com/svod-platform): `svod-kernel` (0.4, ветка `migrate/jiff-diesel-2.4`), `svod-plugin-host`, `svod-plugin-rbac`, `svod-plugin-protocol`, `svod-plugin-sdk`.

```sh
cargo test --locked
```

Подключение в продукте из соседнего каталога:

```toml
svod-plugin-history = { version = "0.1", path = "../svod-plugin-history" }
```
