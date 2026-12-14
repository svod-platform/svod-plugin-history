# svod-plugin-history

Ручные снимки, фиксация изменений и регулярный опрос в PostgreSQL.

Добавьте `HistoryPlugin::core()` после `PluginHost::core(root)`. Администратор задаёт `PUT /history/{id}/{name}/{variant}` с `args` и `mode`: `snapshot`, `update`, `interval` с `interval_seconds` или `off`. `POST .../snapshot` принимает аргументы запроса. Для чтения через `POST .../read` нужны `queries.execute` и `history.read` на подключение. Укажите `args` и при необходимости `from_ms`, `until_ms`, `limit`, `before`. Отключение не стирает накопленную историю. Для опроса нужен порт `JobQueue`, например из `svod-plugin-jobs-pg`.

## Архив и хранение снимков в BlobStore

`HistoryPlugin::core()` сохраняет снимки в PostgreSQL. Для архива или хранения содержимого в `BlobStore` зарегистрируйте нужное расширение после ядра истории и поставщика `BlobStore` по умолчанию:

```rust
Box::new(svod_plugin_history::HistoryArchivePlugin),
Box::new(svod_plugin_history::HistoryBlobStoragePlugin),
```

`HistoryArchivePlugin` добавляет `POST /api/v1/history/{id}/{name}/{variant}/archive`. Передайте те же `args`, что при чтении, и `sample_id` из ответа `/read`, например `{"args":{},"sample_id":42}`. Нужны права администратора, `queries.execute` и `history.read` на подключение. Ответ `200` содержит `key` архивной копии в закрытом `BlobStore`. JSON объекта совпадает со снимком из `/read`. Повторный запрос возвращает тот же ключ; если под ним уже лежат другие данные, сервер отвечает `409`. Ошибка хранилища не удаляет снимок и не меняет его настройки. Без модуля нет ни маршрута, ни его описания в OpenAPI.

`HistoryBlobStoragePlugin` хранит результаты новых снимков в BlobStore, а даты, режимы, версии, ссылки и контроль изменений оставляет в PostgreSQL. Старые снимки по-прежнему читаются из PostgreSQL без переноса. При ошибке загрузки новый снимок не фиксируется. Сохраняйте доступ к тому же хранилищу для чтения уже записанных в него снимков; отсутствующий или нечитаемый объект не выдаётся за пустой снимок. При обрыве запроса после загрузки в хранилище может остаться объект без записи в PostgreSQL. Такие объекты можно удалять после завершения всех записей и сверки с `query_history_samples.payload_blob`.

Оба модуля используют закрытое пространство `history/v1/<UUID экземпляра>/<UUID потока>/`. Не открывайте этот префикс через публичный файловый шлюз и используйте отдельное хранилище для копии окружения. Резервируйте PostgreSQL и BlobStore вместе.

## Сборка

Rust stable, редакция 2024, PostgreSQL, `protoc`. Разместите рядом `svod-kernel` 0.4 с `EventRouter`, `svod-plugin-host`, `svod-plugin-rbac`, `svod-plugin-protocol` и `svod-plugin-sdk` для gRPC v2.

```sh
cargo test --locked
```

Подключение в продукте из соседнего каталога:

```toml
svod-plugin-history = { version = "0.1", path = "../svod-plugin-history" }
```
