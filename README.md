# TripGo — репозиторий для лабораторных работ

HTTP-сервис лабораторных работ курса «Разработка микросервисов на Go». Он создаёт поездки,
отдаёт их по id и завершает. Данные хранятся в PostgreSQL, каждая смена статуса пишется в
`trip_status_history`. В ЛР1 сделаны основная часть и задание со звёздочкой с Docker.

В ЛР2 код разложен по слоям, к нему добавлены тесты, `golangci-lint` и OpenTelemetry. Снаружи
сервис ведёт себя так же, как после ЛР1. Задание со звёздочкой ЛР2 (мутационное тестирование) не
сделано.

В ЛР3 сервис принимает координаты поездки и отдаёт её маршрут. Поездки, от которых координат
давно нет, он опрашивает через Push Service. Из заданий со звёздочкой сделана выборка батчами.

В ЛР4 те же сценарии доступны по gRPC, а Push Service сервис вызывает по gRPC. Когда поездка
завершается, он публикует событие в Kafka. Команды на создание поездки он читает из топика.
Из двух заданий со звёздочкой сделана сквозная трассировка.

## Требования

Go 1.26+, Docker, [`tripgoctl`](https://github.com/course-go-autumn-2026/course-infra), `make`, `curl`
и `jq`, для `make lint` ещё `golangci-lint` v2. Ставить `oapi-codegen`, `goose` и `mockgen` не нужно: Makefile вызывает их через `go tool`.

С ЛР4 для `make generate` нужен `protoc`, код в репозитории сгенерирован версией 33.4. Плагины
`protoc-gen-go` и `protoc-gen-go-grpc` ставить не нужно, они тоже идут через `go tool`.

## Запуск

```bash
tripgoctl cluster start
tripgoctl environment start
make migrate
make run
```

Во втором терминале:

```bash
curl -s localhost:8080/ready   # {"status":"ok"}

TRIP_ID=$(curl -s -X POST localhost:8080/api/v1/trips -H 'Content-Type: application/json' -d '{
  "user_id": "5cb72c04-7650-45c9-a79b-bcdba0631e0c",
  "driver_id": "8860b315-ec86-42eb-a17c-7c163d721ff5",
  "start_point": {"latitude": 59.9398, "longitude": 30.3146},
  "end_point": {"latitude": 59.9290, "longitude": 30.3626},
  "price": 1450}' | jq -r .id)
curl -s localhost:8080/api/v1/trips/$TRIP_ID | jq             # 200, status active
curl -s -X POST localhost:8080/api/v1/trips/$TRIP_ID/finish | jq   # 200, status completed
curl -s -X POST localhost:8080/api/v1/trips/$TRIP_ID/finish | jq   # 409 trip_completed
```

Сервис останавливается по Ctrl+C. `tripgoctl environment stop` останавливает PostgreSQL, данные
сохраняются.

## HTTP API

Контракт: [`contracts/openapi/trip-service.openapi.yaml`](contracts/openapi/trip-service.openapi.yaml).

| Метод | Путь | Ответы |
|---|---|---|
| `POST` | `/api/v1/trips` | `201` и `Location`, `400`, `409 driver_busy`, `500` |
| `GET` | `/api/v1/trips/{tripId}` | `200`, `400`, `404 trip_not_found`, `500` |
| `POST` | `/api/v1/trips/{tripId}/finish` | `200`, `400`, `404 trip_not_found`, `409 trip_completed`, `500` |
| `POST` | `/api/v1/trips/{tripId}/positions` | `201`, `400`, `404 trip_not_found`, `409 trip_completed`, `500` |
| `GET` | `/api/v1/trips/{tripId}/positions` | `200`, `400`, `404 trip_not_found`, `500` |
| `GET` | `/health` | `200`, в базу не ходит |
| `GET` | `/ready` | `200` или `503`, если база недоступна |

Ошибки отдаются в `application/problem+json` (RFC 9457) с полем `code`. Заголовок
`Idempotency-Key` не используется, но если он передан, это должен быть UUID.

## Архитектура

Пакеты разложены по дереву из ТЗ §4.1. Зависимости направлены внутрь: транспорт и репозиторий
знают про usecase, usecase знает про домен, домен не знает ни про кого.

```
cmd/service             читает конфиг, зовёт container.New, запускает сервер, ждёт сигнала
internal/
  config                переменные окружения
  container             создаёт зависимости и связывает их, здесь же роутер chi
  domain/trip           статусы, переход Finish, проверки New, ошибки домена
  model                 данные, которые ходят между слоями: Trip, NewTrip, StatusChange
  usecase/trip/         по пакету на сценарий: create, get, finish
  http/trip/            по пакету на ручку: create, get, finish
  http/health           /health и /ready
  http/domainerror      ошибка → problem+json, в одном месте
  http/middleware       Recover → Tracing → Logging → Metrics
  repository/trip       SQL через squirrel, транзакция берётся из контекста
  infra/postgres        пул pgx и трейсер запросов; transaction — менеджер транзакций
  infra/telemetry       OpenTelemetry, логгер slog, метрики поездок
  generated             код по OpenAPI
```

Домен объявляет `type Trip model.Trip` с методом `Finish` и конструктором `New`, так что поля
поездки описаны один раз и конвертеров между структурами нет.

Интерфейсы лежат в `contract.go` того пакета, который ими пользуется. Usecase create сам пишет,
что ему нужно от репозитория (`Save` и `AddStatusChange`), ручка create пишет, что ей нужно от
usecase (`Create`). Поэтому интерфейсы узкие и легко мокаются, а реализация про потребителя не
знает. Моки генерирует `mockgen` в `mocks_test.go`, лишние импорты между слоями ловит `depguard`.

Сверх дерева ТЗ добавлен только `http/health`: проб в дереве нет, а ручке нужен свой пакет. Путь
`cmd/service` взят из ТЗ, хотя в `conventions.md` написано `cmd/trip-service`.

## Опрос устаревших поездок

![Устройство опроса устаревших поездок](https://raw.githubusercontent.com/course-go-autumn-2026/course/15cc21faa21af9bccbd40fd44ce6138098de08b9/homework/assets/lab3.png)

Если активная поездка дольше `POSITION_STALE_AFTER` не присылает координаты, сервис просит их у
водителя: шлёт в Push Service команду `REQUEST_POSITION`.

Схема:

1. Сканер раз в `POSITION_CHECK_INTERVAL` читает из базы устаревшие поездки порциями, начиная с
   тех, что молчат дольше всех, и кладёт их в очередь.
2. Очередь лежит в памяти, её размер ограничен. Одна поездка в ней дважды не стоит.
3. Воркеры берут поездки из очереди. Если координата успела прийти, пока поездка ждала, воркер
   её пропускает.
4. Push Service получает от воркера команду `REQUEST_POSITION`. Воркер ждёт ответа до таймаута
   и запрос не повторяет: поездку и так найдёт следующий обход.

Параметры, в скобках значения из `.env.example`:

- `POSITION_CHECK_INTERVAL` (`30s`): как часто сканер проверяет поездки;
- `POSITION_STALE_AFTER` (`60s`): сколько поездка может молчать;
- `POSITION_WORKERS` (`4`): число воркеров;
- `POSITION_QUEUE_SIZE` (`100`): размер очереди;
- `POSITION_SCAN_BATCH_SIZE` (`100`): сколько поездок сканер читает одним запросом;
- `PUSH_GRPC_ADDR`: адрес Push Service;
- `PUSH_REQUEST_TIMEOUT` (`1s`): таймаут запроса в Push Service.

Если очередь заполнена, сканер не ждёт. Поездку, которой не хватило места, он считает в
`tripgo.stale_checks{result="dropped"}`, пишет `Warn` в лог и заканчивает обход. Поездка не
теряется: на следующем тике она снова попадёт в выборку.

## gRPC

Контракт: [`contracts/proto/trip/v1/trip_service.proto`](contracts/proto/trip/v1/trip_service.proto),
сервис `tripgo.trip.v1.TripService`. Сервер слушает `GRPC_ADDR`, health и reflection включены,
так что методы видно через `grpcurl -plaintext localhost:9091 list`.

| Метод | То же по HTTP |
|---|---|
| `CreateTrip` | `POST /api/v1/trips` |
| `GetTrip` | `GET /api/v1/trips/{tripId}` |
| `FinishTrip` | `POST /api/v1/trips/{tripId}/finish` |
| `AddPosition` | `POST /api/v1/trips/{tripId}/positions` |
| `ListPositions` | `GET /api/v1/trips/{tripId}/positions` |

Оба транспорта вызывают одни и те же usecase. Ошибка превращается в код в одном месте,
[`internal/grpc/domainerror`](internal/grpc/domainerror/domainerror.go):

| Ошибка | HTTP | gRPC |
|---|---|---|
| запрос не прошёл проверку | `400` | `INVALID_ARGUMENT` |
| поездка не найдена | `404 trip_not_found` | `NOT_FOUND` |
| у водителя уже есть активная поездка | `409 driver_busy` | `ALREADY_EXISTS` |
| поездка уже завершена | `409 trip_completed` | `FAILED_PRECONDITION` |
| всё остальное | `500` | `INTERNAL` |

Гейтвей Push Service переведён на gRPC. HTTP-реализация удалена, переменной `PUSH_HTTP_URL`
больше нет.

## События и команды

Контракт: [`contracts/events/README.md`](contracts/events/README.md). Сообщения идут в JSON.

| Топик | Что делает сервис | Ключ | Заголовки |
|---|---|---|---|
| `trip.events.v1` | пишет `TripCompletedEvent`, когда поездка завершена | `trip_id` | `event_type`, `event_id`, `content-type` |
| `trip.commands.v1` | читает `CreateTripCommand` в группе `trip-service` | `driver_id` | `content-type` |
| `trip.commands.v1.dlq` | пишет команды, которые не смог обработать | как у команды | как у команды и шесть `dlq.*` |

К каждой записи, которую пишет, сервис добавляет заголовок `traceparent`. Если он есть у
команды, её обработка продолжает трейс отправителя. В записи DLQ значение заголовка новое, от
публикации в DLQ.

Команда создаёт поездку так же, как `POST /api/v1/trips`. Её `command_id` пишется в
`processed_commands` в одной транзакции с поездкой, поэтому повторная доставка вторую поездку
не создаёт.

Как консьюмер обрабатывает ошибки:

1. Автокоммит выключен. Оффсет коммитится после каждого сообщения, когда оно обработано или
   лежит в DLQ.
2. Битый JSON, ошибка проверки, занятый водитель и сбой базы обрабатываются одинаково.
   Сообщение уходит в `trip.commands.v1.dlq` с теми же ключом, телом и заголовками, к ним
   добавляются `dlq.reason`, `dlq.error`, `dlq.original_topic`, `dlq.original_partition`,
   `dlq.original_offset` и `dlq.occurred_at`. В лог пишется `Error`, оффсет коммитится,
   консьюмер читает дальше. Повторных попыток нет.
3. Если запись в DLQ не удалась, оффсет не коммитится. Консьюмер повторяет запись через
   `BROKER_REQUEST_TIMEOUT`, пока брокер её не примет.
4. При остановке сервиса текущая команда дорабатывается. Остальные прочитаются при следующем
   запуске.
5. Пока брокер недоступен, консьюмер пишет `Warn` и ждёт. HTTP и gRPC в это время работают,
   `/ready` брокер не проверяет.

### Где теряется событие

`TripCompletedEvent` публикуется после коммита транзакции, которая завершает поездку. Если
брокер не подтвердил запись за `BROKER_REQUEST_TIMEOUT`, поездка остаётся завершённой, клиент
получает `200`, в логе появляется `Error`, а в метрике `tripgo.events.published{result="error"}`.
Повторной отправки нет. Запись, которую брокер не успел подтвердить, иногда всё же доходит
позже. Если процесс упал между коммитом и публикацией, события нет и следа в логе тоже нет.
Это закроет outbox в ЛР5.

## Наблюдаемость

Логи идут в stdout в JSON, внутри запроса в них есть `trace_id` и `span_id`. Трейсы и метрики
уходят по OTLP в коллектор окружения, адреса Jaeger и Grafana печатает `tripgoctl connect`. Если
коллектор недоступен, сервис продолжает работать. Метрики: `http.server.request.duration`,
`http.server.active_requests`, `db.client.operation.duration`, `tripgo.trips.created` и
`tripgo.trips.completed`.

## Переменные окружения

Все, кроме `OTEL_METRIC_EXPORT_INTERVAL`, обязательны: без любой из них сервис не стартует и перечисляет все ошибки сразу. `.env` создаёт
tripgoctl, примеры значений лежат в [`.env.example`](.env.example).

| Переменная | Назначение |
|---|---|
| `HTTP_ADDR` | адрес HTTP-сервера |
| `LOG_LEVEL` | `debug`, `info`, `warn` или `error` |
| `SHUTDOWN_TIMEOUT` | бюджет graceful shutdown |
| `DATABASE_URL` | подключение к PostgreSQL |
| `DATABASE_MAX_CONNS`, `DATABASE_MIN_CONNS` | размер пула |
| `DATABASE_MAX_CONN_LIFETIME` | время жизни соединения |
| `DATABASE_CONNECT_TIMEOUT` | таймаут подключения |
| `DATABASE_QUERY_TIMEOUT` | таймаут запроса к БД и проверки `/ready` |
| `HTTP_READ_HEADER_TIMEOUT`, `HTTP_READ_TIMEOUT`, `HTTP_WRITE_TIMEOUT`, `HTTP_IDLE_TIMEOUT` | таймауты HTTP-сервера |
| `POSITION_*`, `PUSH_GRPC_ADDR`, `PUSH_REQUEST_TIMEOUT` | опрос устаревших поездок, описаны в разделе выше |
| `GRPC_ADDR` | адрес gRPC-сервера |
| `BROKER_BROKERS` | адреса брокера через запятую |
| `BROKER_REQUEST_TIMEOUT` | таймаут запроса к брокеру |
| `TRIP_EVENTS_TOPIC`, `TRIP_COMMANDS_TOPIC`, `TRIP_COMMANDS_DLQ_TOPIC` | топики событий, команд и DLQ |
| `CONSUMER_GROUP` | группа консьюмера команд |
| `OTEL_SERVICE_NAME` | имя сервиса в телеметрии и поле `service` в логах |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | адрес коллектора |
| `OTEL_EXPORTER_OTLP_PROTOCOL` | только `http/protobuf` |
| `OTEL_RESOURCE_ATTRIBUTES` | `service.namespace` и `deployment.environment` |
| `OTEL_TRACES_SAMPLER` | сэмплирование трейсов |
| `OTEL_METRIC_EXPORT_INTERVAL` | интервал экспорта метрик в мс, по умолчанию 60000 |

HTTP-таймауты и `OTEL_METRIC_EXPORT_INTERVAL` добавлены сверх переменных курса. Они лежат в секции `[env]` файла
[`environment.toml`](environment.toml), и tripgoctl сам дописывает их в `.env`.
`BROKER_REQUEST_TIMEOUT` тоже наша и лежит там же.

## Команды

```bash
make
make run
make test
make test-integration
make lint
make generate
make migrate
make migrate-down
make docker-run
```

`make test` гоняет unit-тесты с `-race` и в конце печатает покрытие domain + usecase, база ему не
нужна. Тесты репозитория помечены тегом `integration` и запускаются через `make test-integration`
на базе из `DATABASE_URL`, так что сначала нужны `tripgoctl environment start` и `make migrate`.
Каждый такой тест сам создаёт свои данные и удаляет их, поэтому повторный запуск тоже проходит.
С ЛР4 `make test-integration` запускает ещё тесты клиента брокера и консьюмера. Им нужен брокер
из окружения, топики и группу они создают сами.

## Принятые решения

### Уровень изоляции

Read Committed, задаётся явно при старте транзакции. Его хватает: две
активные поездки запрещает индекс, повторное завершение отсекает блокировка строки (`SELECT … FOR UPDATE`). На Repeatable
Read и Serializable те же конфликты давали бы ошибки `40001`, которые пришлось бы повторять.

### Менеджер транзакций

Менеджер реализует `Do(ctx, fn)`
([`internal/infra/postgres/transaction/manager.go`](internal/infra/postgres/transaction/manager.go)). Он кладёт транзакцию в
контекст, репозиторий берёт её оттуда, а без неё работает через пул. Успешный `fn` завершается
`COMMIT`, ошибка или паника `ROLLBACK`. Вложенный `Do` работает в той же транзакции. Поездка и
запись в `trip_status_history` создаются в одном `Do`. Бизнес-код не импортирует `pgx`.

### Одна активная поездка на водителя

Её обеспечивает частичный уникальный индекс:

```sql
CREATE UNIQUE INDEX IF NOT EXISTS trips_driver_active_uniq ON trips (driver_id) WHERE status = 'active';
```

Второй одновременный `INSERT` ждёт первый и получает ошибку `23505`, которую репозиторий
превращает в `trip.ErrDriverBusy`, а транспорт в `409 driver_busy`.

### Валидация запроса

Тело `POST /api/v1/trips` разбирается в тип с полями-указателями, чтобы отсутствующее поле
отличалось от нуля. Неизвестные поля отклоняются, а диапазоны координат и цену проверяет домен.
Тест сверяет поля этого типа со сгенерированным `api.TripData`. Ключи JSON при этом сравниваются
без учёта регистра, и `"USER_ID"` тоже примется как `user_id`: строгая проверка потребовала бы
второго прохода по телу.

### Телеметрия

Провайдеры OpenTelemetry передаются явно: в `otelhttp`, в трейсер pgx и в метрики. Глобально
задан только обработчик ошибок экспорта, чтобы эти ошибки попадали в наш лог на уровне `Warn`.

## Docker

```bash
make docker-run
curl -s localhost:18080/ready
docker stop trip-service
```

Образ собирается в две стадии: итоговый слой на distroless, внутри только бинарь,
запуск не от root. База остаётся в tripgoctl, контейнер подключается к ней через docker-сеть `kind`.
Телеметрия из контейнера не уходит: адрес коллектора в `.env` указывает на `localhost` хоста. Сам
`docker` Makefile запускает без `OTEL_EXPORTER_OTLP_ENDPOINT`, иначе Docker CLI отправлял бы в
Jaeger свои спаны под именем `trip-service`.

Образ весит 43,6 МБ, в ЛР1 было 20,7 МБ: добавились OpenTelemetry, gRPC и клиент Kafka.

В ЛР4 контейнер публикует ещё gRPC на `127.0.0.1:19091`. Брокер из него недоступен: Redpanda
объявляет клиентам адрес `localhost`. Поэтому в контейнере события не публикуются, команды не
читаются, а `finish` отвечает на `BROKER_REQUEST_TIMEOUT` позже.
