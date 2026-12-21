# Лабораторная 5

## Запуск

Для запуска нужно поднять окружение (postgres, телеметрию, заглушку Push Service и Redpanda), применить миграции и запустить сам сервис:

```bash
tripgoctl cluster start
tripgoctl environment start
make migrate
make run
```

Адреса Jaeger, Grafana, Prometheus и Redpanda Console печатает `tripgoctl connect`.

## Тесты и линтер

- `make lint` запускает `golangci-lint`.
- `make test` запускает unit-тесты с `-race` и печатает покрытие `domain + usecase`.
- `make test-integration` проверяет репозитории, консьюмер и outbox на postgres из `DATABASE_URL` и брокере из `BROKER_BROKERS`, поэтому окружение `tripgoctl` должно быть поднято.
- `make generate` генерирует код по OpenAPI и protobuf (нужен `protoc`) и моки.

Интеграционные тесты отделены билд-тегом `integration`, каждый тест создаёт и удаляет свои данные.

## Переменные окружения

Все переменные обязательные, кроме `OTEL_EXPORTER_OTLP_PROTOCOL`, `OTEL_RESOURCE_ATTRIBUTES` и `OTEL_TRACES_SAMPLER`.

| Переменная | Пример | Назначение |
|---|---|---|
| `HTTP_ADDR` | `:8080` | адрес HTTP-сервера |
| `GRPC_ADDR` | `:9091` | адрес gRPC-сервера |
| `HTTP_READ_TIMEOUT` | `5s` | суммарный таймаут запроса |
| `HTTP_READ_HEADER_TIMEOUT` | `2s` | таймаут для получения хэдеров запроса |
| `HTTP_WRITE_TIMEOUT` | `10s` | таймаут ответа |
| `HTTP_IDLE_TIMEOUT` | `60s` | таймаут keep-alive соединений |
| `LOG_LEVEL` | `info` | уровень логов |
| `SHUTDOWN_TIMEOUT` | `10s` | таймаут ожидания для graceful shutdown |
| `DATABASE_URL` | `postgres://...` | URL PostgreSQL |
| `DATABASE_MAX_CONNS` | `10` | максимальный размер пула соединений |
| `DATABASE_MIN_CONNS` | `2` | минимальный размер пула |
| `DATABASE_MAX_CONN_LIFETIME` | `30m` | через сколько соединение пересоздаётся |
| `DATABASE_CONNECT_TIMEOUT` | `5s` | таймаут подключения к базе |
| `DATABASE_QUERY_TIMEOUT` | `3s` | таймаут каждого запроса к базе, в том числе `BEGIN` и `COMMIT` |
| `IDEMPOTENCY_KEY_TTL` | `24h` | время жизни ключа идемпотентности |
| `POSITION_CHECK_INTERVAL` | `30s` | период тикера сканера, он же пауза между повторными пушами |
| `POSITION_STALE_AFTER` | `60s` | через сколько без координат поездка считается устаревшей |
| `POSITION_WORKERS` | `4` | число воркеров |
| `POSITION_QUEUE_SIZE` | `100` | ёмкость очереди |
| `POSITION_SCAN_BATCH_SIZE` | `100` | размер порции выборки |
| `PUSH_GRPC_ADDR` | `localhost:9095` | gRPC-адрес Push Service |
| `PUSH_REQUEST_TIMEOUT` | `1s` | таймаут одной попытки запроса в Push Service |
| `PUSH_TASK_TIMEOUT` | `3s` | общий бюджет задачи воркера: все попытки, ожидания backoff и токена |
| `PUSH_RETRY_MAX_ATTEMPTS` | `3` | максимум попыток, включая первую |
| `PUSH_BACKOFF_INITIAL` | `100ms` | задержка перед первым повтором |
| `PUSH_BACKOFF_MAX` | `2s` | потолок задержки |
| `PUSH_BACKOFF_MULTIPLIER` | `2.0` | множитель задержки, не меньше `1` |
| `PUSH_BACKOFF_JITTER` | `0.2` | доля случайного разброса задержки, от `0` до `1` |
| `PUSH_RATE_LIMIT_RPS` | `20` | скорость пополнения токенов в секунду |
| `PUSH_RATE_LIMIT_BURST` | `40` | ёмкость ведра токенов |
| `PUSH_BREAKER_FAILURE_THRESHOLD` | `5` | сколько ошибок подряд открывает брейкер |
| `PUSH_BREAKER_OPEN_TIMEOUT` | `10s` | сколько брейкер стоит открытым до `half-open` |
| `PUSH_BREAKER_SUCCESS_THRESHOLD` | `2` | сколько успешных проб закрывают брейкер, оно же число одновременных проб |
| `BROKER_BROKERS` | `localhost:19092` | адреса брокеров через запятую |
| `BROKER_REQUEST_TIMEOUT` | `3s` | таймаут запросов к брокеру |
| `BROKER_BACKOFF_INITIAL` | `1s` | задержка перед первым повтором публикации в Kafka |
| `BROKER_BACKOFF_MAX` | `1m` | потолок задержки |
| `BROKER_BACKOFF_MULTIPLIER` | `2.0` | множитель задержки |
| `BROKER_BACKOFF_JITTER` | `0.2` | доля случайного разброса задержки |
| `OUTBOX_POLL_INTERVAL` | `1s` | период опроса `outbox_events` |
| `OUTBOX_BATCH_SIZE` | `100` | сколько событий забирается за одну транзакцию |
| `TRIP_EVENTS_TOPIC` | `trip.events.v1` | топик событий |
| `TRIP_COMMANDS_TOPIC` | `trip.commands.v1` | топик команд |
| `TRIP_COMMANDS_DLQ_TOPIC` | `trip.commands.v1.dlq` | DLQ команд |
| `CONSUMER_GROUP` | `trip-service` | consumer-группа |
| `OTEL_SERVICE_NAME` | `trip-service` | имя сервиса в телеметрии и логах |
| `OTEL_EXPORTER_OTLP_ENDPOINT` | `http://localhost:4318` | адрес коллектора |
| `OTEL_EXPORTER_OTLP_PROTOCOL` | `http/protobuf` | протокол OTLP |
| `OTEL_RESOURCE_ATTRIBUTES` | `service.namespace=tripgo,...` | атрибуты ресурса |
| `OTEL_TRACES_SAMPLER` | `parentbased_always_on` | сэмплер |

Таймаутов HTTP-сервера, `IDEMPOTENCY_KEY_TTL`, `POSITION_SCAN_BATCH_SIZE`, `BROKER_REQUEST_TIMEOUT`, `BROKER_BACKOFF_*`, `PUSH_TASK_TIMEOUT` и `PUSH_BREAKER_*` нет в дефолтных значениях курса, поэтому они заданы в секции `[env]` файла `environment.toml`.

## Архитектура

```
http -------> usecase ---> domain <--- repository ---> infra/postgres
  |              |                         |
  +---> model <--+-------------------------+
container ---> все пакеты
```

gRPC и консьюмер подключены к usecase так же, как HTTP.

- `domain/trip`: поездка, переход `Finish`, валидация и доменные ошибки. Не зависит от других слоёв.
- `usecase/trip/{create,get,finish}`: сценарии, знают только домен и свои интерфейсы.
- `http/trip/{create,get,finish}`: хендлеры. `http/domainerror` является единственным местом, где ошибка превращается в HTTP-ответ.
- `usecase/position/{save,list}`, `http/position/{save,list}`: сохранение координаты и маршрут.
- `repository/{trip,position,idempotency,command,outbox}`: запросы через squirrel и pgx.
- `worker/positions`: сканер, очередь и пул воркеров опроса устаревших поездок.
- `worker/outbox`: фоновый publisher событий из `outbox_events`.
- `grpc/trip/{create,get,finish,addposition,listpositions}`: gRPC-ручки. `grpc/protoconv` конвертирует proto и домен, `grpc/domainerror` переводит ошибки в gRPC-коды.
- `consumer/tripcommands`: обработка `CreateTripCommand` и отправка в DLQ.
- `producer/tripevents`: формирует `TripCompletedEvent` и кладёт его в outbox.
- `gateway/push`: gRPC-клиент Push Service с ретраями, лимитером и брейкером.
- `infra/retry`, `infra/ratelimit`, `infra/breaker`: backoff и ретраи, token bucket, circuit breaker.
- `infra/kafka`: producer и consumer на franz-go.
- `infra/rpc`: трассировка и метрики для gRPC-сервера и клиента.
- `infra/postgres`, `infra/telemetry`: пул, менеджер транзакций, OpenTelemetry и логгер.
- `generated`: код из `contracts/proto`.
- `container`: единственное место, где создаются реализации и связываются между собой.

Правила зависимостей проверяет `depguard` в `make lint`.

## Опрос устаревших поездок

```
тикер ---> сканер ---> очередь ---> воркеры ---> Push Service
             ^            ^
             |            |
            БД      POST /positions (отмена)
```

На каждом тике сканер читает из бд поездки, по которым координат не было дольше `POSITION_STALE_AFTER` (если координат не было вообще, считается от `started_at`). Чтение идёт порциями по `POSITION_SCAN_BATCH_SIZE`, от самых давно молчащих. Каждая поездка ставится в очередь неблокирующе, результат пишется в `tripgo.stale_checks{result}`. Тики не накладываются: сканер один, и следующий тик он читает только после окончания обхода.

Очередь хранит поездки, которые ждут обработки или обрабатываются прямо сейчас, поэтому одна поездка не может попасть в неё дважды. Все операции с очередью идут под одним мьютексом, и проверка дубликата со вставкой атомарны. Пришедшая координата удаляет поездку из очереди, и запрос не уходит (`tripgo.position_requests{result="cancelled"}`). Кроме того, координата помечает поездку до начала следующего обхода: если сканер прочитал её из бд до прихода координаты, а в очередь ставит уже после, задача не создаётся, и лишний пуш не уходит. В метрике такой случай считается как `duplicate`. Отметку об отправленной команде не храним, поэтому неответившее устройство получит повторный пуш на следующем тике, то есть не чаще раза в `POSITION_CHECK_INTERVAL`.

Когда очередь заполнена, новая поездка сравнивается с самой свежей в очереди. Если новая молчит дольше, она занимает место, а вытесненная дропается, иначе дропается сама новая. Дроп увеличивает `tripgo.stale_checks{result="dropped"}` и пишет `Warn`. После любого дропа, новой поездки или вытесненной, обход на этом тике прекращается: очередь заполнена, а следующие поездки в выборке ещё свежее. Поездка при этом не теряется: координат по ней всё ещё нет, и она попадёт в выборку следующего тика.

Вызов Push Service идёт через ретраи, брейкер и лимитер (см. [«Устойчивость»](#устойчивость)). Если задача не удалась, ошибка пишется в `Warn` и в `tripgo.position_requests{result="error"}`, воркер переходит к следующей задаче.

Остановка идёт в порядке: HTTP- и gRPC-серверы, консьюмер команд, сканер, воркеры дорабатывают очередь, outbox publisher дописывает текущую пачку, затем закрываются клиенты и пул БД. Бюджет общий, `SHUTDOWN_TIMEOUT`. Дедлайн ограничивает и ожидание сканера, и ожидание воркеров. Если они не успели, их контекст отменяется и `Stop` возвращается сразу, не дожидаясь, пока прерванные запросы завершатся. Оставшиеся в очереди поездки опросит следующий запуск сервиса.

## Устойчивость

### Retry с backoff

Задержка перед повтором `n` равна `PUSH_BACKOFF_INITIAL × PUSH_BACKOFF_MULTIPLIER^n` с разбросом ±`PUSH_BACKOFF_JITTER` и не больше `PUSH_BACKOFF_MAX`. Попыток не больше `PUSH_RETRY_MAX_ATTEMPTS`, все вместе укладываются в `PUSH_TASK_TIMEOUT`.

Ретраятся `UNAVAILABLE`, `DEADLINE_EXCEEDED` и `RESOURCE_EXHAUSTED`, остальные ошибки нет. Публикация в Kafka повторяется с параметрами `BROKER_BACKOFF_*` без лимита попыток.

### Rate limiter

Token bucket на `PUSH_RATE_LIMIT_BURST` токенов, пополняется на `PUSH_RATE_LIMIT_RPS` в секунду. Токен берёт каждая попытка.

Если токенов нет, воркер ждёт, пока успевает до дедлайна задачи, иначе задача сразу завершается ошибкой. Ждать лучше, чем отклонять сразу, потому что задачи фоновые и короткая задержка лучше пропущенного пуша.

## Transactional outbox

Завершение поездки пишет событие в `outbox_events` в той же транзакции. Publisher раз в `OUTBOX_POLL_INTERVAL` забирает до `OUTBOX_BATCH_SIZE` событий через `FOR UPDATE SKIP LOCKED`, публикует их и проставляет `published_at`. При ошибке увеличивается `attempts` и по backoff сдвигается `next_attempt_at`. Для каждой поездки берётся только самое раннее неопубликованное событие, поэтому порядок сохраняется.

## gRPC

Контракт: `contracts/proto/trip/v1/trip_service.proto`. Методы повторяют HTTP-ручки:

| Метод | HTTP |
|---|---|
| `CreateTrip` | `POST /api/v1/trips` |
| `GetTrip` | `GET /api/v1/trips/{tripId}` |
| `FinishTrip` | `POST /api/v1/trips/{tripId}/finish` |
| `AddPosition` | `POST /api/v1/trips/{tripId}/positions` |
| `ListPositions` | `GET /api/v1/trips/{tripId}/positions` |

Из `ListPositionsRequest` убраны `from`, `to` и `limit`, потому что HTTP-ручка тоже не фильтрует. Их номера зарезервированы.

| Ошибка | gRPC | HTTP |
|---|---|---|
| валидация | `INVALID_ARGUMENT` | `400` |
| `ErrTripNotFound` | `NOT_FOUND` | `404` |
| `ErrTripCompleted` | `FAILED_PRECONDITION` | `409` |
| `ErrDriverBusy` | `ALREADY_EXISTS` | `409` |
| отмена или дедлайн контекста | `CANCELED`, `DEADLINE_EXCEEDED` | |
| прочее | `INTERNAL` | `500` |

Interceptor'ы: метрики, recover, логирование с переводом ошибки в код. Трассировка подключена через otelgrpc. Включены health check и reflection.

Push Service теперь вызывается по gRPC, HTTP-реализация гейтвея удалена. Соединение одно на весь сервис, у каждого вызова таймаут `PUSH_REQUEST_TIMEOUT`. Код ответа виден в логе воркера и в метрике `rpc.client.duration`.

## События и команды

| Топик | Ключ | Заголовки |
|---|---|---|
| `trip.events.v1` | `trip_id` | `event_type`, `event_id`, `content-type`, `traceparent` |
| `trip.commands.v1` | `driver_id` | `content-type` |
| `trip.commands.v1.dlq` | ключ исходного сообщения | исходные и `dlq.*` |

### Публикация события

`TripCompletedEvent` пишется в outbox в одной транзакции с завершением поездки (см. [«Transactional outbox»](#transactional-outbox)). Если запись не удалась, завершение откатывается и клиент получает `500`.

### Обработка команд

Автокоммит выключен, оффсет коммитится после обработки сообщения. На каждую партицию свой воркер, поэтому внутри партиции порядок сохраняется, а партиции обрабатываются независимо. Пока воркер занят, его партиция стоит на паузе, чтобы она не задерживала остальные. При остановке воркер доделывает текущее сообщение.

| Что пришло | Что делаем | `tripgo.commands.consumed` |
|---|---|---|
| новая команда | создаём поездку | `ok` |
| `command_id` уже был | ничего | `duplicate` |
| не JSON | DLQ, `malformed` | `dlq` |
| не прошла валидацию | DLQ, `invalid` | `dlq` |
| водитель занят | DLQ, `driver_busy` | `dlq` |
| другая ошибка | DLQ, `processing_failed` | `dlq` |

Идемпотентность: в одной транзакции вставляем `command_id` в `processed_commands` с `ON CONFLICT DO NOTHING`, затем создаём поездку. Если строка не вставилась, это повтор. Внешний ключ на `trips` отложен до коммита, поэтому `command_id` проверяется раньше поездки, и повтор не превращается в `driver_busy`.

В DLQ сообщение уходит без изменений, с заголовками `dlq.reason`, `dlq.error`, `dlq.original_topic`, `dlq.original_partition`, `dlq.original_offset`, `dlq.occurred_at`. Потом коммитится оффсет. Ретраев обработки нет. Если не удалось записать в DLQ, оффсет не коммитится и запись повторяется с экспоненциальной задержкой `BROKER_BACKOFF_*`. Сообщения из DLQ разбирает человек и при необходимости кладёт исправленную команду обратно в топик.

`tripgo.consumer.lag` считается по партициям, которые читает этот экземпляр сервиса.

### Сквозная трассировка

Контекст передаётся в W3C TraceContext: в gRPC через метаданные, в Kafka через заголовок `traceparent`. Консьюмер продолжает трейс из заголовков, поэтому публикация, обработка и запись в бд видны в Jaeger одним трейсом.

## Принятые решения

### Запрос выборки и индекс

```sql
SELECT id, driver_id, COALESCE(last_position_at, started_at) FROM trips
WHERE status = 'active'
  AND COALESCE(last_position_at, started_at) < now() - make_interval(secs => $1)
  AND (COALESCE(last_position_at, started_at), id) > ($2, $3) -- со второй порции
ORDER BY COALESCE(last_position_at, started_at), id
LIMIT $4
```

```sql
CREATE INDEX CONCURRENTLY trips_active_silent_since_idx
    ON trips ((COALESCE(last_position_at, started_at)), id)
    WHERE status = 'active';
```

Индекс частичный, так как завершённых поездок со временем станет большинство, а сканер их не читает. Ключ индекса совпадает с ключом сортировки, поэтому условие по времени, продолжение порции и `ORDER BY ... LIMIT` выполняются одним index scan без сортировки. `id` в ключе нужен, чтобы поездки с одинаковым временем не терялись и не читались дважды на границе порций. `COALESCE` отсчитывает молчание от последней координаты, даже если она записана раньше начала поездки, а `started_at` берёт, только пока координат нет. `status = 'active'` записан литералом: с параметром планировщик не может доказать, что частичный индекс подходит.

### Сохранение координаты

Координата и `trips.last_position_at` пишутся в одной транзакции. Поездка берётся `FOR UPDATE`, чтобы координата не могла попасть в поездку, которую параллельно завершают. Опоздавшая координата не состаривает поездку, так как обновление делается в самом запросе: `SET last_position_at = GREATEST(last_position_at, $1)` (`GREATEST` игнорирует `NULL`).

## Задания со звёздочкой

### Выборка батчами

Сканер читает порции по `POSITION_SCAN_BATCH_SIZE` с продолжением по ключу `(COALESCE(last_position_at, started_at), id)`, без `OFFSET`. Порции читаются, пока не кончатся или пока из очереди не придётся выбросить поездку: новую или вытесненную. Сколько строк прочитано за тик, видно в `tripgo.stale_checks.rows_read`.

### Приоритетная очередь

Вместо канала используется `container/heap` по времени, с которого поездка молчит. Воркер всегда берёт поездку, которая молчит дольше всех, и ждёт задачу на `sync.Cond`. Отмена по координате удаляет задачу из кучи.

### Circuit breaker

Брейкер на вызовах Push Service, параметры `PUSH_BREAKER_*`.
