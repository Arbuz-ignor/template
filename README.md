# Trip Service

HTTP- и gRPC-сервис поездок и маршрутов. Принимает координаты и запрашивает их через Push Service, когда поездка долго не обновлялась.

## Запуск

Требуются Go 1.26+, GNU Make, компилятор C для тестов с `-race`, Docker, `tripgoctl` и `rpk`. Для воспроизводимой генерации нужен `protoc` 31.1 с файлами стандартных типов Protobuf. Если они лежат вне `/usr/include`, передайте путь через `make generate PROTOC_INCLUDE=/path/to/include`. Для ручной проверки gRPC нужен `grpcurl`. Команды выполняются в Linux или Ubuntu WSL2.

Из корня проекта:

```bash
tripgoctl cluster start
tripgoctl environment start
tripgoctl connect
```

После подключения, из корня проекта:

```bash
make migrate
make configure-dlq
make run
```

`make configure-dlq` нужен после создания окружения. Он увеличивает лимит существующего DLQ-топика, чтобы больше записей помещалось целиком вместе со служебными заголовками. Если `rpk` лежит вне `PATH`, передайте путь через `make configure-dlq RPK=/path/to/rpk`.

`environment.toml` включает PostgreSQL, observability, заглушку Push Service и Redpanda. `make run` загружает настройки из `.env.example`, затем из `.env`. Адреса БД, коллектора, Push Service и брокера поступают из окружения. `.env` и `.tripgo/` не коммитятся.

## API

В отдельном терминале, из корня проекта:

```bash
curl -i http://localhost:8080/health
curl -i http://localhost:8080/ready
curl -i -X POST http://localhost:8080/api/v1/trips \
  -H 'Content-Type: application/json' -d @examples/trip.json
```

Подставить полученный UUID вместо `ID`:

```bash
curl -i http://localhost:8080/api/v1/trips/ID
curl -i -X POST http://localhost:8080/api/v1/trips/ID/finish
```

`/health` проверяет работу сервера, `/ready` - подключение к БД. Занятый водитель и повторное завершение возвращают `409`, отсутствующая поездка - `404`, неверные данные - `400`.

Чтобы записать координату и прочитать маршрут активной поездки:

```bash
curl -i -X POST http://localhost:8080/api/v1/trips/ID/positions \
  -H 'Content-Type: application/json' \
  -d "{\"coordinates\":{\"latitude\":59.93,\"longitude\":30.33},\"recorded_at\":\"$(date -u +%FT%TZ)\"}"
curl -i http://localhost:8080/api/v1/trips/ID/positions
```

Маршрут возвращается в порядке `recorded_at`, затем `id`. Опоздавшая точка сохраняется в маршруте, а `last_position_at` остаётся временем самой свежей координаты.

## Проверки

```bash
make test
make test-integration
make lint
```

`make test` запускает unit-тесты с `-race -count=2` и печатает покрытие домена и usecase. `make test-integration` проверяет PostgreSQL и реальный брокер из `.env`. Нужны поднятое окружение и `make migrate`. По отдельности можно запустить `make test-db` или `make test-broker`.

`make lint` при первом запуске устанавливает golangci-lint в `.tools/bin`. `make format` исправляет форматирование. `make generate` обновляет OpenAPI-код, protobuf и gomock; сгенерированные файлы коммитятся.

## Архитектура

| Пакет | Назначение |
|---|---|
| `internal/domain/trip` | Модель, валидация, переходы статусов и доменные ошибки |
| `internal/usecase/trip/{create,get,finish,positions}` | Бизнес-сценарии |
| `internal/http` | Обработчики, middleware и единый маппинг ошибок в `Problem` |
| `internal/grpc/trip/<метод>` | Обработчики gRPC по методам. Конвертация protobuf и маппинг ошибок в `codec` |
| `internal/consumer/tripcommands` | Разбор команд и отправка в DLQ |
| `internal/infra/kafka` | Публикация, чтение, ручной коммит и лаг группы |
| `internal/repository/trip` | SQL-запросы через squirrel и pgx |
| `internal/infra` | Пул PostgreSQL, менеджер транзакций, телеметрия и логгер |
| `internal/worker/positions` | Сканер, очередь и пул воркеров |
| `internal/gateway/push` | gRPC-клиент для Push Service |
| `internal/container` | Создание и связывание зависимостей |

HTTP-обработчики вызывают usecase. Usecase используют домен и интерфейсы зависимостей, не импортируя HTTP или драйвер БД. Репозиторий реализует эти интерфейсы. Домен не зависит от транспорта и инфраструктуры.

Узкие неэкспортируемые интерфейсы объявлены на стороне потребителя. Например, сценарий определяет нужные методы репозитория, обработчик определяет методы usecase. Зависимости передаются через конструкторы. `main` читает конфигурацию, вызывает контейнер и управляет запуском и завершением сервера.

Между слоями передаются типы из `internal/domain/trip`. Сгенерированные API-типы используются на границах HTTP и gRPC. Создание и завершение выполняются в транзакции вместе с записью истории; завершение блокирует поездку через `SELECT FOR UPDATE`.

## Телеметрия

Настройки перечислены в `.env.example`: уровень логов задаёт `LOG_LEVEL`, адрес коллектора - `OTEL_EXPORTER_OTLP_ENDPOINT`, протокол - `OTEL_EXPORTER_OTLP_PROTOCOL`, сэмплирование - `OTEL_TRACES_SAMPLER`.

Middleware выполняются в порядке `Recover → Tracing → Logging → Metrics → router`. Логи пишутся в JSON и содержат `trace_id` и `span_id` внутри спана. HTTP- и SQL-спаны, метрики запросов и поездок экспортируются по OTLP. Недоступность коллектора не мешает обслуживать запросы.

Адреса Jaeger и Grafana печатает `tripgoctl connect`. После создания поездки трейс можно найти в Jaeger по `trace_id` из лога. В Grafana через Prometheus доступны `http_server_request_duration_seconds_count`, `tripgo_trips_created_total` и `tripgo_trips_completed_total`.

## Опрос устаревших поездок

Сканер раз в 30 секунд выбирает активные поездки из PostgreSQL. Если координат ещё не было, он считает время от начала поездки. Если точка уже есть, берёт время последней записи. Поездки, по которым дольше всего не было обновлений, идут первыми.

Сканер → буферизованный канал → воркеры → Push Service

В очереди и в обработке держится не больше одной задачи на поездку. Если очередь забита, сканер пропускает новую задачу и увеличивает счётчик с результатом `dropped`. Если поездка всё ещё без свежих координат, она снова попадёт в выборку на следующем тике. При сохранении координаты ожидающая задача помечается отменённой, и воркер пропускает её. Задачи, которые уже начали отправку, завершаются с обычным таймаутом.

| Переменная | По умолчанию | За что отвечает |
|---|---|---|
| `POSITION_CHECK_INTERVAL` | `30s` | Период выборки поездок |
| `POSITION_STALE_AFTER` | `60s` | Сколько ждать координату перед опросом |
| `POSITION_WORKERS` | `4` | Число воркеров |
| `POSITION_QUEUE_SIZE` | `100` | Ёмкость очереди |
| `PUSH_GRPC_ADDR` | Из `.env` | Адрес gRPC-сервера Push Service |
| `PUSH_REQUEST_TIMEOUT` | `1s` | Таймаут отправки команды |

При `SIGTERM` HTTP и gRPC завершают текущие запросы, сканер перестаёт добавлять задачи, а воркеры дорабатывают очередь. После этого закрываются клиенты, телеметрия и пул БД. На все этапы действует один `SHUTDOWN_TIMEOUT`.

Для ручной проверки можно временно снизить `POSITION_STALE_AFTER` и `POSITION_CHECK_INTERVAL` в локальном `.env`. Создайте поездку и посмотрите `tripgoctl environment logs push-service`. Для поездки без свежих координат появится команда `REQUEST_POSITION`. Пока координаты приходят регулярно, поездка не попадает в выборку.

Под нагрузкой смотрите `tripgo.position_requests.queue.size`, `tripgo.position_requests.workers.active` и `tripgo.stale_checks` с `result=dropped`. При маленькой очереди размер упирается в лимит, а `dropped` растёт. В трейсе работа воркера связана со сканированием через span link. Вызов Push Service записывается отдельным спаном внутри работы воркера.

## gRPC и Kafka

HTTP и gRPC вызывают одни usecase. gRPC слушает `GRPC_ADDR` (по умолчанию `:9091`). Включены health check и reflection.

| Метод | Действие |
|---|---|
| `CreateTrip` | Создать поездку |
| `GetTrip` | Получить поездку |
| `FinishTrip` | Завершить поездку |
| `AddPosition` | Сохранить точку маршрута |
| `ListPositions` | Получить маршрут. `from` и `to` включительно, `limit=0` возвращает все точки |
| `WatchTripPositions` | Получать новые точки до завершения поездки или закрытия соединения |

| Ошибка | HTTP | gRPC |
|---|---|---|
| Валидация | 400 | `INVALID_ARGUMENT` |
| Поездка не найдена | 404 | `NOT_FOUND` |
| Поездка завершена | 409 | `FAILED_PRECONDITION` |
| Водитель занят | 409 | `ALREADY_EXISTS` |
| Внутренняя ошибка | 500 | `INTERNAL` |

```bash
grpcurl -plaintext localhost:9091 list
grpcurl -plaintext -d "{\"trip_id\":\"$TRIP_ID\"}" localhost:9091 tripgo.trip.v1.TripService/GetTrip
grpcurl -plaintext -d "{\"trip_id\":\"$TRIP_ID\"}" localhost:9091 tripgo.trip.v1.TripService/WatchTripPositions
```

В запросах на создание поездки и добавление точки передавайте обе координаты явно. При создании обязательно указывайте и цену. Явный ноль принимается, пропущенное поле даёт `INVALID_ARGUMENT`.

Сохрани точку из второго терминала через HTTP или gRPC, чтобы увидеть её в потоке. У каждого подписчика буфер на 16 точек. При переполнении поток завершается с `RESOURCE_EXHAUSTED`. При завершении поездки подписка отправляет уже накопленные точки и закрывается. При остановке сервиса или переполнении буфера ожидание медленного клиента прерывается.

| Топик | Ключ | Содержимое и заголовки |
|---|---|---|
| `trip.events.v1` | `trip_id` | JSON-событие о завершении. Заголовки `event_type=trip.completed`, `event_id`, `content-type=application/json` |
| `trip.commands.v1` | `driver_id` в обычной записи UUID с дефисами и строчными буквами | JSON-команда создания из [контракта](contracts/events/README.md), `content-type=application/json` |
| `trip.commands.v1.dlq` | Исходный ключ | Исходное сообщение и заголовки `dlq.reason`, `dlq.error`, `dlq.original_topic`, `dlq.original_partition`, `dlq.original_offset`, `dlq.occurred_at` |

В Console отправь валидную команду и повтори её с тем же `command_id`. В БД должна остаться одна поездка. Затем отправь битый JSON и после него валидную команду с новым ID. Первая запись появится в DLQ, следующая обработается. Адрес Console и команды `rpk` печатает `tripgoctl connect`.

- Команда и поездка записываются в одной транзакции. Повторный `command_id` считается `duplicate`.
- Партиции читаются и подтверждаются независимо. Одновременно обрабатывается до восьми партиций, внутри каждой сохраняется порядок. Оффсет коммитится после записи в БД, распознавания дубля или подтверждения DLQ. При ошибке бизнес-сценарий отклоняет команду один раз. Если DLQ временно недоступен, consumer повторяет только публикацию уже отклонённой команды и сохраняет оффсет неподтверждённым до подтверждения Kafka. После перезапуска или передачи партиции другому consumer неподтверждённая запись может быть доставлена заново.
- Для одного водителя ключ всегда используется в канонической записи UUID. Брокер выбирает партицию по байтам ключа, поэтому consumer отклоняет другую запись того же UUID.
- DLQ получает исходное сообщение с теми же телом, ключом и заголовками и с добавленными полями `dlq.*`. Поле `dlq.error` ограничено 512 байтами. Для учебного окружения `make configure-dlq` задаёт лимит DLQ 8 МиБ. Сильно сжатая запись на входе может распаковаться до размера, который исходящая публикация уже не принимает.
- Если публикация отклонена из-за размера, DLQ получает исходную запись частями. Их объединяют по исходному топику, партиции и оффсету, сортируют по `dlq.chunk_start` и склеивают значения до `dlq.chunk_total_bytes`. Метка `dlq.format=fragmented-json-v2` означает JSON с исходными `key`, `value` и упорядоченным массивом `headers`. Байтовые поля в этом JSON записаны в Base64. Оффсет подтверждается после подтверждения всех частей. При повторной доставке дубли частей определяются по исходному оффсету и `dlq.chunk_start`.
- Событие завершения передаётся продюсеру после коммита БД. HTTP и gRPC возвращают результат поездки, пока Kafka подтверждает событие. При недоступности брокера, переполнении буфера или падении процесса до подтверждения событие может потеряться. Ошибка публикации, которую успел получить сервис, видна в логе и `tripgo.events.published{result="error"}`.
- gRPC переносит W3C TraceContext через метаданные, Kafka через заголовки. Интеграционный тест проверяет цепочку `publish → consume → INSERT` в одном трейсе.
- В начале остановки consumer прекращает брать команды. Уже начатая обработка, HTTP-запросы, gRPC и воркеры завершаются в рамках `SHUTDOWN_TIMEOUT`. По истечении бюджета процесс выходит с ошибкой таймаута.

`BROKER_BROKERS` и `PUSH_GRPC_ADDR` приходят из окружения. Имена топиков и группы `CONSUMER_GROUP` задаются в `.env.example`. `BROKER_TIMEOUT` ограничивает операции с брокером, `PUSH_REQUEST_TIMEOUT` ограничивает вызов заглушки Push Service. Метрики ЛР4: `rpc.server.duration`, `rpc.client.duration`, `messaging.publish.duration`, `tripgo.events.published`, `tripgo.commands.consumed`, `tripgo.consumer.lag`.
