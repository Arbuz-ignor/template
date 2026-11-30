# Trip Service

HTTP-сервис поездок и маршрутов. Принимает координаты и запрашивает их через Push Service, когда поездка долго не обновлялась.

## Запуск

Требуются Go 1.26+, GNU Make, компилятор C для тестов с `-race`, Docker и `tripgoctl`. Команды выполняются в Linux или Ubuntu WSL2.

Из корня проекта:

```bash
tripgoctl cluster start
tripgoctl environment start
tripgoctl connect
```

Оставить `connect` работающим. В другом терминале, из корня проекта:

```bash
make migrate
make run
```

`environment.toml` включает PostgreSQL, observability и заглушку Push Service. `make run` загружает настройки из `.env.example`, затем из `.env`. Адреса БД, коллектора и Push Service поступают из окружения. `.env` и `.tripgo/` не коммитятся.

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

`make test` запускает unit-тесты с `-race -count=2` и печатает покрытие домена и usecase. `make test-integration` проверяет репозиторий и транзакции на PostgreSQL из `.env`; нужны работающий `connect` и применённые миграции.

`make lint` при первом запуске устанавливает golangci-lint в `.tools/bin`. `make format` исправляет форматирование. `make generate` обновляет OpenAPI-код и gomock; сгенерированные файлы коммитятся.

## Архитектура

| Пакет | Назначение |
|---|---|
| `internal/domain/trip` | Модель, валидация, переходы статусов и доменные ошибки |
| `internal/usecase/trip/{create,get,finish,positions}` | Бизнес-сценарии |
| `internal/http` | Обработчики, middleware и единый маппинг ошибок в `Problem` |
| `internal/repository/trip` | SQL-запросы через squirrel и pgx |
| `internal/infra` | Пул PostgreSQL, менеджер транзакций, телеметрия и логгер |
| `internal/worker/positions` | Сканер, очередь и пул воркеров |
| `internal/gateway/push` | HTTP-клиент для Push Service |
| `internal/container` | Создание и связывание зависимостей |

HTTP-обработчики вызывают usecase. Usecase используют домен и интерфейсы зависимостей, не импортируя HTTP или драйвер БД. Репозиторий реализует эти интерфейсы. Домен не зависит от транспорта и инфраструктуры.

Узкие неэкспортируемые интерфейсы объявлены на стороне потребителя. Например, сценарий определяет нужные методы репозитория, обработчик определяет методы usecase. Зависимости передаются через конструкторы. `main` читает конфигурацию, вызывает контейнер и управляет запуском и завершением сервера.

Между слоями передаются типы из `internal/domain/trip`. Сгенерированные API-типы используются на границе HTTP. Создание и завершение выполняются в транзакции вместе с записью истории; завершение блокирует поездку через `SELECT FOR UPDATE`.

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
| `PUSH_HTTP_URL` | Из `.env` | Базовый URL Push Service |
| `PUSH_REQUEST_TIMEOUT` | `1s` | Таймаут отправки команды |

При `SIGTERM` HTTP-сервер перестаёт принимать новые запросы и ждёт текущие. Потом останавливается сканер, воркеры дорабатывают очередь, закрываются HTTP-клиент, телеметрия и пул БД. На все этапы действует один `SHUTDOWN_TIMEOUT`.

Для ручной проверки можно временно снизить `POSITION_STALE_AFTER` и `POSITION_CHECK_INTERVAL` в локальном `.env`. Создайте поездку и посмотрите `tripgoctl environment logs push-service`. Для поездки без свежих координат появится команда `REQUEST_POSITION`. Пока координаты приходят регулярно, поездка не попадает в выборку.

Под нагрузкой смотрите `tripgo.position_requests.queue.size`, `tripgo.position_requests.workers.active` и `tripgo.stale_checks` с `result=dropped`. При маленькой очереди размер упирается в лимит, а `dropped` растёт. В трейсе работа воркера связана со сканированием через span link. Вызов Push Service записывается отдельным спаном внутри работы воркера.
