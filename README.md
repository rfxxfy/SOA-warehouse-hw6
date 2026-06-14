# Smart Warehouse — Event-Driven State Management

Система управления складом: WMS Producer публикует события в Kafka, Consumer обрабатывает их и хранит состояние в Cassandra. Архитектура соответствует схеме из задания:

```
WMS Service (Producer) → Kafka (Events) → Consumer Service
                                              ├─ DLQ Topic
                                              ├─ Cassandra (3-node)
                                              └─ Prometheus + Grafana
```

## Быстрый старт

> **Требования:** Docker Desktop с минимум 6–8 GB RAM. Перед запуском остановите другие тяжёлые compose-стеки.

```bash
docker-compose down -v
docker-compose up --build
```

После старта:

| Сервис | URL |
|--------|-----|
| Consumer health | http://localhost:18080/health |
| Consumer metrics | http://localhost:18080/metrics |
| WMS Producer API | http://localhost:18082/events |
| Grafana | http://localhost:13000 (admin/admin) |
| Prometheus | http://localhost:19090 |
| Schema Registry | http://localhost:18081 |

Автоматические E2E-тесты:

```bash
./scripts/e2e_test.sh
```

## Отправка события

```bash
curl -X POST http://localhost:18082/events \
  -H "Content-Type: application/json" \
  -d '{
    "event_type": "PRODUCT_RECEIVED",
    "event_id": "manual-001",
    "product_id": "SKU-001",
    "zone_id": "ZONE-A",
    "quantity": 100
  }'
```

Проверка в Cassandra:

```bash
docker exec cassandra-1 cqlsh -e \
  "CONSISTENCY ONE; SELECT * FROM warehouse.inventory_by_product_zone WHERE product_id = 'SKU-001' AND zone_id = 'ZONE-A';"
```

## Модель данных Cassandra

Keyspace `warehouse` с `NetworkTopologyStrategy`, `replication_factor = 3` в DC `datacenter1`.

| Таблица | Partition Key | Clustering Key | Запрос |
|---------|---------------|----------------|--------|
| `inventory_by_product_zone` | `(product_id, zone_id)` | — | остаток товара в конкретной зоне |
| `inventory_by_product` | `product_id` | `zone_id` | все зоны одного товара |
| `inventory_by_zone` | `zone_id` | `product_id` | все товары в зоне |
| `processed_events` | `event_id` | — | идемпотентность |
| `entity_versions` | `entity_key` | — | защита от out-of-order |
| `event_history` | `product_id` | `event_timestamp, event_id` | аудит |

**Обоснование ключей:** каждая таблица оптимизирована под свой паттерн чтения без JOIN. Денормализация — три projection одного состояния, обновляются атомарно через `LOGGED BATCH`.

Дополнительно: `orders`, `order_items`.

## Реализованные требования

### 1–4 балла
- Consumer group `warehouse-state-consumer`, at-least-once (commit после записи в Cassandra)
- Логирование: `event_id`, `event_type`, `partition`, `offset`
- Обработка всех типов событий
- Идемпотентность через таблицу `processed_events`

### 5–7 баллов
- `LOGGED BATCH` обновляет все три inventory-таблицы за одно событие
- Out-of-order: проверка `timestamp` через `entity_versions`
- DLQ topic `warehouse-events-dlq` с полным событием, причиной и метаданными Kafka

### 8–10 баллов
- Cassandra cluster: `cassandra-1`, `cassandra-2`, `cassandra-3`
- Write CL = `QUORUM`, Read CL = `ONE` (быстрее; eventual consistency приемлема для read-after-write проверок с `CONSISTENCY ONE`)
- Prometheus metrics + Grafana dashboard + alert на consumer lag
- Schema evolution: V2 добавляет `supplier_id` с `default: null`, совместимость `BACKWARD`

## Consistency Levels

| Операция | CL | Обоснование |
|----------|-----|-------------|
| Запись | QUORUM | данные на большинстве нод, устойчивость при падении 1 ноды |
| Чтение | ONE | минимальная latency; для UI/мониторинга достаточно |

При остановке одной ноды (`docker stop cassandra-2`) система продолжает работать с CL=QUORUM (2 из 3).

## Schema Evolution

1. V1: `schemas/warehouse_event_v1.avsc` — без `supplier_id`
2. V2: `schemas/warehouse_event_v2.avsc` — поле `supplier_id` с `"default": null`
3. В Schema Registry: `BACKWARD` compatibility
4. Consumer десериализует обе версии через Avro deserializer
5. V2 записывает `supplier_id` в `inventory_by_product_zone`; V1 получает `null`

Добавление V3:
1. Добавить optional поле с default в `.avsc`
2. `POST /subjects/warehouse-events-value/versions` в Schema Registry
3. Обновить consumer logic при необходимости
4. Добавить колонку в Cassandra migration

## E2E-сценарии для защиты

Подробные сценарии 1–8 из задания воспроизводятся через `./scripts/e2e_test.sh` и ручные команды выше.

Отказоустойчивость (сценарий 6):

```bash
docker exec cassandra-1 nodetool status
docker stop cassandra-2
curl -X POST http://localhost:8082/events -H "Content-Type: application/json" \
  -d '{"event_type":"PRODUCT_SHIPPED","event_id":"fail-1","product_id":"SKU-006","zone_id":"ZONE-A","quantity":50}'
docker start cassandra-2
```

## Структура проекта

```
├── consumer/          # Kafka consumer + Cassandra + metrics
├── wms-producer/      # HTTP API для публикации событий
├── cassandra/         # Автоматические миграции
├── schemas/           # Avro V1/V2
├── scripts/           # Kafka init + e2e tests
├── prometheus/
├── grafana/
└── docker-compose.yml
```
