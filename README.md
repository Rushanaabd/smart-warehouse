# Smart Warehouse

Event-driven сервис учёта остатков на складе: события из Kafka обрабатываются Go-консьюмером и сохраняются в Cassandra. Ошибочные события уходят в DLQ, метрики отдаются в Prometheus и отображаются в Grafana.

## Архитектура

```text
WMS / kafka-console-producer
            |
            v
Kafka: warehouse-events (3 partitions)
            |
            v
Go consumer (warehouse-state-consumer)
   |---> Cassandra 3-node (warehouse keyspace, RF=3, QUORUM)
   |---> Kafka: warehouse-events-dlq
   `---> HTTP :8080 /health, /metrics
                 |
                 v
        Prometheus :9090 ---> Grafana :3000
```

## Сервисы

| Сервис | Назначение | Порт |
|---|---|---|
| zookeeper | координация Kafka | 2181 |
| kafka | брокер | 9092 |
| kafka-init | создаёт топики `warehouse-events`, `warehouse-events-dlq` | — |
| cassandra-1/2/3 | кластер Cassandra, RF=3 | 9042 (cassandra-1) |
| consumer | Go consumer + HTTP | 8080 |
| prometheus | сбор метрик | 9090 |
| grafana | дашборд | 3000 |

Schema Registry в текущей версии не используется; сервисы `schema-registry`/`schema-init` из compose удалены.

## Запуск

```bash
docker compose up -d --build
docker compose ps -a
```

Ожидаемое состояние: `zookeeper`, `kafka`, `cassandra-1..3`, `consumer`, `prometheus`, `grafana` — `healthy`; `kafka-init` — `Exited (0)`, это одноразовый контейнер.

Проверка:

```bash
curl -s localhost:8080/health
curl -s localhost:8080/metrics | head
```

## Модель данных Cassandra

Keyspace `warehouse`, `NetworkTopologyStrategy`, `datacenter1:3`. Таблицы создаются автоматически при старте consumer (`schema()`); файлы в `migrations/` — справочные CQL.

### inventory_by_product_zone
Остаток товара в конкретной зоне.
- partition key: `product_id`
- clustering key: `zone_id`

```sql
SELECT * FROM warehouse.inventory_by_product_zone
WHERE product_id = ? AND zone_id = ?;
```

### inventory_by_product
Суммарный остаток товара по всем зонам.
- partition key: `product_id`

```sql
SELECT * FROM warehouse.inventory_by_product WHERE product_id = ?;
```

### inventory_by_zone
Все товары в зоне.
- partition key: `zone_id`
- clustering key: `product_id`

```sql
SELECT * FROM warehouse.inventory_by_zone WHERE zone_id = ?;
```

Денормализация сделана под конкретные запросы: нет JOIN, каждый запрос идёт по partition key. Одно событие обновляет все связанные таблицы одним `LOGGED BATCH`.

## События

| event_type | Изменение |
|---|---|
| PRODUCT_RECEIVED | available += quantity в зоне; supplier_id при наличии |
| PRODUCT_SHIPPED | available -= quantity |
| PRODUCT_MOVED | available -= quantity в from_zone, += в to_zone |
| PRODUCT_RESERVED | available -= quantity, reserved += quantity |
| PRODUCT_RELEASED | available += quantity, reserved -= quantity |
| INVENTORY_COUNTED | available = quantity |
| ORDER_CREATED | резерв: available -= quantity, reserved += quantity |
| ORDER_COMPLETED | reserved -= quantity |

Обязательные поля: `event_id`, `event_type`, `product_id`, `quantity`; для `PRODUCT_MOVED` — `from_zone`/`to_zone`; для остальных — `zone_id`.

## Гарантии обработки

- **At-least-once**: offset коммитится только после успешной записи в Cassandra (`CommitInterval: 0`, ручной `CommitMessages`).
- **Идемпотентность**: в памяти consumer хранится набор обработанных `event_id`; повторное событие пропускается. Ограничение: при рестарте набор пуст.
- **Out-of-order**: в памяти хранится последний `timestamp` по `product_id`; событие с меньшим timestamp игнорируется. Ограничение: при рестарте состояние сбрасывается.
- **DLQ**: невалидный JSON, ошибка валидации или ошибка записи не останавливают цикл; событие уходит в `warehouse-events-dlq`.

Пример DLQ:

```json
{
  "original_event": {
    "event_id": "bad1",
    "event_type": "PRODUCT_RECEIVED",
    "product_id": "p2",
    "quantity": -5,
    "zone_id": "z1",
    "timestamp": 1700000001
  },
  "error_reason": "quantity must be >= 0",
  "failed_at": "2026-12-05T19:19:13Z"
}
```

## Консистентность и отказоустойчивость

- RF=3, `NetworkTopologyStrategy`.
- Записи и чтения: `QUORUM` (2 из 3). Это даёт согласованное чтение и позволяет работать при одной упавшей ноде.
- При остановке одной ноды consumer продолжает обрабатывать события.

```bash
docker compose stop cassandra-2
# отправить событие и проверить, что consumer жив и данные пишутся
docker compose start cassandra-2
docker compose exec cassandra-1 nodetool status
```

## Мониторинг

- `/health` — 200, если Cassandra доступна.
- `/metrics` — Prometheus-формат:
  - `events_processed_total{event_type}` — счётчик обработанных;
  - `event_processing_duration_seconds_sum/count` — суммарное время обработки;
  - `consumer_lag` — текущий lag consumer;
  - `cassandra_write_errors_total` — ошибки записи.
- Prometheus: http://localhost:9090, target `smart-warehouse-consumer`.
- Grafana: http://localhost:3000, `admin/admin`, dashboard `Smart Warehouse` (lag, throughput, errors).

## E2E-проверка

### 1. Приёмка, резерв, перемещение, отгрузка

```bash
docker compose exec -T kafka kafka-console-producer --bootstrap-server kafka:9092 --topic warehouse-events <<'EOF'
{"event_id":"e1","event_type":"PRODUCT_RECEIVED","product_id":"SKU-001","quantity":100,"zone_id":"ZONE-A","supplier_id":"SUP-001","timestamp":1700000000}
{"event_id":"e2","event_type":"PRODUCT_RESERVED","product_id":"SKU-001","quantity":30,"zone_id":"ZONE-A","timestamp":1700000001}
{"event_id":"e3","event_type":"PRODUCT_MOVED","product_id":"SKU-001","quantity":20,"from_zone":"ZONE-A","to_zone":"ZONE-B","timestamp":1700000002}
{"event_id":"e4","event_type":"PRODUCT_SHIPPED","product_id":"SKU-001","quantity":10,"zone_id":"ZONE-A","timestamp":1700000003}
EOF
sleep 3
docker compose exec cassandra-1 cqlsh -e "SELECT * FROM warehouse.inventory_by_product_zone WHERE product_id='SKU-001';"
docker compose exec cassandra-1 cqlsh -e "SELECT * FROM warehouse.inventory_by_product WHERE product_id='SKU-001';"
docker compose exec cassandra-1 cqlsh -e "SELECT * FROM warehouse.inventory_by_zone WHERE zone_id='ZONE-A';"
```

Ожидается: ZONE-A available 40, ZONE-B available 20, reserved 30, total available 60.

### 2. Идемпотентность

Повторить событие `e1` и проверить, что остаток не изменился, а `events_processed_total` не вырос.

### 3. Out-of-order

```bash
docker compose exec -T kafka kafka-console-producer --bootstrap-server kafka:9092 --topic warehouse-events <<'EOF'
{"event_id":"o1","event_type":"PRODUCT_RECEIVED","product_id":"SKU-004","quantity":100,"zone_id":"ZONE-A","timestamp":1700000100}
{"event_id":"o2","event_type":"PRODUCT_SHIPPED","product_id":"SKU-004","quantity":20,"zone_id":"ZONE-A","timestamp":1700000200}
{"event_id":"o3","event_type":"PRODUCT_RECEIVED","product_id":"SKU-004","quantity":50,"zone_id":"ZONE-A","timestamp":1700000150}
EOF
sleep 3
docker compose exec cassandra-1 cqlsh -e "SELECT available_quantity FROM warehouse.inventory_by_product WHERE product_id='SKU-004';"
```

Ожидается 80: событие `o3` старее `o2` и игнорируется.

### 4. DLQ

```bash
docker compose exec -T kafka kafka-console-producer --bootstrap-server kafka:9092 --topic warehouse-events <<'EOF'
{"event_id":"bad1","event_type":"PRODUCT_SHIPPED","product_id":"SKU-002","quantity":-5,"zone_id":"ZONE-A","timestamp":1700000300}
EOF
sleep 3
docker compose exec -T kafka kafka-console-consumer --bootstrap-server kafka:9092 --topic warehouse-events-dlq --from-beginning --timeout-ms 5000
```

### 5. Мониторинг

```bash
curl -s localhost:8080/health
curl -s localhost:8080/metrics | grep -E 'events_processed_total|consumer_lag|cassandra_write_errors_total'
```

## Ограничения текущей версии

- Schema Registry / Avro V1→V2 не реализованы: события передаются в JSON.
- Идемпотентность и проверка out-of-order хранятся в памяти consumer и сбрасываются при рестарте.
- В DLQ нет `partition`/`offset`/`error_code`.
- `/health` проверяет только Cassandra; Kafka-проверка не реализована.
- `consumer_lag` — один gauge, не по партициям; `event_processing_duration_seconds` — summary, не histogram.
- Отдельной таблицы заказов нет; `ORDER_CREATED`/`ORDER_COMPLETED` меняют только остатки/резервы.

## Структура проекта

```text
cmd/consumer/            Go consumer
migrations/              справочные CQL
prometheus/scraper.yml   scrape config
grafana/                 provisioning + dashboard
docker-compose.yml
```

## Остановка

```bash
docker compose down
# с удалением данных Cassandra/Grafana:
docker compose down -v
```