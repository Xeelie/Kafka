# Kafka Streams: алерты по выручке продукта

Приложение читает два Avro-топика:

- `products` из `product.avsc`
- `purchases` из `purchase.avsc`

Для каждой покупки считается сумма `purchase.quantity * product.price`. Затем Kafka Streams агрегирует выручку по каждому продукту в минутном окне. Если сумма за окно больше `3000`, приложение отправляет JSON-alert в топик `product-alerts`.

## Запуск стенда

Требования для локального запуска приложения:

- Docker и Docker Compose
- JDK 17
- Gradle 8.x

```bash
cd kafka
docker compose up -d
```

Подождите, пока Kafka Connect станет доступен:

```bash
curl http://localhost:8083/connectors
```

Создайте datagen-коннекторы:

```bash
curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  --data @connectors/product-source.json

curl -X POST http://localhost:8083/connectors \
  -H "Content-Type: application/json" \
  --data @connectors/purchase-source.json
```

## Запуск приложения

Если Gradle установлен локально:

```bash
gradle run
```

Если Gradle не установлен, запустите приложение через Docker:

```bash
docker compose --profile app up streams
```

## Проверка alert-топика

В отдельном терминале:

```bash
docker compose exec broker kafka-console-consumer \
  --bootstrap-server broker:29092 \
  --topic product-alerts \
  --from-beginning \
  --property print.key=true
```

Пример сообщения:

```json
{"productId":12,"productName":"name42","totalRevenue":3175.0,"threshold":3000.0,"windowStart":"2026-06-05T12:00:00Z","windowEnd":"2026-06-05T12:01:00Z"}
```

## Остановка

```bash
docker compose down -v
```
