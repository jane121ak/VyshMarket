# ВышМаркет — КПО, домашнее задание № 4

Учебный маркетплейс с асинхронной оплатой заказов. Реализация на ASP.NET Core 8, PostgreSQL 16, RabbitMQ 3.13 и Docker Compose. В наличии **Orders Service**, **Payments Service**, API Gateway (только маршрутизация), независимые БД сервисов и очереди. Складские остатки не моделируются, реального платёжного провайдера нет.

## Быстрый запуск

Нужен запущенный Docker Desktop (режим Linux containers). В PowerShell из папки проекта:

```powershell
docker compose up --build -d
docker compose ps
curl.exe http://localhost:8080/health
```

При первом запуске дождитесь готовности сервисов (обычно десятки секунд). Gateway: `http://localhost:8080`. RabbitMQ UI: `http://localhost:15672` (логин и пароль `market` / `market_local`). **Учётные данные учебные, не использовать в продакшене.**

## Проверка вручную (PowerShell)

```powershell
curl.exe -i -X POST http://localhost:8080/api/accounts -H "Content-Type: application/json" -d '{"userId":"egor"}'
curl.exe -i -X POST http://localhost:8080/api/accounts/egor/topups -H "Content-Type: application/json" -d '{"amount":10000}'
curl.exe http://localhost:8080/api/accounts/egor
curl.exe -i -X POST http://localhost:8080/api/orders -H "Content-Type: application/json" -d '{"userId":"egor","amount":2500}'
curl.exe "http://localhost:8080/api/orders?userId=egor"
```

**Примечание для Windows PowerShell:** если экранирование JSON в `curl.exe -d` вызывает проблемы, используйте `Invoke-RestMethod`:

```powershell
Invoke-RestMethod -Method Post -Uri http://localhost:8080/api/accounts -ContentType 'application/json' -Body '{"userId":"student1"}'
Invoke-RestMethod -Method Post -Uri http://localhost:8080/api/accounts/student1/topups -ContentType 'application/json' -Body '{"amount":10000}'
$order = Invoke-RestMethod -Method Post -Uri http://localhost:8080/api/orders -ContentType 'application/json' -Body '{"userId":"student1","amount":2500}'
Start-Sleep -Seconds 3
Invoke-RestMethod "http://localhost:8080/api/orders/$($order.id)?userId=student1"
Invoke-RestMethod http://localhost:8080/api/accounts/student1
```

Ожидается: заказ сначала `PENDING`, затем `PAID`; баланс `7500` (в минимальных денежных единицах). Повторное создание счёта возвращает `409`; заказ дороже баланса получает `FAILED` с `INSUFFICIENT_FUNDS`.

## API

| Метод | Путь | Тело / параметры | Результат |
|---|---|---|---|
| GET | `/health` | — | 200 |
| POST | `/api/accounts` | `{"userId":"egor"}` | 201 / 409 |
| POST | `/api/accounts/{userId}/topups` | `{"amount":10000}` | 200 / 404 / 400 |
| GET | `/api/accounts/{userId}` | — | 200 / 404 |
| POST | `/api/orders` | `{"userId":"egor","amount":2500}` | 202, статус PENDING |
| GET | `/api/orders?userId=egor` | query `userId` | 200 |
| GET | `/api/orders/{id}?userId=egor` | query `userId` | 200 / 404 |

`amount` и `balance` — целые числа в минимальных единицах (например, копейки), чтобы избежать ошибок `float`. `userId` передаётся явно, как разрешено ТЗ. Аутентификация не реализована: в учебном окружении запросы доверенные, **для публичного API потребовалась бы проверка личности пользователя**.

## Схема взаимодействия

```mermaid
sequenceDiagram
    participant U as Пользователь
    participant G as Gateway
    participant O as Orders
    participant R as RabbitMQ
    participant P as Payments
    U->>G: POST /api/orders
    G->>O: POST /api/orders
    O->>O: TX: заказ PENDING + outbox
    O-->>U: 202 Accepted
    O->>R: payment.requested (publisher confirms)
    R->>P: payment.requested (at least once)
    P->>P: TX: inbox + баланс + ledger + outbox
    P-->>R: ACK после COMMIT
    P->>R: payment.completed
    R->>O: payment.completed
    O->>O: TX: inbox + статус заказа
    O-->>R: ACK после COMMIT
    U->>G: GET /api/orders/{id}
    G->>O: GET /api/orders/{id}
    O-->>U: PAID / FAILED
```

### Надёжность и идемпотентность

1. **Transactional Outbox (Orders)**: запись заказа `PENDING` и события `payment.requested` выполняется в одной транзакции PostgreSQL. Отдельный воркер выбирает неотправленные записи с `FOR UPDATE SKIP LOCKED`, публикует persistent-сообщения с подтверждением брокера (`publisher confirms`) и отмечает доставку. Если процесс падает после публикации, но до отметки, сообщение может уйти повторно — это ожидаемое at-least-once поведение.
2. **Transactional Inbox + Outbox (Payments)**: ключ дедупликации — `order_id` (первичный ключ таблицы `payment_inbox`), **а не ID сообщения RabbitMQ**. В одной транзакции фиксируются результат, списание, запись журнала и исходящее событие `payment.completed`. Повторное событие с тем же заказом не приводит к новому списанию, даже если его `message_id` другой. Подтверждение входного сообщения (`ACK`) отправляется **только после commit**.
3. **Конкурентные операции**: пополнение использует атомарный SQL `UPDATE balance = balance + amount` с проверкой переполнения; оплата берёт `SELECT ... FOR UPDATE` для строки счёта. Это исключает потерянные обновления и отрицательный баланс. `ledger.order_id UNIQUE` — дополнительная защита от двойной проводки.
4. **Возврат результата**: Payments Outbox публикует `payment.completed`, Orders Inbox сохраняет ID сообщения и обновляет статус заказа атомарно. Повторный результат не меняет уже завершённый заказ. Каждый сервис владеет собственной базой; общей бизнес-таблицы нет.
5. **Недостаточно денег**: заказ получает `FAILED` и причину `INSUFFICIENT_FUNDS`; отсутствие счёта — `ACCOUNT_NOT_FOUND`. Неуспешная попытка **не переоценивается** при повторной доставке: новый платёж требует нового заказа. Это важно для детерминированной идемпотентности.

**Граница гарантий:** это effectively exactly once для списания в БД, а не физически exactly-once доставка брокера. При длительном отказе брокера события остаются в outbox. В учебной реализации есть DLQ для некорректных сообщений, но нет метрик, аутентификации, ротации секретов, миграционного инструмента и production-ready мониторинга.

## Автоматические проверки

С установленным Python 3 (вторые зависимости не нужны):

```powershell
python tests/integration.py
python tests/replay.py
```

`integration.py` проверяет создание и пополнение счёта, успешный и неуспешный платёж, права на просмотр заказа по `userId`, неверные входные данные, а также 12 конкурентных заказов по 1000 при балансе 7500: ровно 7 оплат успешны, 5 отклонены, итоговый баланс 500. `replay.py` повторно публикует событие **того же заказа** с новым `message_id` через RabbitMQ Management API и проверяет, что повторного списания нет. Для этого открыт management-порт только на localhost.

В Postman импортируйте `postman/VyshMarket.postman_collection.json`. После создания заказа переменная `orderId` обновляется автоматически. Просмотр статуса повторяйте до `PAID` или `FAILED`.

## Проверка устойчивости

```powershell
docker compose stop rabbitmq
# Создайте новый заказ: HTTP 202 и PENDING, запись остаётся в outbox.
docker compose start rabbitmq
# Через несколько секунд проверьте статус: PAID или FAILED.
docker compose logs --tail=80 orders payments
```

Для теста восстановления БД: `docker compose restart postgres` (возможны кратковременные ошибки HTTP, после восстановления сохранённые данные остаются). Сервисы могут перезапускаться, но очередь и базы используют постоянное хранение. **Не используйте `docker compose down -v`, если хотите сохранить данные.**

## Остановка

```powershell
docker compose down
```

Удалить **все** учебные данные (необратимо): `docker compose down -v`.

## Структура

- `src/Gateway` — HTTP-маршрутизация, без бизнес-логики.
- `src/Orders` — API заказов, outbox, обработчик результатов.
- `src/Payments` — API счетов, inbox, журнал проводок, outbox.
- `shared/Infrastructure.cs` — общий транспорт и outbox-публикатор (компилируется в оба сервиса).
- `shared/init.sql` — создание двух независимых БД при первом запуске.
- `postman` — коллекция API.
- `tests` — сквозные сценарии и тест дублирования сообщения.

## Соответствие критериям

Реализованы все пользовательские сценарии из ТЗ; три отдельные роли (Gateway, Orders, Payments); RabbitMQ с durable-очередями, persistent-сообщениями, ACK после коммита и publisher confirms; Transactional Outbox у Orders; Transactional Inbox и Outbox у Payments; идемпотентность по `order_id`; защита конкурентных операций с балансом; Docker Compose, Postman и описание отказоустойчивости.

## Примечания

В проекте используются dead-letter очереди для обработки некорректных сообщений и транзакционная блокировка по идентификатору заказа для предотвращения повторных списаний.

**Особенности работы с RabbitMQ:** аргументы существующих очередей нельзя изменить повторным вызовом `QueueDeclare`. Если очереди `payments.requests` и `orders.results` уже существуют с другой конфигурацией, их необходимо удалить через RabbitMQ Management UI (`http://localhost:15672`), предварительно убедившись в отсутствии важных необработанных сообщений. После этого сервисы можно пересобрать командой:

```bash
docker compose up -d --build
```

Том PostgreSQL удалять не требуется, поскольку в нём хранятся данные счетов и заказов. При первом запуске проекта дополнительные действия не нужны.

Некорректные JSON-сообщения и противоречивые повторные запросы направляются в соответствующие `.dead`-очереди. Временные ошибки базы данных обрабатываются повторными попытками. Для использования в production рекомендуется дополнительно предусмотреть ограничение числа попыток и задержку между ними.
