# k-ecommerce-order-service

Sipariş mikroservisi. **.NET 8 / ASP.NET Core Web API**, **Entity Framework Core 8 + Npgsql** ve **Confluent.Kafka** ile geliştirilmiştir. Siparişleri PostgreSQL (`order_db`) üzerinde tutar; Kafka event'lerini bir `BackgroundService` ile tüketip sipariş durum makinesini yürütür.

## Sipariş durumları

`PENDING_PAYMENT`, `COMPLETED`, `PAYMENT_REJECTED`

## Event akışı ve durum makinesi

| Tüketilen topic / eventType | Koşul | Yeni durum | Yayınlanan event |
|---|---|---|---|
| `cart.checked-out` | Aynı `checkoutId` veya `eventId` ile sipariş yoksa | `PENDING_PAYMENT` | `order.created` |
| `payment.approved` | Sipariş `PENDING_PAYMENT` ise | `COMPLETED` | `order.completed` |
| `payment.rejected` | Sipariş `PENDING_PAYMENT` ise | `PAYMENT_REJECTED` (`failureReason` doldurulur) | `order.cancelled` |

Tüm event'ler ortak zarfı kullanır:

```json
{
  "eventId": "uuid",
  "eventType": "order.created",
  "correlationId": "uuid",
  "timestamp": "ISO-8601",
  "payload": {}
}
```

### Tüketilen payload'lar

- `cart.checked-out`: `checkoutId`, `userId`, `items[{productId, productName, quantity, unitPrice, lineTotal}]`, `totalAmount`
- `payment.approved`: `paymentId`, `orderId`, `checkoutId`, `userId`, `amount`, `status`
- `payment.rejected`: `paymentId`, `orderId`, `checkoutId`, `userId`, `amount`, `status`, `reason`

### Üretilen payload'lar

- `order.created` (key: `orderId`): `orderId`, `checkoutId`, `userId`, `totalAmount`
- `order.completed` (key: `orderId`): `orderId`, `checkoutId`, `userId`, `paymentId`, `totalAmount`
- `order.cancelled` (key: `orderId`): `orderId`, `checkoutId`, `userId`, `paymentId`, `reason`

`correlationId`, mümkünse tüketilen zarfın `correlationId` değerinden korunur (checkout'ta `checkoutId` ile başlar).

## Idempotency ve güvenilirlik

- `orders.checkout_id` (`ux_orders_checkout_id`) ve `orders.source_event_id` (`ux_orders_source_event_id`) üzerinde **unique index** vardır; `source_event_id` tüketilen `cart.checked-out` zarfının `eventId` değeridir.
- `cart.checked-out` işlenmeden önce `CheckoutId == payload.checkoutId || SourceEventId == eventId` kontrolü yapılır. Aynı `eventId` veya aynı `checkoutId` ile ikinci sipariş oluşmaz; mükerrer mesaj loglanır.
- `payment.approved` / `payment.rejected` için durum geçişi yalnızca `PENDING_PAYMENT` iken uygulanır. Aynı ödeme kararı tekrar gelirse sipariş ikinci kez değiştirilmez; `order.completed` / `order.cancelled` bilinçli olarak yeniden yayınlanır. Bu, özellikle `cart-service`'in sepeti temizleyen `order.completed` mesajını kaçırması durumunda idempotent silme sayesinde kurtarma sağlar.
- Mükerrer `cart.checked-out` mesajı, sipariş hâlâ `PENDING_PAYMENT` durumundaysa `order.created` event'ini yeniden yayınlar; `payment-service` `orderId` bazında idempotent olduğu için ikinci ödeme kaydı oluşmaz.
- `OrderEventConsumer` her denemede yeni bir DI scope / `DbContext` oluşturur; offset'ler yalnızca işlem başarılı olduktan sonra manuel commit edilir. Geçici hatalarda 8 denemeye kadar geri çekilme ile yeniden dener.
- Bozuk JSON, eksik alan veya bilinmeyen `eventType` içeren mesajlar çökertmeden loglanıp atlanır.

## API

Base path: `/api/orders` — varsayılan port: `8083`

| Metot | Yol | Açıklama | Başarılı yanıt |
|---|---|---|---|
| `GET` | `/api/orders` | Siparişleri yeniden eskiye listeler. Opsiyonel `?userId=` filtresi destekler. | `200 OK` — sipariş dizisi |
| `GET` | `/api/orders/{id}` | Tek sipariş detayı (`id`: GUID) | `200 OK` / `404 Not Found` |
| `GET` | `/health` | Sağlık kontrolü (DB bağlantısı dahil) | `200 OK` / `503` |

### Örnek yanıt

```json
{
  "id": "85bae1fb-f682-4761-ac32-660eeed2b656",
  "checkoutId": "2c760c62-156d-4763-8606-880cd382217d",
  "sourceEventId": "13e7a986-9cb0-44bc-b257-3fc037d95279",
  "userId": "demo-user",
  "status": "COMPLETED",
  "totalAmount": 3899.70,
  "failureReason": null,
  "paymentId": "167fcd2a-400e-4cc0-bd17-6926fbcd729d",
  "createdAt": "2026-12-28T17:39:25.123+00:00",
  "updatedAt": "2026-12-28T17:39:25.456+00:00",
  "items": [
    {
      "productId": "307af431-0432-4b95-bda8-82d78be27989",
      "productName": "Mechanical Keyboard",
      "quantity": 3,
      "unitPrice": 1299.90,
      "lineTotal": 3899.70
    }
  ]
}
```

`PAYMENT_REJECTED` durumunda `failureReason` (ödeme servisinden gelen `reason`) dolu olur. `GET /api/orders` çağrısı `status` alanını string olarak döner (`JsonStringEnumConverter`).

```bash
curl -sS 'http://localhost:8083/api/orders?userId=demo-user'
curl -sS http://localhost:8083/api/orders/<ORDER_ID>
curl -sS http://localhost:8083/health
```

## Veritabanı (`order_db`)

EF Core migration: `src/OrderService/Data/Migrations/*_InitialCreate.cs` (tablolar: `orders`, `order_items`; unique index'ler yukarıda).

- Uygulama açılışta `Database.MigrateAsync()` çalıştırır (10 denemeye kadar 2 sn arayla tekrar dener).
- Yeni migration üretmek için:

```bash
dotnet tool restore
dotnet tool run dotnet-ef migrations add <MigrationName> \
  --project src/OrderService --startup-project src/OrderService --output-dir Data/Migrations
```

- `OrderDbContextFactory` tasarım zamanında (`dotnet ef`) kullanılır; web host'u başlatmaz.

## Ortam değişkenleri

| Değişken | appsettings varsayılanı | Açıklama |
|---|---|---|
| `ConnectionStrings__DefaultConnection` | `Host=localhost;Port=5432;Database=order_db;Username=postgres;Password=postgres` | Npgsql connection string |
| `KAFKA_BOOTSTRAP_SERVERS` | `Kafka:BootstrapServers` = `localhost:9092` | Kafka bootstrap adresi |
| `KAFKA_GROUP_ID` | `Kafka:GroupId` = `order-service` | Consumer group |
| `ASPNETCORE_URLS` | `http://0.0.0.0:8083` (`Urls`) | Dinlenen HTTP adresi |

`KAFKA_BOOTSTRAP_SERVERS` / `KAFKA_GROUP_ID` doğrudan ortam değişkeni olarak veya `Kafka__BootstrapServers` / `Kafka__GroupId` standart .NET konfigürasyon anahtarlarıyla verilebilir.

## Derleme ve test

Gereksinimler: .NET 8 SDK (veya Docker).

```bash
# 7 birim testi (OrderProcessorTests: durum geçişleri, checkout/sourceEvent idempotency, mükerrer ödeme event'i, bilinmeyen/bozuk mesaj)
dotnet test OrderService.sln

# Lokal çalıştırma (PostgreSQL ve Kafka ayakta olmalı)
dotnet run --project src/OrderService

# Docker imajı
docker build -t k-ecommerce-order-service .
```

## Yapı

```
src/OrderService
├── Contracts     EventEnvelope, EventTypes, event payload'ları, API DTO'ları
├── Controllers   OrdersController
├── Data          OrderDbContext, OrderDbContextFactory, Migrations/
├── Messaging     KafkaOptions, EventJson, IOrderEventPublisher, KafkaOrderEventPublisher, OrderEventConsumer
├── Models        Order, OrderItem, OrderStatus
├── Services      OrderProcessor (idempotent durum makinesi)
├── Program.cs
└── appsettings.json
tests/OrderService.Tests/OrderProcessorTests.cs
```

## Notlar

- Garantili exactly-once dağıtık transaction (outbox) bu demoda kapsam dışıdır; bunun yerine idempotent tüketici + yeniden yayınlama ile pratik eventual consistency sağlanır.
- Tüketici, `payment.approved`/`payment.rejected` geldiğinde siparişi bulamazsa (beklenmeyen veri kaybı) loglayıp atlar; normal akışta sipariş `order.created` yayınlanmadan önce commit edilmiş olur.
- Bu servis dış dünyaya açık yazma endpoint'i sunmaz; siparişler yalnızca Kafka event'leriyle oluşur.
