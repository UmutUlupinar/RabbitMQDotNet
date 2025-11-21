# RabbitMQDotNet

.NET 10 tabanlı bu örnek proje, RabbitMQ ile mesaj üretme ve tüketme süreçlerini göstermeyi amaçlar. Minimal API yaklaşımıyla bir HTTP endpoint üzerinden mesaj üretip, arka planda çalışan hosted service ile gelen mesajları tüketir.

## Önkoşullar
- .NET SDK 10 (veya en az 8, ancak proje `net10.0` hedefli)
- RabbitMQ sunucusu (lokalde Docker ile kurulum)

## Projeyi Çalıştırma
```bash
cd RabbitMQDotNet/RabbitMQDotNet
dotnet run
```

Uygulama ayağa kalktığında Swagger UI çıktısı terminalde belirtilen HTTPS adresinden erişilebilir.

## Konfigürasyon
`appsettings.json` içindeki `RabbitMq` bölümü ile bağlantı bilgilerini güncelleyebilirsin:

```
```json
"RabbitMq": {
  "HostName": "localhost", 
  "Port": 5672,  //Docker ile kurulduğunda RabbitMq container'ının portu default 5672'dir.
  "UserName": "guest",
  "Password": "guest",
  "VirtualHost": "/",
  "ExchangeName": "",
  "QueueName": "RabbitMQDotNet.queue",
  "RoutingKey": "RabbitMQDotNet.queue",
  "DeclareQueue": true,
  "Consumer": {
    "Enabled": true,
    "PrefetchCount": 1
  },
  "Fanout": {
    "Enabled": true,
    "ExchangeName": "RabbitMQDotNet.fanout.exchange",
    "QueueNames": [
      "RabbitMQDotNet.queue.fanout.A",
      "RabbitMQDotNet.queue.fanout.B"
    ]
  }
}
```

> **Not:** Aynı kuyruğu producer ve consumer paylaştığı için `QueueName` ve `RoutingKey` değerleri senkronize olmalı. Varsayılan isim `RabbitMQDotNet.queue` şeklinde güncellenmiştir.

## Mesaj Üretimi
`POST /messages/publish` endpoint’i ile JSON payload göndererek mesaj kuyruklara iletiyorsun.

Örnek istek:
```http
POST https://localhost:7163/messages/publish
Content-Type: application/json

{
  "message": "Merhaba RabbitMQ!",
  "headers": {
    "correlationId": "123"
  }
}
```

## Mesaj Tüketimi
`RabbitMqConsumerHostedService` bir hosted service olarak çalışır ve kuyruğa düşen her mesajı log’a yazar. Kendi iş kurallarını eklemek için `consumer.Received` içinde gerekli kodu güncelleyebilirsin.

## Fanout Yayını
- `POST /messages/publish/fanout` endpoint’i, fanout exchange’e broadcast yapar ve tüm bağlı kuyruklara kopya gönderir.
- `FanoutMessagePublisher` publish eder, `FanoutQueueConsumerHostedService` ise `QueueNames` listesindeki tüm kuyrukları dinler.
- Varsayılan olarak `RabbitMQDotNet.queue.fanout.A` ve `RabbitMQDotNet.queue.fanout.B` oluşturulur; listeye yeni kuyruk ekleyerek scale edebilirsin.

## Geliştirme Notları
- Bağımlılıklar `RabbitMQ.Client` paketini kullanacak şekilde `Program.cs` içinde `AddRabbitMqMessaging` genişletme metodu ile enjekte edilir.
- RabbitMQ Management Plugin açık ise `http://localhost:15672` üzerinden kuyruğu izleyebilirsin.
- Testler için `dotnet test` kullanabilir, ek olarak Docker Compose ile RabbitMQ ayağa kaldırmayı düşünebilirsin.

## Gelecek Adımlar
- Message DTO’larını genişletme, hata yakalama/Retry mekanizmaları ekleme
- RabbitMQ Exchange/Binding stratejilerini çoğaltma (fanout, topic vb.)
- Health check, metrics ve observability entegrasyonları

## Kullanılan Yapay Zekâ Modelleri
- Cursor IDE içinde **GPT-5.1 Codex** desteğinden yararlanılarak proje adımları planlandı ve kod üretildi.

