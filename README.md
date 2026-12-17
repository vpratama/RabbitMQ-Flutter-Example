# rmq_chat

Aplikasi chat Flutter sederhana yang terhubung ke RabbitMQ untuk mengirim dan menerima pesan secara pub/sub.

## Fitur

- Koneksi ke RabbitMQ dengan dua mode transport:
  - **AMQP 0-9-1** (native, default port `5672`)
  - **Web MQTT over WebSocket** (memerlukan plugin RabbitMQ Web MQTT, default `ws://localhost:15675/ws`)
- Publish/subscribe pesan:
  - Mode AMQP: melalui topic exchange (`rmq_chat_exchange`)
  - Mode Web MQTT: melalui topik MQTT (mis. `channel/general`, `channel/#`)
- Pengaturan topik publish dan subscribe langsung dari UI
- Pengaturan nama pengguna dari UI
- Tampilan pesan chat dan panel log koneksi

## Struktur Proyek

- `lib/config.dart` — konfigurasi koneksi RabbitMQ (transport, host/port, kredensial, exchange/topik default)
- `lib/models/chat_message.dart` — model data pesan chat
- `lib/services/rabbitmq_service.dart` — layanan koneksi RabbitMQ (AMQP/Web MQTT), publish/subscribe, dan log
- `lib/screens/chat_screen.dart` — layar utama UI chat
- `lib/main.dart` — entry point aplikasi

## Prasyarat

- Flutter SDK (sesuai constraint `pubspec.yaml`, saat ini `^3.14.0`)
- Server RabbitMQ yang berjalan

### Catatan untuk mode AMQP
- Pastikan port AMQP RabbitMQ dapat diakses (default `5672`).

### Catatan untuk mode Web MQTT
- Aktifkan plugin Web MQTT di RabbitMQ.
- Pastikan endpoint WebSocket dapat diakses (default `ws://localhost:15675/ws`).

## Konfigurasi

Ubah pengaturan koneksi di `lib/config.dart`, misalnya:

- `transport` — pilih `RmqTransport.amqp` atau `RmqTransport.webMqtt`
- `amqpHost`, `amqpPort`, `amqpUsername`, `amqpPassword` — untuk mode AMQP
- `mqttWsUrl`, `mqttUsername`, `mqttPassword` — untuk mode Web MQTT
- `exchangeName`, `defaultTopic`, `defaultUsername` — default aplikasi chat

## Menjalankan Aplikasi

1. Install dependensi:

   ```bash
   flutter pub get
   ```

2. Jalankan aplikasi:

   ```bash
   flutter run
   ```

## Cara Pakai

1. Isi **Nama Anda**.
2. Klik **Hubungkan** untuk menyambung ke RabbitMQ.
3. Atur **Topik publish** dan **Topik subscribe** (bisa sama atau berbeda).
4. Ketik pesan lalu kirim.
5. Gunakan ikon log di AppBar untuk melihat log koneksi/debug.

## Dependensi Utama

- `dart_amqp` — koneksi AMQP RabbitMQ
- `mqtt_client` — koneksi Web MQTT via WebSocket
- `material_ui` — komponen UI
- `intl` — format waktu pesan/log

## Catatan

- Proyek ini adalah contoh/dasar untuk eksperimen chat berbasis RabbitMQ.
- Konfigurasi broker saat ini masih disimpan langsung di kode (`lib/config.dart`).
