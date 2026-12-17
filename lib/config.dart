/// Mode transport/protokol yang digunakan untuk terhubung ke RabbitMQ.
enum RmqTransport {
  /// Koneksi AMQP 0-9-1 native (port default RabbitMQ: 5672).
  amqp,

  /// MQTT melalui WebSocket (memerlukan plugin RabbitMQ Web MQTT,
  /// endpoint default: ws://localhost:15675/ws).
  webMqtt,
}

/// Konfigurasi koneksi RabbitMQ.
///
/// Ubah nilai-nilai ini agar sesuai dengan broker RabbitMQ Anda.
class RmqConfig {
  RmqConfig._();

  // ---------------------------------------------------------------------------
  // Pemilihan transport
  // ---------------------------------------------------------------------------

  /// Pilih protokol yang digunakan: [RmqTransport.amqp] atau [RmqTransport.webMqtt].
  static const RmqTransport transport = RmqTransport.webMqtt;

  // ---------------------------------------------------------------------------
  // Pengaturan AMQP (digunakan saat transport == RmqTransport.amqp)
  // ---------------------------------------------------------------------------

  /// Hostname atau alamat IP server RabbitMQ.
  static const String amqpHost = 'localhost';

  /// Port AMQP (port default RabbitMQ adalah 5672).
  static const int amqpPort = 5672;

  /// Virtual host.
  static const String amqpVirtualHost = '/';

  /// Username untuk autentikasi.
  static const String amqpUsername = 'guest';

  /// Password untuk autentikasi.
  static const String amqpPassword = 'guest';

  // ---------------------------------------------------------------------------
  // Pengaturan Web MQTT (digunakan saat transport == RmqTransport.webMqtt)
  // ---------------------------------------------------------------------------

  /// URL WebSocket untuk plugin RabbitMQ Web MQTT.
  /// Contoh:
  /// - ws://localhost:15675/ws
  /// - wss://broker.example.com/ws
  static const String mqttWsUrl = 'wss://mqtt.cloudspcc.dpdns.org/ws';

  /// Username MQTT (RabbitMQ username).
  static const String mqttUsername = 'pcc';

  /// Password MQTT (RabbitMQ password).
  static const String mqttPassword = 'pcc';

  // ---------------------------------------------------------------------------
  // Default chat (digunakan oleh kedua transport)
  // ---------------------------------------------------------------------------

  /// Nama topic exchange yang digunakan oleh mode AMQP.
  static const String exchangeName = 'amq.topic';

  /// Topik default saat aplikasi dimulai (dapat diubah di UI).
  /// Gunakan format topik sesuai mode:
  /// - AMQP: routing key/pola topic exchange (contoh: chat.general, chat.*)
  /// - MQTT: topik MQTT (contoh: channel/general, channel/#, channel/+)
  static const String defaultTopic = 'channel/+';

  /// Nama tampilan yang digunakan saat mengirim pesan.
  static const String defaultUsername = 'User';

  /// Label yang mudah dibaca untuk transport aktif.
  static String get transportLabel {
    switch (transport) {
      case RmqTransport.amqp:
        return 'AMQP';
      case RmqTransport.webMqtt:
        return 'Web MQTT (WebSocket)';
    }
  }
}
