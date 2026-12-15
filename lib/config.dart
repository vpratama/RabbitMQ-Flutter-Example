/// Mode transport/protokol yang digunakan untuk terhubung ke RabbitMQ.
enum RmqTransport {
  /// Koneksi AMQP 0-9-1 native (port default RabbitMQ: 5672).
  amqp,

  /// Web STOMP melalui WebSocket (memerlukan plugin RabbitMQ Web STOMP,
  /// endpoint default: ws://localhost:15674/ws).
  webStomp,
}

/// Konfigurasi koneksi RabbitMQ.
///
/// Ubah nilai-nilai ini agar sesuai dengan broker RabbitMQ Anda.
class RmqConfig {
  RmqConfig._();

  // ---------------------------------------------------------------------------
  // Pemilihan transport
  // ---------------------------------------------------------------------------

  /// Pilih protokol yang digunakan: [RmqTransport.amqp] atau [RmqTransport.webStomp].
  static const RmqTransport transport = RmqTransport.amqp;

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
  // Pengaturan Web STOMP (digunakan saat transport == RmqTransport.webStomp)
  // ---------------------------------------------------------------------------

  /// Endpoint WebSocket untuk plugin RabbitMQ Web STOMP.
  /// Nilai umum:
  /// - ws://localhost:15674/ws   (RabbitMQ Web STOMP)
  /// - http://localhost:15674/ws (endpoint SockJS, set stompUseSockJS = true)
  static const String stompUrl = 'ws://localhost:15674/ws';

  /// Set ke true saat terhubung melalui endpoint SockJS.
  static const bool stompUseSockJS = false;

  /// Login STOMP (username RabbitMQ).
  static const String stompLogin = 'guest';

  /// Passcode STOMP (password RabbitMQ).
  static const String stompPasscode = 'guest';

  /// Header host STOMP opsional (virtual host RabbitMQ). Default: '/'.
  static const String stompVirtualHost = '/';

  // ---------------------------------------------------------------------------
  // Default chat (digunakan oleh kedua transport)
  // ---------------------------------------------------------------------------

  /// Nama topic exchange yang digunakan oleh aplikasi chat.
  static const String exchangeName = 'rmq_chat_exchange';

  /// Topik default saat aplikasi dimulai (dapat diubah di UI).
  static const String defaultTopic = 'chat.general';

  /// Nama tampilan yang digunakan saat mengirim pesan.
  static const String defaultUsername = 'User';

  /// Label yang mudah dibaca untuk transport aktif.
  static String get transportLabel {
    switch (transport) {
      case RmqTransport.amqp:
        return 'AMQP';
      case RmqTransport.webStomp:
        return 'Web STOMP (WebSocket)';
    }
  }
}
