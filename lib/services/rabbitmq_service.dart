import 'dart:async';
import 'dart:convert';

import 'package:dart_amqp/dart_amqp.dart';
import 'package:stomp_dart_client/stomp_dart_client.dart';

import '../config.dart';
import '../models/chat_message.dart';

enum RmqConnectionStatus { disconnected, connecting, connected, error }

/// Mengelola koneksi ke RabbitMQ dan menyediakan pesan pub/sub.
///
/// Mendukung dua transport (dikonfigurasi di [RmqConfig.transport]):
/// - AMQP 0-9-1 melalui `dart_amqp` (native)
/// - Web STOMP melalui WebSocket via `stomp_dart_client` (plugin RabbitMQ Web STOMP)
///
/// Pesan dipublikasikan ke topic exchange dan dikonsumsi dari
/// subscription berbasis topik menggunakan topik yang dipilih pengguna.
class RabbitMqService {
  RabbitMqService({String? clientId}) : _clientId = clientId ?? _makeId();

  final String _clientId;

  // --- State AMQP ---
  Client? _amqpClient;
  Channel? _amqpChannel;
  Exchange? _amqpExchange;
  Consumer? _amqpConsumer;

  // --- State STOMP ---
  StompClient? _stompClient;
  StompUnsubscribe? _stompUnsubscribe;
  Completer<void>? _stompConnectCompleter;

  String _publishTopic = RmqConfig.defaultTopic;
  String _subscribeTopic = RmqConfig.defaultTopic;
  String _username = RmqConfig.defaultUsername;

  final StreamController<ChatMessage> _messageController =
      StreamController<ChatMessage>.broadcast();
  final StreamController<RmqConnectionStatus> _statusController =
      StreamController<RmqConnectionStatus>.broadcast();
  final StreamController<String> _logController =
      StreamController<String>.broadcast();

  RmqConnectionStatus _status = RmqConnectionStatus.disconnected;

  Stream<ChatMessage> get messages => _messageController.stream;
  Stream<RmqConnectionStatus> get statusStream => _statusController.stream;
  Stream<String> get logs => _logController.stream;

  RmqConnectionStatus get status => _status;
  String get publishTopic => _publishTopic;
  String get subscribeTopic => _subscribeTopic;
  String get username => _username;
  bool get isConnected => _status == RmqConnectionStatus.connected;
  RmqTransport get transport => RmqConfig.transport;

  void _setStatus(RmqConnectionStatus value) {
    _status = value;
    if (!_statusController.isClosed) {
      _statusController.add(value);
    }
  }

  void _log(String message) {
    if (!_logController.isClosed) {
      _logController.add(message);
    }
  }

  void updateIdentity({String? username}) {
    final next = username?.trim();
    if (next != null && next.isNotEmpty) {
      _username = next;
    }
  }

  void updatePublishTopic(String topic) {
    final next = topic.trim();
    if (next.isNotEmpty) {
      _publishTopic = next;
      _log('Topik publish diset ke "$_publishTopic".');
    }
  }

  Future<void> connect() async {
    if (_status == RmqConnectionStatus.connecting ||
        _status == RmqConnectionStatus.connected) {
      return;
    }

    _setStatus(RmqConnectionStatus.connecting);
    _log('Menghubungkan ke RabbitMQ (${RmqConfig.transportLabel})...');

    try {
      switch (RmqConfig.transport) {
        case RmqTransport.amqp:
          await _connectAmqp();
          break;
        case RmqTransport.webStomp:
          await _connectStomp();
          break;
      }
      _setStatus(RmqConnectionStatus.connected);
      _log('Terhubung.');
    } catch (e) {
      _log('Gagal terhubung: $e');
      _setStatus(RmqConnectionStatus.error);
      await _cleanup();
      rethrow;
    }
  }

  // ---------------------------------------------------------------------------
  // Implementasi AMQP
  // ---------------------------------------------------------------------------

  Future<void> _connectAmqp() async {
    final settings = ConnectionSettings(
      host: RmqConfig.amqpHost,
      port: RmqConfig.amqpPort,
      virtualHost: RmqConfig.amqpVirtualHost,
      authProvider: PlainAuthenticator(
        RmqConfig.amqpUsername,
        RmqConfig.amqpPassword,
      ),
    );

    _amqpClient = Client(settings: settings);
    _amqpChannel = await _amqpClient!.channel();

    // Deklarasikan topic exchange durable untuk routing pub/sub.
    _amqpExchange = await _amqpChannel!.exchange(
      RmqConfig.exchangeName,
      ExchangeType.TOPIC,
      durable: true,
    );

    await _bindAmqpConsumer(_subscribeTopic);

    _amqpClient!.errorListener((error) {
      _log('Kesalahan koneksi: $error');
      _setStatus(RmqConnectionStatus.error);
    });
  }

  Future<void> _bindAmqpConsumer(String topic) async {
    if (_amqpChannel == null || _amqpExchange == null) {
      throw StateError('Belum terhubung ke RabbitMQ (AMQP).');
    }

    // Hentikan consumer/queue sebelumnya jika ada.
    await _amqpConsumer?.cancel();
    _amqpConsumer = null;

    // Queue eksklusif dan auto-delete per klien agar setiap peserta chat menerima
    // salinan pesan sendiri yang cocok dengan topik subscription.
    final queue = await _amqpChannel!.queue(
      '',
      exclusive: true,
      autoDelete: true,
      declare: true,
    );
    await queue.bind(_amqpExchange!, topic);
    _amqpConsumer = await queue.consume(noAck: true);

    _amqpConsumer!.listen(
      (AmqpMessage message) {
        _handleIncoming(message.payloadAsString);
      },
      onError: (Object error) {
        _log('Kesalahan consumer: $error');
      },
      onDone: () {
        _log('Consumer ditutup.');
      },
    );

    _subscribeTopic = topic;
    _log('Berlangganan ke topik "$_subscribeTopic".');
  }

  // ---------------------------------------------------------------------------
  // Implementasi Web STOMP
  // ---------------------------------------------------------------------------

  Future<void> _connectStomp() async {
    _stompConnectCompleter = Completer<void>();

    final config = RmqConfig.stompUseSockJS
        ? StompConfig.sockJS(
            url: RmqConfig.stompUrl,
            stompConnectHeaders: {
              'login': RmqConfig.stompLogin,
              'passcode': RmqConfig.stompPasscode,
              'host': RmqConfig.stompVirtualHost,
              'accept-version': '1.1,1.2',
              'heart-beat': '10000,10000',
            },
            webSocketConnectHeaders: {
              'login': RmqConfig.stompLogin,
              'passcode': RmqConfig.stompPasscode,
            },
            onConnect: _onStompConnect,
            onStompError: _onStompError,
            onWebSocketError: _onStompWebSocketError,
            onDisconnect: _onStompDisconnect,
            onDebugMessage: (msg) => _log('[STOMP] $msg'),
            reconnectDelay: const Duration(seconds: 5),
          )
        : StompConfig(
            url: RmqConfig.stompUrl,
            stompConnectHeaders: {
              'login': RmqConfig.stompLogin,
              'passcode': RmqConfig.stompPasscode,
              'host': RmqConfig.stompVirtualHost,
              'accept-version': '1.1,1.2',
              'heart-beat': '10000,10000',
            },
            webSocketConnectHeaders: {
              'login': RmqConfig.stompLogin,
              'passcode': RmqConfig.stompPasscode,
            },
            onConnect: _onStompConnect,
            onStompError: _onStompError,
            onWebSocketError: _onStompWebSocketError,
            onDisconnect: _onStompDisconnect,
            onDebugMessage: (msg) => _log('[STOMP] $msg'),
            reconnectDelay: const Duration(seconds: 5),
          );

    _stompClient = StompClient(config: config);
    _stompClient!.activate();

    // Tunggu frame STOMP CONNECTED (atau error/timeout).
    await _stompConnectCompleter!.future.timeout(
      const Duration(seconds: 15),
      onTimeout: () {
        throw TimeoutException('Koneksi STOMP timeout.');
      },
    );
  }

  void _onStompConnect(StompFrame frame) {
    _log('STOMP terhubung.');
    _subscribeStomp(_subscribeTopic);
    if (_stompConnectCompleter != null && !_stompConnectCompleter!.isCompleted) {
      _stompConnectCompleter!.complete();
    } else {
      // Terhubung ulang otomatis; lakukan subscribe ulang dan tandai terhubung.
      _setStatus(RmqConnectionStatus.connected);
    }
  }

  void _onStompError(StompFrame frame) {
    final body = frame.body ?? '';
    _log('Kesalahan STOMP: ${frame.headers} $body');
    if (_stompConnectCompleter != null && !_stompConnectCompleter!.isCompleted) {
      _stompConnectCompleter!.completeError(
        StateError('Kesalahan STOMP: ${frame.headers}'),
      );
    }
    _setStatus(RmqConnectionStatus.error);
  }

  void _onStompWebSocketError(dynamic error) {
    _log('Kesalahan WebSocket: $error');
    if (_stompConnectCompleter != null && !_stompConnectCompleter!.isCompleted) {
      _stompConnectCompleter!.completeError(error);
    }
  }

  void _onStompDisconnect(StompFrame frame) {
    _log('STOMP terputus.');
    if (_status != RmqConnectionStatus.disconnected) {
      _setStatus(RmqConnectionStatus.disconnected);
    }
  }

  void _subscribeStomp(String topic) {
    if (_stompClient == null || !_stompClient!.connected) {
      throw StateError('Belum terhubung ke RabbitMQ (STOMP).');
    }

    // Batalkan subscription sebelumnya jika ada.
    if (_stompUnsubscribe != null) {
      _stompUnsubscribe!(unsubscribeHeaders: {'id': 'sub-0'});
      _stompUnsubscribe = null;
    }

    // Destination STOMP RabbitMQ untuk topic exchange:
    // /exchange/<nama-exchange>/<routing-key>
    final destination = '/exchange/${RmqConfig.exchangeName}/$topic';
    _stompUnsubscribe = _stompClient!.subscribe(
      destination: destination,
      callback: (frame) {
        final body = frame.body;
        if (body != null) {
          _handleIncoming(body);
        }
      },
      headers: {
        'id': 'sub-0',
        'ack': 'auto',
      },
    );

    _subscribeTopic = topic;
    _log('Berlangganan ke topik "$_subscribeTopic" ($destination).');
  }

  // ---------------------------------------------------------------------------
  // Logika bersama
  // ---------------------------------------------------------------------------

  void _handleIncoming(String payload) {
    try {
      final decoded = jsonDecode(payload);
      if (decoded is! Map<String, dynamic>) {
        _log('Pesan diabaikan karena bukan objek JSON.');
        return;
      }
      final chatMessage = ChatMessage.fromJson(
        decoded,
        currentSender: _username,
      );
      // Hindari menggandakan pesan sendiri jika kembali lewat topik yang sama.
      if (chatMessage.sender == _username && chatMessage.id.startsWith(_clientId)) {
        return;
      }
      if (!_messageController.isClosed) {
        _messageController.add(chatMessage);
      }
    } catch (e) {
      _log('Gagal memproses pesan masuk: $e');
    }
  }

  /// Mengubah topik subscription. Melakukan bind ulang consumer/subscription.
  Future<void> updateSubscribeTopic(String topic) async {
    final next = topic.trim();
    if (next.isEmpty || next == _subscribeTopic) {
      if (next.isNotEmpty && next == _subscribeTopic) {
        _log('Topik subscription tidak berubah.');
      }
      return;
    }
    if (!isConnected) {
      _subscribeTopic = next;
      _log('Topik subscription diset ke "$_subscribeTopic" (akan diterapkan saat terhubung).');
      return;
    }
    _log('Mengganti topik subscription ke "$next"...');
    switch (RmqConfig.transport) {
      case RmqTransport.amqp:
        await _bindAmqpConsumer(next);
        break;
      case RmqTransport.webStomp:
        _subscribeStomp(next);
        break;
    }
  }

  /// Mempublikasikan pesan chat ke topik publish saat ini.
  Future<void> publish(String body) async {
    final text = body.trim();
    if (text.isEmpty) return;
    if (!isConnected) {
      throw StateError('Belum terhubung ke RabbitMQ.');
    }

    final message = ChatMessage(
      id: '$_clientId-${DateTime.now().microsecondsSinceEpoch}',
      sender: _username,
      body: text,
      topic: _publishTopic,
      timestamp: DateTime.now(),
      isMe: true,
    );

    final payload = jsonEncode(message.toJson());

    switch (RmqConfig.transport) {
      case RmqTransport.amqp:
        if (_amqpExchange == null) {
          throw StateError('Exchange AMQP belum siap.');
        }
        _amqpExchange!.publish(payload, _publishTopic);
        break;
      case RmqTransport.webStomp:
        if (_stompClient == null || !_stompClient!.connected) {
          throw StateError('Klien STOMP belum terhubung.');
        }
        final destination =
            '/exchange/${RmqConfig.exchangeName}/$_publishTopic';
        _stompClient!.send(
          destination: destination,
          body: payload,
          headers: {'content-type': 'application/json'},
        );
        break;
    }

    // Tampilkan pesan lokal agar pengirim langsung melihat pesannya.
    if (!_messageController.isClosed) {
      _messageController.add(message);
    }
    _log('Pesan dipublikasikan ke "$_publishTopic".');
  }

  Future<void> disconnect() async {
    _log('Memutuskan koneksi...');
    await _cleanup();
    _setStatus(RmqConnectionStatus.disconnected);
    _log('Koneksi terputus.');
  }

  Future<void> _cleanup() async {
    // Pembersihan AMQP
    try {
      await _amqpConsumer?.cancel();
    } catch (_) {}
    _amqpConsumer = null;
    _amqpExchange = null;
    try {
      await _amqpChannel?.close();
    } catch (_) {}
    _amqpChannel = null;
    try {
      await _amqpClient?.close();
    } catch (_) {}
    _amqpClient = null;

    // Pembersihan STOMP
    try {
      if (_stompUnsubscribe != null) {
        _stompUnsubscribe!(unsubscribeHeaders: {'id': 'sub-0'});
      }
    } catch (_) {}
    _stompUnsubscribe = null;
    try {
      _stompClient?.deactivate();
    } catch (_) {}
    _stompClient = null;
    if (_stompConnectCompleter != null && !_stompConnectCompleter!.isCompleted) {
      _stompConnectCompleter!.completeError(StateError('Koneksi diputus'));
    }
    _stompConnectCompleter = null;
  }

  Future<void> dispose() async {
    await disconnect();
    await _messageController.close();
    await _statusController.close();
    await _logController.close();
  }

  static String _makeId() {
    final micros = DateTime.now().microsecondsSinceEpoch;
    return micros.toRadixString(36);
  }
}
