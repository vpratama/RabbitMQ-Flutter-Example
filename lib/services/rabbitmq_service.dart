import 'dart:async';
import 'dart:convert';

import 'package:dart_amqp/dart_amqp.dart';
import 'package:mqtt_client/mqtt_client.dart';

import '../config.dart';
import '../models/chat_message.dart';
import 'mqtt_connection_stub.dart'
    if (dart.library.io) 'mqtt_connection_io.dart'
    if (dart.library.js_interop) 'mqtt_connection_web.dart';

enum RmqConnectionStatus { disconnected, connecting, connected, error }

/// Mengelola koneksi ke RabbitMQ dan menyediakan pesan pub/sub.
///
/// Mendukung dua transport (dikonfigurasi di [RmqConfig.transport]):
/// - AMQP 0-9-1 melalui `dart_amqp` (native)
/// - Web MQTT melalui WebSocket via `mqtt_client` (plugin RabbitMQ Web MQTT)
///
/// Pesan dipublikasikan ke topik (exchange/routing key pada AMQP, topic MQTT pada Web MQTT)
/// dan dikonsumsi dari subscription topik yang dipilih pengguna.
class RabbitMqService {
  RabbitMqService({String? clientId}) : _clientId = clientId ?? _makeId();

  final String _clientId;

  // --- State AMQP ---
  Client? _amqpClient;
  Channel? _amqpChannel;
  Exchange? _amqpExchange;
  Consumer? _amqpConsumer;

  // --- State Web MQTT ---
  MqttClient? _mqttClient;
  StreamSubscription<List<MqttReceivedMessage<MqttMessage>>>? _mqttUpdatesSub;
  bool _mqttIntentionalDisconnect = false;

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
        case RmqTransport.webMqtt:
          await _connectMqtt();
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
        _handleIncoming(
          message.payloadAsString,
          topic: message.routingKey,
          source: 'AMQP',
        );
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
  // Implementasi Web MQTT
  // ---------------------------------------------------------------------------

  Future<void> _connectMqtt() async {
    _mqttIntentionalDisconnect = false;
    final client = createMqttClient(RmqConfig.mqttWsUrl, _clientId);
    _mqttClient = client;

    client.logging(on: false);
    client.keepAlivePeriod = 20;
    client.autoReconnect = true;
    client.onConnected = _onMqttConnected;
    client.onDisconnected = _onMqttDisconnected;
    client.onAutoReconnect = () {
      _log('MQTT mencoba menyambung ulang...');
      _setStatus(RmqConnectionStatus.connecting);
    };
    client.onAutoReconnected = () {
      _log('MQTT tersambung ulang.');
      // Subscription ulang dilakukan setelah reconnect untuk memastikan topik aktif.
      _subscribeMqtt(_subscribeTopic);
      _setStatus(RmqConnectionStatus.connected);
    };

    final connMessage = MqttConnectMessage()
        .withClientIdentifier(_clientId)
        .startClean()
        .withWillQos(MqttQos.atLeastOnce);
    if (RmqConfig.mqttUsername.isNotEmpty) {
      connMessage.authenticateAs(
        RmqConfig.mqttUsername,
        RmqConfig.mqttPassword,
      );
    }
    client.connectionMessage = connMessage;

    try {
      await client.connect().timeout(const Duration(seconds: 15));
    } on Exception catch (e) {
      client.disconnect();
      _mqttClient = null;
      throw StateError('Koneksi MQTT gagal: $e');
    }

    if (client.connectionStatus?.state != MqttConnectionState.connected) {
      final state = client.connectionStatus?.state;
      client.disconnect();
      _mqttClient = null;
      throw StateError('Koneksi MQTT tidak berhasil (status: $state).');
    }

    _mqttUpdatesSub = client.updates?.listen(_onMqttMessages);
    _subscribeMqtt(_subscribeTopic);
  }

  void _onMqttConnected() {
    _log('MQTT terhubung.');
  }

  void _onMqttDisconnected() {
    if (_mqttIntentionalDisconnect) return;
    _log('MQTT terputus.');
    if (_status != RmqConnectionStatus.disconnected) {
      _setStatus(RmqConnectionStatus.disconnected);
    }
  }

  void _onMqttMessages(List<MqttReceivedMessage<MqttMessage>> events) {
    for (final event in events) {
      final message = event.payload;
      if (message is! MqttPublishMessage) continue;
      final payload =
          MqttPublishPayload.bytesToStringAsString(message.payload.message);
      _handleIncoming(payload, topic: event.topic, source: 'MQTT');
    }
  }

  void _subscribeMqtt(String topic) {
    final client = _mqttClient;
    if (client == null ||
        client.connectionStatus?.state != MqttConnectionState.connected) {
      throw StateError('Belum terhubung ke RabbitMQ (MQTT).');
    }

    // Batalkan subscription sebelumnya jika topik berubah.
    if (_subscribeTopic.isNotEmpty && _subscribeTopic != topic) {
      try {
        client.unsubscribe(_subscribeTopic);
      } catch (_) {}
    }

    client.subscribe(topic, MqttQos.atLeastOnce);
    _subscribeTopic = topic;
    _log('Berlangganan ke topik "$_subscribeTopic".');
  }

  // ---------------------------------------------------------------------------
  // Logika bersama
  // ---------------------------------------------------------------------------

  void _handleIncoming(String payload, {String? topic, String? source}) {
    final sourceLabel = source == null ? '' : '[$source] ';
    final topicLabel = (topic == null || topic.isEmpty) ? '' : ' topik "$topic"';
    try {
      final decoded = jsonDecode(payload);
      if (decoded is Map<String, dynamic>) {
        final chatMessage = ChatMessage.fromJson(
          decoded,
          currentSender: _username,
        );
        // Hindari menggandakan pesan sendiri jika kembali lewat topik yang sama.
        if (chatMessage.sender == _username &&
            chatMessage.id.startsWith(_clientId)) {
          return;
        }
        if (!_messageController.isClosed) {
          _messageController.add(chatMessage);
        }
        return;
      }

      // Payload JSON valid tapi bukan object (mis. string/array/number).
      final chatMessage = ChatMessage(
        id: 'incoming-${DateTime.now().microsecondsSinceEpoch}',
        sender: source ?? 'Broker',
        body: payload,
        topic: topic ?? _subscribeTopic,
        timestamp: DateTime.now(),
        isMe: false,
      );
      if (!_messageController.isClosed) {
        _messageController.add(chatMessage);
      }
      _log('${sourceLabel}Pesan non-object diterima$topicLabel, ditampilkan sebagai raw body.');
    } catch (_) {
      // Payload bukan JSON: tampilkan apa adanya (raw).
      final chatMessage = ChatMessage(
        id: 'incoming-${DateTime.now().microsecondsSinceEpoch}',
        sender: source ?? 'Broker',
        body: payload,
        topic: topic ?? _subscribeTopic,
        timestamp: DateTime.now(),
        isMe: false,
      );
      if (!_messageController.isClosed) {
        _messageController.add(chatMessage);
      }
      _log('${sourceLabel}Pesan raw diterima$topicLabel.');
    }
  }

  /// Mengubah topik subscription. Melakukan bind/subscribe ulang.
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
      case RmqTransport.webMqtt:
        _subscribeMqtt(next);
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
      case RmqTransport.webMqtt:
        final client = _mqttClient;
        if (client == null ||
            client.connectionStatus?.state != MqttConnectionState.connected) {
          throw StateError('Klien MQTT belum terhubung.');
        }
        final builder = MqttClientPayloadBuilder();
        builder.addString(payload);
        client.publishMessage(_publishTopic, MqttQos.atLeastOnce, builder.payload!);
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

    // Pembersihan Web MQTT
    _mqttIntentionalDisconnect = true;
    try {
      await _mqttUpdatesSub?.cancel();
    } catch (_) {}
    _mqttUpdatesSub = null;
    try {
      final client = _mqttClient;
      if (client != null) {
        client.autoReconnect = false;
        client.disconnect();
      }
    } catch (_) {}
    _mqttClient = null;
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
