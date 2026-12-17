import 'package:mqtt_client/mqtt_client.dart';
import 'package:mqtt_client/mqtt_server_client.dart';

/// Membuat klien MQTT untuk platform non-web (Android/iOS/desktop).
MqttClient createMqttClient(String url, String clientId) {
  final uri = Uri.parse(url);
  final port = uri.hasPort ? uri.port : (uri.scheme == 'wss' ? 443 : 80);
  final server = uri.toString();
  final client = MqttServerClient.withPort(server, clientId, port);
  client.useWebSocket = true;
  // Penting: untuk WebSocket, TLS ditentukan oleh skema URL (ws/wss).
  // Jangan set secure=true karena akan memakai jalur SecureSocket TCP biasa,
  // bukan WebSocket, sehingga koneksi wss://.../ws gagal.
  client.secure = false;
  // RabbitMQ Web MQTT umumnya menerima subprotocol mqtt.
  client.websocketProtocols = MqttClientConstants.protocolsSingleDefault;
  client.logging(on: false);
  client.keepAlivePeriod = 20;
  client.autoReconnect = true;
  return client;
}
