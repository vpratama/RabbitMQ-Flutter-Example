import 'package:mqtt_client/mqtt_browser_client.dart';
import 'package:mqtt_client/mqtt_client.dart';

/// Membuat klien MQTT untuk platform web (browser).
MqttClient createMqttClient(String url, String clientId) {
  final uri = Uri.parse(url);
  final port = uri.hasPort ? uri.port : (uri.scheme == 'wss' ? 443 : 80);
  final client = MqttBrowserClient.withPort(uri.toString(), clientId, port);
  client.websocketProtocols = MqttClientConstants.protocolsSingleDefault;
  client.keepAlivePeriod = 20;
  // autoReconnect didukung oleh MqttBrowserClient melalui properti yang sama.
  client.autoReconnect = true;
  return client;
}
