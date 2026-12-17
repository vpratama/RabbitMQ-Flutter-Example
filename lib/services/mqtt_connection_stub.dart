import 'package:mqtt_client/mqtt_client.dart';

/// Membuat klien MQTT sesuai platform (IO/Web).
MqttClient createMqttClient(String url, String clientId) {
  throw UnsupportedError('Platform tidak didukung untuk Web MQTT.');
}
