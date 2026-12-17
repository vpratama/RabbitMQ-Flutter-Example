import 'dart:async';

import 'package:material_ui/material_ui.dart';
import 'package:intl/intl.dart';

import '../config.dart';
import '../models/chat_message.dart';
import '../services/rabbitmq_service.dart';

class ChatScreen extends StatefulWidget {
  const ChatScreen({super.key});

  @override
  State<ChatScreen> createState() => _ChatScreenState();
}

class _ChatScreenState extends State<ChatScreen> {
  late final RabbitMqService _service;

  final TextEditingController _messageController = TextEditingController();
  final TextEditingController _publishTopicController =
      TextEditingController(text: RmqConfig.defaultTopic);
  final TextEditingController _subscribeTopicController =
      TextEditingController(text: RmqConfig.defaultTopic);
  final TextEditingController _usernameController =
      TextEditingController(text: RmqConfig.defaultUsername);
  final ScrollController _scrollController = ScrollController();

  final List<ChatMessage> _messages = [];
  final List<String> _logs = [];

  StreamSubscription<ChatMessage>? _messageSub;
  StreamSubscription<RmqConnectionStatus>? _statusSub;
  StreamSubscription<String>? _logSub;

  RmqConnectionStatus _status = RmqConnectionStatus.disconnected;
  bool _showLogs = false;
  bool _isApplyingTopic = false;

  @override
  void initState() {
    super.initState();
    _service = RabbitMqService();
    _messageSub = _service.messages.listen((message) {
      setState(() {
        _messages.add(message);
      });
      _scrollToBottom();
    });
    _statusSub = _service.statusStream.listen((status) {
      setState(() {
        _status = status;
      });
    });
    _logSub = _service.logs.listen((entry) {
      setState(() {
        _logs.add('[${_timeNow()}] $entry');
        if (_logs.length > 200) {
          _logs.removeRange(0, _logs.length - 200);
        }
      });
    });
  }

  @override
  void dispose() {
    _messageSub?.cancel();
    _statusSub?.cancel();
    _logSub?.cancel();
    _messageController.dispose();
    _publishTopicController.dispose();
    _subscribeTopicController.dispose();
    _usernameController.dispose();
    _scrollController.dispose();
    _service.dispose();
    super.dispose();
  }

  String _timeNow() => DateFormat('HH:mm:ss').format(DateTime.now());

  void _scrollToBottom() {
    WidgetsBinding.instance.addPostFrameCallback((_) {
      if (!_scrollController.hasClients) return;
      _scrollController.animateTo(
        _scrollController.position.maxScrollExtent + 80,
        duration: const Duration(milliseconds: 200),
        curve: Curves.easeOut,
      );
    });
  }

  Future<void> _toggleConnection() async {
    if (_status == RmqConnectionStatus.connected ||
        _status == RmqConnectionStatus.connecting) {
      await _service.disconnect();
      return;
    }

    _service.updateIdentity(username: _usernameController.text);
    _service.updatePublishTopic(_publishTopicController.text);

    try {
      await _service.connect();
      // Terapkan topik subscription setelah terhubung (jika diubah saat belum terhubung).
      final desiredSub = _subscribeTopicController.text.trim();
      if (desiredSub.isNotEmpty && desiredSub != _service.subscribeTopic) {
        await _service.updateSubscribeTopic(desiredSub);
      }
    } catch (e) {
      if (!mounted) return;
      _showSnack('Gagal terhubung: $e', isError: true);
    }
  }

  Future<void> _applyPublishTopic() async {
    final topic = _publishTopicController.text.trim();
    if (topic.isEmpty) {
      _showSnack('Topik publish tidak boleh kosong.', isError: true);
      return;
    }
    _service.updatePublishTopic(topic);
    _showSnack('Topik publish diset ke "$topic".');
    setState(() {});
  }

  Future<void> _applySubscribeTopic() async {
    final topic = _subscribeTopicController.text.trim();
    if (topic.isEmpty) {
      _showSnack('Topik subscribe tidak boleh kosong.', isError: true);
      return;
    }
    setState(() {
      _isApplyingTopic = true;
    });
    try {
      await _service.updateSubscribeTopic(topic);
      if (!mounted) return;
      _showSnack('Topik subscribe diset ke "$topic".');
    } catch (e) {
      if (!mounted) return;
      _showSnack('Gagal mengubah topik subscribe: $e', isError: true);
    } finally {
      if (mounted) {
        setState(() {
          _isApplyingTopic = false;
        });
      }
    }
  }

  Future<void> _applyUsername() async {
    final name = _usernameController.text.trim();
    if (name.isEmpty) {
      _showSnack('Nama pengguna tidak boleh kosong.', isError: true);
      return;
    }
    _service.updateIdentity(username: name);
    _showSnack('Nama pengguna diset ke "$name".');
    setState(() {});
  }

  Future<void> _sendMessage() async {
    final text = _messageController.text.trim();
    if (text.isEmpty) return;

    // Pastikan service menggunakan nilai terbaru dari field input.
    _service.updateIdentity(username: _usernameController.text);
    _service.updatePublishTopic(_publishTopicController.text);

    try {
      await _service.publish(text);
      _messageController.clear();
    } catch (e) {
      if (!mounted) return;
      _showSnack('Gagal mengirim: $e', isError: true);
    }
  }

  void _showSnack(String message, {bool isError = false}) {
    ScaffoldMessenger.of(context).showSnackBar(
      SnackBar(
        content: Text(message),
        backgroundColor: isError ? Colors.red.shade700 : null,
        duration: const Duration(seconds: 2),
      ),
    );
  }

  String _brokerLabel() {
    switch (RmqConfig.transport) {
      case RmqTransport.amqp:
        return 'Transport: ${RmqConfig.transportLabel}  •  Broker: ${RmqConfig.amqpHost}:${RmqConfig.amqpPort}${RmqConfig.amqpVirtualHost}  •  Exchange: ${RmqConfig.exchangeName} (topic)';
      case RmqTransport.webMqtt:
        return 'Transport: ${RmqConfig.transportLabel}  •  URL: ${RmqConfig.mqttWsUrl}  •  Topik MQTT';
    }
  }

  Color _statusColor() {
    switch (_status) {
      case RmqConnectionStatus.connected:
        return Colors.green;
      case RmqConnectionStatus.connecting:
        return Colors.orange;
      case RmqConnectionStatus.error:
        return Colors.red;
      case RmqConnectionStatus.disconnected:
        return Colors.grey;
    }
  }

  String _statusLabel() {
    switch (_status) {
      case RmqConnectionStatus.connected:
        return 'Terhubung';
      case RmqConnectionStatus.connecting:
        return 'Menghubungkan...';
      case RmqConnectionStatus.error:
        return 'Error';
      case RmqConnectionStatus.disconnected:
        return 'Terputus';
    }
  }

  @override
  Widget build(BuildContext context) {
    final connected = _status == RmqConnectionStatus.connected;
    final connecting = _status == RmqConnectionStatus.connecting;

    return Scaffold(
      appBar: AppBar(
        title: Text('RMQ Chat (${RmqConfig.transportLabel})'),
        actions: [
          IconButton(
            tooltip: _showLogs ? 'Sembunyikan log' : 'Tampilkan log',
            icon: Icon(_showLogs ? Icons.article : Icons.article_outlined),
            onPressed: () {
              setState(() {
                _showLogs = !_showLogs;
              });
            },
          ),
          Padding(
            padding: const EdgeInsets.only(right: 12),
            child: Center(
              child: Row(
                mainAxisSize: MainAxisSize.min,
                children: [
                  Container(
                    width: 10,
                    height: 10,
                    decoration: BoxDecoration(
                      color: _statusColor(),
                      shape: BoxShape.circle,
                    ),
                  ),
                  const SizedBox(width: 6),
                  Text(_statusLabel(), style: const TextStyle(fontSize: 13)),
                ],
              ),
            ),
          ),
        ],
      ),
      body: Column(
        children: [
          _buildConnectionPanel(connected: connected, connecting: connecting),
          const Divider(height: 1),
          _buildTopicPanel(connected: connected),
          const Divider(height: 1),
          Expanded(
            child: _showLogs ? _buildLogs() : _buildMessageList(),
          ),
          const Divider(height: 1),
          _buildComposer(connected: connected),
        ],
      ),
    );
  }

  Widget _buildConnectionPanel({
    required bool connected,
    required bool connecting,
  }) {
    return Padding(
      padding: const EdgeInsets.fromLTRB(12, 10, 12, 8),
      child: Row(
        children: [
          Expanded(
            child: TextField(
              controller: _usernameController,
              decoration: const InputDecoration(
                labelText: 'Nama Anda',
                border: OutlineInputBorder(),
                isDense: true,
                prefixIcon: Icon(Icons.person_outline),
              ),
              enabled: !connecting,
              onSubmitted: (_) => _applyUsername(),
            ),
          ),
          const SizedBox(width: 8),
          FilledButton.icon(
            onPressed: connecting ? null : _toggleConnection,
            icon: Icon(connected ? Icons.link_off : Icons.link),
            label: Text(connected ? 'Putuskan' : 'Hubungkan'),
            style: FilledButton.styleFrom(
              backgroundColor: connected ? Colors.red.shade600 : null,
              padding: const EdgeInsets.symmetric(horizontal: 16, vertical: 14),
            ),
          ),
        ],
      ),
    );
  }

  Widget _buildTopicPanel({required bool connected}) {
    return Padding(
      padding: const EdgeInsets.fromLTRB(12, 8, 12, 10),
      child: Column(
        crossAxisAlignment: CrossAxisAlignment.start,
        children: [
          Row(
            children: [
              Expanded(
                child: TextField(
                  controller: _publishTopicController,
                  decoration: const InputDecoration(
                    labelText: 'Topik publish (routing key)',
                    border: OutlineInputBorder(),
                    isDense: true,
                    prefixIcon: Icon(Icons.upload_outlined),
                  ),
                  onSubmitted: (_) => _applyPublishTopic(),
                ),
              ),
              const SizedBox(width: 8),
              OutlinedButton(
                onPressed: _applyPublishTopic,
                child: const Text('Terapkan'),
              ),
            ],
          ),
          const SizedBox(height: 8),
          Row(
            children: [
              Expanded(
                child: TextField(
                  controller: _subscribeTopicController,
                  decoration: const InputDecoration(
                    labelText: 'Topik subscribe (routing key / pola)',
                    helperText:
                        'Contoh AMQP: chat.general/chat.*  •  Contoh MQTT: channel/general, channel/# (bukan *)',
                    border: OutlineInputBorder(),
                    isDense: true,
                    prefixIcon: Icon(Icons.download_outlined),
                  ),
                  onSubmitted: (_) => _applySubscribeTopic(),
                ),
              ),
              const SizedBox(width: 8),
              OutlinedButton(
                onPressed: _isApplyingTopic ? null : _applySubscribeTopic,
                child: _isApplyingTopic
                    ? const SizedBox(
                        width: 16,
                        height: 16,
                        child: CircularProgressIndicator(strokeWidth: 2),
                      )
                    : const Text('Terapkan'),
              ),
            ],
          ),
          const SizedBox(height: 6),
          Text(
            _brokerLabel(),
            style: Theme.of(context).textTheme.bodySmall?.copyWith(
                  color: Colors.grey.shade700,
                ),
          ),
        ],
      ),
    );
  }

  Widget _buildMessageList() {
    if (_messages.isEmpty) {
      return Center(
        child: Padding(
          padding: const EdgeInsets.all(24),
          child: Text(
            'Belum ada pesan.\n\nHubungkan ke RabbitMQ, atur topik publish/subscribe, lalu mulai chat.',
            textAlign: TextAlign.center,
            style: TextStyle(color: Colors.grey.shade600),
          ),
        ),
      );
    }

    return ListView.builder(
      controller: _scrollController,
      padding: const EdgeInsets.symmetric(horizontal: 12, vertical: 10),
      itemCount: _messages.length,
      itemBuilder: (context, index) {
        final msg = _messages[index];
        return _MessageBubble(message: msg);
      },
    );
  }

  Widget _buildLogs() {
    if (_logs.isEmpty) {
      return Center(
        child: Text(
          'Belum ada log.',
          style: TextStyle(color: Colors.grey.shade600),
        ),
      );
    }
    return ListView.builder(
      padding: const EdgeInsets.all(12),
      itemCount: _logs.length,
      itemBuilder: (context, index) {
        return Padding(
          padding: const EdgeInsets.symmetric(vertical: 2),
          child: Text(
            _logs[index],
            style: const TextStyle(fontFamily: 'monospace', fontSize: 12),
          ),
        );
      },
    );
  }

  Widget _buildComposer({required bool connected}) {
    return SafeArea(
      top: false,
      child: Padding(
        padding: const EdgeInsets.fromLTRB(12, 8, 12, 12),
        child: Row(
          children: [
            Expanded(
              child: TextField(
                controller: _messageController,
                decoration: InputDecoration(
                  hintText:
                      connected ? 'Ketik pesan...' : 'Hubungkan untuk mulai chat',
                  border: const OutlineInputBorder(),
                  isDense: true,
                ),
                enabled: connected,
                textInputAction: TextInputAction.send,
                onSubmitted: (_) => _sendMessage(),
                minLines: 1,
                maxLines: 4,
              ),
            ),
            const SizedBox(width: 8),
            FilledButton(
              onPressed: connected ? _sendMessage : null,
              style: FilledButton.styleFrom(
                padding: const EdgeInsets.symmetric(horizontal: 16, vertical: 14),
              ),
              child: const Icon(Icons.send),
            ),
          ],
        ),
      ),
    );
  }
}

class _MessageBubble extends StatelessWidget {
  const _MessageBubble({required this.message});

  final ChatMessage message;

  @override
  Widget build(BuildContext context) {
    final isMe = message.isMe;
    final time = DateFormat('HH:mm').format(message.timestamp);
    final bubbleColor =
        isMe ? Theme.of(context).colorScheme.primaryContainer : Colors.grey.shade200;
    final align = isMe ? CrossAxisAlignment.end : CrossAxisAlignment.start;
    final radius = BorderRadius.only(
      topLeft: const Radius.circular(14),
      topRight: const Radius.circular(14),
      bottomLeft: Radius.circular(isMe ? 14 : 4),
      bottomRight: Radius.circular(isMe ? 4 : 14),
    );

    return Padding(
      padding: const EdgeInsets.symmetric(vertical: 4),
      child: Column(
        crossAxisAlignment: align,
        children: [
          Padding(
            padding: const EdgeInsets.symmetric(horizontal: 4),
            child: Text(
              '${message.sender} • ${message.topic}',
              style: TextStyle(
                fontSize: 11,
                color: Colors.grey.shade700,
                fontWeight: FontWeight.w500,
              ),
            ),
          ),
          const SizedBox(height: 2),
          Container(
            constraints: const BoxConstraints(maxWidth: 520),
            padding: const EdgeInsets.symmetric(horizontal: 12, vertical: 8),
            decoration: BoxDecoration(color: bubbleColor, borderRadius: radius),
            child: Column(
              crossAxisAlignment: align,
              children: [
                Text(message.body, style: const TextStyle(fontSize: 15)),
                const SizedBox(height: 4),
                Text(
                  time,
                  style: TextStyle(fontSize: 10, color: Colors.grey.shade700),
                ),
              ],
            ),
          ),
        ],
      ),
    );
  }
}
