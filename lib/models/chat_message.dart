class ChatMessage {
  final String id;
  final String sender;
  final String body;
  final String topic;
  final DateTime timestamp;
  final bool isMe;

  const ChatMessage({
    required this.id,
    required this.sender,
    required this.body,
    required this.topic,
    required this.timestamp,
    required this.isMe,
  });

  Map<String, dynamic> toJson() {
    return {
      'id': id,
      'sender': sender,
      'body': body,
      'topic': topic,
      'timestamp': timestamp.toIso8601String(),
    };
  }

  factory ChatMessage.fromJson(
    Map<String, dynamic> json, {
    required String currentSender,
  }) {
    final sender = (json['sender'] ?? 'Unknown').toString();
    final tsRaw = json['timestamp']?.toString();
    final timestamp = tsRaw != null ? DateTime.tryParse(tsRaw) : null;
    return ChatMessage(
      id: (json['id'] ?? '').toString(),
      sender: sender,
      body: (json['body'] ?? '').toString(),
      topic: (json['topic'] ?? '').toString(),
      timestamp: (timestamp ?? DateTime.now()).toLocal(),
      isMe: sender == currentSender,
    );
  }
}
