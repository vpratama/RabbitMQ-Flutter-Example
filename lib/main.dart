import 'package:material_ui/material_ui.dart';

import 'screens/chat_screen.dart';

void main() {
  runApp(const RmqChatApp());
}

class RmqChatApp extends StatelessWidget {
  const RmqChatApp({super.key});

  @override
  Widget build(BuildContext context) {
    return MaterialApp(
      title: 'RMQ Chat',
      debugShowCheckedModeBanner: false,
      theme: ThemeData(
        colorScheme: ColorScheme.fromSeed(seedColor: Colors.teal),
        useMaterial3: true,
      ),
      home: const ChatScreen(),
    );
  }
}
