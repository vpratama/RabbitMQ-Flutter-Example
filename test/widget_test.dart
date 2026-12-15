import 'package:flutter_test/flutter_test.dart';

import 'package:rmq_chat/main.dart';

void main() {
  testWidgets('Aplikasi menampilkan layar chat', (WidgetTester tester) async {
    await tester.pumpWidget(const RmqChatApp());
    expect(find.textContaining('RMQ Chat'), findsOneWidget);
    expect(find.text('Hubungkan'), findsOneWidget);
  });
}
