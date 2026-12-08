import 'package:material_ui/material_ui.dart';
import 'package:flutter_test/flutter_test.dart';
import 'package:shared_preferences/shared_preferences.dart';
import 'package:toddlego/favorites.dart';
import 'package:toddlego/models/activity.dart';
import 'package:toddlego/screens/saved_screen.dart';
import 'package:toddlego/widgets/activity_card.dart';

Activity activity(String id, String title, DateTime start) => Activity(
  id: id,
  title: title,
  venue: 'Dublin Library',
  startTime: start.millisecondsSinceEpoch ~/ 1000,
  endTime: start.millisecondsSinceEpoch ~/ 1000 + 1800,
  ageRange: 'All',
  isIndoor: true,
  sourceUrl: 'https://example.org',
  isFree: true,
  requiresBooking: false,
  latitude: 37.7,
  longitude: -121.9,
);

void main() {
  final favorites = Favorites.instance;
  final tomorrow = DateTime.now().add(const Duration(days: 1));
  final storytime = activity('s', 'Toddler Storytime', tomorrow);
  final music = activity(
    'm',
    'Music & Movement',
    tomorrow.add(const Duration(days: 2)),
  );
  final yesterday = activity(
    'y',
    'Craft Hour',
    DateTime.now().subtract(const Duration(days: 1)),
  );

  Future<void> start(List<String> saved) async {
    SharedPreferences.setMockInitialValues({'favorites.ids': saved});
    await favorites.load();
  }

  testWidgets('the heart on a card saves and unsaves the activity', (
    tester,
  ) async {
    await start([]);
    await tester.pumpWidget(
      MaterialApp(
        home: Scaffold(
          body: ActivityCard(
            activity: storytime,
            distanceMiles: 2,
            now: DateTime.now(),
            onTap: () {},
          ),
        ),
      ),
    );
    expect(find.byIcon(Icons.favorite_border), findsOneWidget);

    await tester.tap(find.byTooltip('Save'));
    await tester.pump();
    expect(favorites.contains('s'), isTrue);
    expect(find.byIcon(Icons.favorite), findsOneWidget);

    await tester.tap(find.byTooltip('Remove from saved'));
    await tester.pump();
    expect(favorites.contains('s'), isFalse);
    expect(find.byIcon(Icons.favorite_border), findsOneWidget);
  });

  testWidgets('a card fits a 360dp phone with the heart', (tester) async {
    await start([]);
    tester.view.physicalSize = const Size(360, 800);
    tester.view.devicePixelRatio = 1;
    addTearDown(tester.view.reset);
    await tester.pumpWidget(
      MaterialApp(
        home: Scaffold(
          body: SingleChildScrollView(
            child: ActivityCard(
              activity: activity(
                'long',
                'Bilingual Storytime (English & Spanish) for Babies and Toddlers',
                tomorrow,
              ),
              distanceMiles: 12,
              now: DateTime.now(),
              onTap: () {},
            ),
          ),
        ),
      ),
    );
    expect(tester.takeException(), isNull); // no overflow
  });

  testWidgets(
    'saved screen lists saved activities, soonest first, ended last',
    (tester) async {
      await start(['m', 's', 'y']);
      Set<String>? asked;
      await tester.pumpWidget(
        MaterialApp(
          home: SavedScreen(
            distanceTo: (_) => null,
            loadActivities: (ids) async {
              asked = ids;
              return [music, yesterday, storytime];
            },
          ),
        ),
      );
      await tester.pumpAndSettle();
      expect(asked, {'m', 's', 'y'});

      final titles = ['Toddler Storytime', 'Music & Movement', 'Craft Hour'];
      final tops = [for (final t in titles) tester.getTopLeft(find.text(t)).dy];
      expect(tops, orderedEquals([...tops]..sort()));
    },
  );

  testWidgets('unsaving on the saved screen removes the card', (tester) async {
    await start(['m', 's']);
    await tester.pumpWidget(
      MaterialApp(
        home: SavedScreen(
          distanceTo: (_) => null,
          loadActivities: (ids) async => [music, storytime],
        ),
      ),
    );
    await tester.pumpAndSettle();

    await tester.tap(find.byTooltip('Remove from saved').first);
    await tester.pumpAndSettle();
    expect(find.text('Toddler Storytime'), findsNothing);
    expect(find.text('Music & Movement'), findsOneWidget);
    expect(favorites.ids, {'m'});

    await tester.tap(find.byTooltip('Remove from saved'));
    await tester.pumpAndSettle();
    expect(find.textContaining('Nothing saved yet'), findsOneWidget);
  });

  testWidgets('saved activities that no longer exist are forgotten', (
    tester,
  ) async {
    await start(['gone', 's']);
    await tester.pumpWidget(
      MaterialApp(
        home: SavedScreen(
          distanceTo: (_) => null,
          loadActivities: (ids) async => [storytime],
        ),
      ),
    );
    await tester.pumpAndSettle();
    expect(find.text('Toddler Storytime'), findsOneWidget);
    expect(favorites.ids, {'s'});
  });

  testWidgets('nothing saved: says so without asking the database', (
    tester,
  ) async {
    await start([]);
    var asked = false;
    await tester.pumpWidget(
      MaterialApp(
        home: SavedScreen(
          distanceTo: (_) => null,
          loadActivities: (ids) async {
            asked = true;
            return [];
          },
        ),
      ),
    );
    await tester.pumpAndSettle();
    expect(find.textContaining('Nothing saved yet'), findsOneWidget);
    expect(asked, isFalse);
  });

  testWidgets('a failed load offers a retry and keeps what was saved', (
    tester,
  ) async {
    await start(['s']);
    var calls = 0;
    await tester.pumpWidget(
      MaterialApp(
        home: SavedScreen(
          distanceTo: (_) => null,
          loadActivities: (ids) async {
            if (calls++ == 0) throw Exception('offline');
            return [storytime];
          },
        ),
      ),
    );
    await tester.pumpAndSettle();
    expect(find.textContaining('Could not load'), findsOneWidget);
    expect(favorites.ids, {'s'});

    await tester.tap(find.text('Retry'));
    await tester.pumpAndSettle();
    expect(find.text('Toddler Storytime'), findsOneWidget);
  });
}
