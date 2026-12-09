import 'package:flutter_test/flutter_test.dart';
import 'package:material_ui/material_ui.dart';
import 'package:shared_preferences/shared_preferences.dart';
import 'package:toddlego/analytics.dart';
import 'package:toddlego/favorites.dart';
import 'package:toddlego/filters.dart';
import 'package:toddlego/models/activity.dart';
import 'package:toddlego/screens/activity_detail_screen.dart';
import 'package:toddlego/settings_store.dart';
import 'package:toddlego/widgets/favorite_button.dart';

/// Keeps what the app reported, as "name {params}" lines.
class RecordingSink implements AnalyticsSink {
  final sent = <String>[];

  @override
  Future<void> event(String name, Map<String, Object> parameters) async =>
      sent.add(parameters.isEmpty ? name : '$name $parameters');

  @override
  Future<void> screen(String name) async => sent.add('screen $name');
}

class FailingSink implements AnalyticsSink {
  @override
  Future<void> event(String name, Map<String, Object> parameters) =>
      Future.error(StateError('offline'));

  @override
  Future<void> screen(String name) => throw StateError('not ready');
}

Activity activity({String? source}) => Activity(
  id: 'a',
  title: 'Toddler Storytime',
  venue: 'Dublin Library',
  startTime: DateTime.now().millisecondsSinceEpoch ~/ 1000 + 7200,
  endTime: DateTime.now().millisecondsSinceEpoch ~/ 1000 + 9000,
  ageRange: 'All',
  isIndoor: true,
  sourceUrl: 'https://example.org/e/1',
  isFree: true,
  requiresBooking: false,
  latitude: 37.7,
  longitude: -121.9,
  source: source,
);

void main() {
  late RecordingSink sink;
  setUp(() => Analytics.sink = sink = RecordingSink());
  tearDown(() => Analytics.sink = null);

  test('without a sink, events go nowhere and nothing fails', () {
    Analytics.sink = null;
    Analytics.event('activity_save');
    Analytics.screen('saved');
  });

  test('a sink that fails never reaches the app', () async {
    Analytics.sink = FailingSink();
    Analytics.event('activity_save'); // fails later, as a Future
    Analytics.screen('saved'); // fails right away
    await pumpEventQueue();
  });

  test('reads the source from Firestore', () {
    final a = Activity.fromFirestore({
      'title': 'Storytime',
      'venue': 'Library',
      'startTime': 1797273000,
      'endTime': 1797274800,
      'source': 'libcal',
    }, 'a');
    expect(a.source, 'libcal');
  });

  group('settings changes', () {
    const start = AppSettings();

    List<String> events(AppSettings after, [AppSettings before = start]) => [
      for (final (name, parameters) in settingsChangeEvents(before, after))
        '$name $parameters',
    ];

    test('nothing changed: no events', () {
      expect(events(const AppSettings()), isEmpty);
    });

    test('each changed filter is one event', () {
      expect(
        events(
          start.copyWith(
            filters: start.filters.copyWith(
              timeFrame: TimeFrame.thisWeek,
              distance: DistanceRange.values.last,
            ),
          ),
        ),
        [
          'filter_change {filter: time_frame, value: thisWeek}',
          'filter_change {filter: distance, value: ${DistanceRange.values.last.name}}',
        ],
      );
      final withAge = start.copyWith(
        filters: start.filters.copyWith(ageBand: () => AgeBand.values.first),
      );
      expect(events(withAge), [
        'filter_change {filter: age, value: ${AgeBand.values.first.name}}',
      ]);
      expect(
        events(
          withAge.copyWith(
            filters: withAge.filters.copyWith(ageBand: () => null),
          ),
          withAge,
        ),
        ['filter_change {filter: age, value: any}'],
      );
      expect(
        events(
          start.copyWith(filters: start.filters.copyWith(indoorOnly: true)),
        ),
        ['filter_change {filter: indoor_only, value: on}'],
      );
    });

    test('picking a city reports the choice, not the city', () {
      final inCity = start.copyWith(cityName: () => 'Dublin');
      expect(events(inCity), ['location_choice {choice: city}']);
      expect(events(start, inCity), ['location_choice {choice: device}']);
      expect(events(inCity).join(), isNot(contains('Dublin')));
    });
  });

  group('screens', () {
    setUp(() async {
      SharedPreferences.setMockInitialValues({});
      await Favorites.instance.load();
    });

    testWidgets('the heart reports save and unsave, without the activity', (
      tester,
    ) async {
      await tester.pumpWidget(
        const MaterialApp(
          home: Scaffold(body: FavoriteButton(activityId: 'secret-id')),
        ),
      );
      await tester.tap(find.byType(FavoriteButton));
      await tester.pump();
      await tester.tap(find.byType(FavoriteButton));
      await tester.pump();
      expect(sink.sent, ['activity_save', 'activity_unsave']);
    });

    testWidgets('opening an activity reports the list and its source', (
      tester,
    ) async {
      tester.view.physicalSize = const Size(412, 2400);
      tester.view.devicePixelRatio = 1;
      addTearDown(tester.view.reset);
      await tester.pumpWidget(
        MaterialApp(
          home: Builder(
            builder: (context) => TextButton(
              onPressed: () => openActivity(
                context,
                activity(source: 'bibliocommons'),
                from: 'home',
              ),
              child: const Text('open'),
            ),
          ),
        ),
      );
      await tester.tap(find.text('open'));
      await tester.pumpAndSettle();
      expect(find.text('Toddler Storytime'), findsOneWidget);
      expect(sink.sent, ['activity_open {from: home, source: bibliocommons}']);
    });
  });
}
