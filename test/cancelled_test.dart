import 'package:flutter_test/flutter_test.dart';
import 'package:material_ui/material_ui.dart';
import 'package:shared_preferences/shared_preferences.dart';
import 'package:toddlego/favorites.dart';
import 'package:toddlego/filters.dart';
import 'package:toddlego/models/activity.dart';
import 'package:toddlego/screens/activity_detail_screen.dart';
import 'package:toddlego/widgets/activity_card.dart';

// A Tuesday morning; times below are local.
final now = DateTime(2026, 12, 15, 9, 0);
int sec(DateTime t) => t.millisecondsSinceEpoch ~/ 1000;

Activity activity({
  DateTime? start,
  bool cancelled = false,
  DateTime? checked,
  bool? allDay,
}) {
  final s = start ?? DateTime(2026, 12, 15, 9, 30);
  return Activity(
    id: 'a',
    title: 'Toddler Storytime',
    venue: 'Dublin Library',
    startTime: sec(s),
    endTime: sec(s.add(const Duration(minutes: 30))),
    ageRange: 'All',
    isIndoor: true,
    isAllDay: allDay,
    sourceUrl: 'https://example.org/e/1',
    isFree: true,
    requiresBooking: false,
    latitude: 37.7,
    longitude: -121.9,
    cancelled: cancelled,
    lastVerifiedAt: checked == null ? null : sec(checked),
  );
}

void main() {
  test('reads cancelled and lastVerifiedAt from Firestore', () {
    final base = {
      'title': 'Storytime',
      'venue': 'Library',
      'startTime': 1797273000,
      'endTime': 1797274800,
    };
    final old = Activity.fromFirestore(base, 'a');
    expect(old.cancelled, isFalse);
    expect(old.lastVerifiedAt, isNull);

    final a = Activity.fromFirestore({
      ...base,
      'cancelled': true,
      'lastVerifiedAt': 1797200000,
    }, 'a');
    expect(a.cancelled, isTrue);
    expect(a.lastVerifiedAt, 1797200000);

    // A reinstated activity has cancelled: false, cancelledAt: null
    final back = Activity.fromFirestore({
      ...base,
      'cancelled': false,
      'cancelledAt': null,
    }, 'a');
    expect(back.cancelled, isFalse);
  });

  test('a cancelled activity is tagged Cancelled whenever it was due', () {
    const cancelledStatus = (state: TimeState.cancelled, label: 'Cancelled');
    expect(timeStatus(activity(cancelled: true), now), cancelledStatus);
    expect(
      timeStatus(
        activity(cancelled: true, start: DateTime(2026, 12, 18, 10)),
        now,
      ),
      cancelledStatus,
      reason: 'days away: normally no tag',
    );
    expect(
      timeStatus(activity(cancelled: true, allDay: true), now),
      cancelledStatus,
    );
  });

  test('no drive advice for a cancelled activity', () {
    // 40 min away from a 9:30 start at 9:00: normally "you'd arrive late"
    expect(tripStatus(activity(), now, driveMinutes: 40), isNotNull);
    expect(
      tripStatus(activity(cancelled: true), now, driveMinutes: 40),
      isNull,
    );
  });

  test('cancelled and ended activities sort below live ones', () {
    expect(isOverOrCancelled(activity(), now), isFalse);
    expect(isOverOrCancelled(activity(cancelled: true), now), isTrue);
    expect(
      isOverOrCancelled(activity(start: DateTime(2026, 12, 15, 8)), now),
      isTrue,
    );
  });

  test('last checked is worded by calendar day', () {
    String? checked(DateTime? at) =>
        formatLastChecked(activity(checked: at), now);
    expect(checked(null), isNull);
    expect(
      checked(DateTime(2026, 12, 15, 2)),
      "Checked with the organizer's calendar today",
    );
    expect(
      checked(DateTime(2026, 12, 14, 23, 30)),
      "Checked with the organizer's calendar yesterday",
    );
    expect(
      checked(DateTime(2026, 12, 12, 2)),
      "Checked with the organizer's calendar 3 days ago",
    );
  });

  group('screens', () {
    setUp(() async {
      SharedPreferences.setMockInitialValues({});
      await Favorites.instance.load();
    });

    testWidgets('card: Cancelled tag, no walk-in badge', (tester) async {
      Future<void> show(Activity a) => tester.pumpWidget(
        MaterialApp(
          home: Scaffold(
            body: SingleChildScrollView(
              child: ActivityCard(
                activity: a,
                distanceMiles: 2,
                now: DateTime.now(),
                onTap: () {},
              ),
            ),
          ),
        ),
      );
      final soon = DateTime.now().add(const Duration(hours: 3));

      await show(activity(start: soon));
      expect(find.text('Cancelled'), findsNothing);
      expect(find.text('Walk in'), findsOneWidget);

      await show(activity(start: soon, cancelled: true));
      expect(find.text('Cancelled'), findsOneWidget);
      expect(find.text('Walk in'), findsNothing);
    });

    testWidgets('detail: says it is cancelled and offers no calendar button', (
      tester,
    ) async {
      tester.view.physicalSize = const Size(412, 2400);
      tester.view.devicePixelRatio = 1;
      addTearDown(tester.view.reset);
      final soon = DateTime.now().add(const Duration(hours: 3));

      await tester.pumpWidget(
        MaterialApp(
          home: ActivityDetailScreen(
            activity: activity(start: soon, checked: DateTime.now()),
          ),
        ),
      );
      expect(find.text('Add to Google Calendar'), findsOneWidget);
      expect(find.textContaining('cancelled this session'), findsNothing);
      expect(
        find.text("Checked with the organizer's calendar today"),
        findsOneWidget,
      );

      await tester.pumpWidget(
        MaterialApp(
          home: ActivityDetailScreen(
            key: UniqueKey(),
            activity: activity(start: soon, cancelled: true),
          ),
        ),
      );
      expect(find.text('Cancelled'), findsOneWidget);
      expect(
        find.text('The organizer cancelled this session.'),
        findsOneWidget,
      );
      expect(find.text('Add to Google Calendar'), findsNothing);
      expect(find.text('View official event page'), findsOneWidget);
      expect(find.textContaining('Checked with'), findsNothing);
    });
  });
}
