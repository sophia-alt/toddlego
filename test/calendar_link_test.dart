import 'package:flutter_test/flutter_test.dart';
import 'package:toddlego/calendar_link.dart';
import 'package:toddlego/models/activity.dart';

Activity activity({
  int? start,
  int? end,
  bool? isAllDay,
  bool durationEstimated = false,
  bool requiresBooking = false,
  String? description,
  String? locationDetails,
  String sourceUrl = 'https://example.org/events/1',
}) => Activity(
  id: 'a1',
  title: 'Baby Bounce & Rhyme',
  venue: 'Dublin Library',
  description: description,
  // 2026-12-14 18:30-19:00 UTC
  startTime: start ?? 1797273000,
  endTime: end ?? 1797274800,
  ageRange: '0-18 months',
  isIndoor: true,
  sourceUrl: sourceUrl,
  isFree: true,
  requiresBooking: requiresBooking,
  latitude: 37.7,
  longitude: -121.9,
  isAllDay: isAllDay,
  durationEstimated: durationEstimated,
  locationDetails: locationDetails,
);

void main() {
  test('timed event: UTC start and end, title, venue and source link', () {
    final uri = googleCalendarUri(
      activity(description: ' Songs and rhymes. ', locationDetails: 'Room B'),
    );
    expect(uri.host, 'calendar.google.com');
    expect(uri.path, '/calendar/render');
    final q = uri.queryParameters;
    expect(q['action'], 'TEMPLATE');
    expect(q['text'], 'Baby Bounce & Rhyme');
    expect(q['dates'], '20261214T183000Z/20261214T190000Z');
    expect(q['location'], 'Dublin Library, Room B');
    expect(q['details'], 'Songs and rhymes.\n\nhttps://example.org/events/1');
    // "&" in the title must not start a new parameter
    expect(uri.toString(), contains('text=Baby+Bounce+%26+Rhyme'));
  });

  test('an estimated end and required registration are called out', () {
    final q = googleCalendarUri(
      activity(durationEstimated: true, requiresBooking: true),
    ).queryParameters;
    expect(
      q['details'],
      'End time not listed by the organizer; check before you go.\n\n'
      'Registration required.\n\n'
      'https://example.org/events/1',
    );
  });

  test('a missing end time becomes one hour', () {
    final q = googleCalendarUri(
      activity(end: 0, durationEstimated: true),
    ).queryParameters;
    expect(q['dates'], '20261214T183000Z/20261214T193000Z');
  });

  test('all-day events use local days, with the end day exclusive', () {
    final start = DateTime(2026, 12, 19);
    int sec(DateTime t) => t.millisecondsSinceEpoch ~/ 1000;

    final oneDay = googleCalendarUri(
      activity(
        start: sec(start),
        end: sec(DateTime(2026, 12, 19, 23, 59)),
        isAllDay: true,
        durationEstimated: true,
      ),
    ).queryParameters;
    expect(oneDay['dates'], '20261219/20261220');
    expect(oneDay['details'], 'https://example.org/events/1');

    final overNewYear = googleCalendarUri(
      activity(
        start: sec(DateTime(2026, 12, 30)),
        end: sec(DateTime(2026, 12, 31, 17)),
        isAllDay: true,
      ),
    ).queryParameters;
    expect(overNewYear['dates'], '20261230/20270101');
  });

  test('no description or link leaves details out', () {
    final q = googleCalendarUri(activity(sourceUrl: '')).queryParameters;
    expect(q.containsKey('details'), isFalse);
  });
}
