import 'dart:convert';
import 'dart:io';

import 'package:flutter_test/flutter_test.dart';
import 'package:toddlego/cities.dart';
import 'package:toddlego/filters.dart';
import 'package:toddlego/geohash.dart';
import 'package:toddlego/models/activity.dart';
import 'package:toddlego/weekly_schedule.dart';

void main() {
  test('overlap with ages 1 to 5 includes both family age filters', () {
    final story = Activity.fromFirestore({
      'title': 'Storytime',
      'venue': 'Museum',
      'age_range': [1, 5],
      'startTime': 1000,
      'endTime': 2800,
      'source': 'family',
    }, 'sample');
    for (final band in AgeBand.values) {
      expect(matchesAge(story, band), isTrue);
    }
  });

  final export = Platform.environment['FAMILY_EXPORT'];
  if (export == null) return;
  test('emulator events reach nearby, time, indoor and age filters', () {
    final data = jsonDecode(File(export).readAsStringSync());
    final rows = (data['rows'] as List).cast<Map<String, dynamic>>();
    final now = DateTime.fromMillisecondsSinceEpoch(data['now'] * 1000);
    final seen = <String>{};
    for (final row in rows) {
      final activity = Activity.fromFirestore(row, row['id']);
      expect(activity.source, 'family');
      expect(activity.cancelled, isFalse);
      expect(activity.endTime, greaterThan(data['now']));
      expect(activity.type, anyOf('one_time', 'recurring'));
      expect(activity.seriesId != null, activity.type == 'recurring');
      expect(activity.sourceUrl, startsWith('https://'));
      expect(
        row['geohash'],
        geohashForLocation(activity.latitude, activity.longitude),
      );
      final city = cityNamed(
        const {
          'hiddenvilla': 'Los Altos',
          'cmosc': 'Santa Rosa',
          'gggp': 'San Francisco',
        }[row['tenant']],
      )!;
      final distance = distanceMiles(
        city.latitude,
        city.longitude,
        activity.latitude,
        activity.longitude,
      );
      expect(distance, lessThan(10));
      final bounds = geohashQueryBounds(
        city.latitude,
        city.longitude,
        16093.44,
      );
      final hash = row['geohash'] as String;
      expect(
        bounds.any(
          (b) => hash.compareTo(b.$1) >= 0 && hash.compareTo(b.$2) <= 0,
        ),
        isTrue,
      );
      final start = DateTime.fromMillisecondsSinceEpoch(
        activity.startTime * 1000,
      );
      final onDay = start.isBefore(now) ? now : start;
      expect(const ActivityFilters().matches(activity, onDay), isTrue);
      expect(
        const ActivityFilters(indoorOnly: true).matches(activity, onDay),
        activity.isIndoor,
      );
      if (activity.ageRangeYears != null) {
        for (final band in AgeBand.values) {
          expect(
            ActivityFilters(ageBand: band).matches(activity, onDay),
            isTrue,
          );
        }
      }
      seen.add(row['tenant']);
    }
    expect(seen, containsAll(['hiddenvilla', 'cmosc', 'gggp']));
  });
}
