import 'dart:convert';
import 'dart:io';

import 'package:flutter_test/flutter_test.dart';
import 'package:toddlego/filters.dart';
import 'package:toddlego/screens/places_screen.dart';

void main() {
  const origin = (lat: 37.7749, lng: -122.4194);
  const filters = ActivityFilters(
    distance: DistanceRange.five,
    ageBand: AgeBand.zeroToTwo,
  );
  final parks = jsonDecode(
    File('functions/sources/nps.json').readAsStringSync(),
  );
  final rows = [
    for (final p in parks['places'])
      <String, dynamic>{
        'name': p['name'],
        'latitude': p['lat'],
        'longitude': p['lng'],
        'outing': {
          ...p as Map,
          'type': 'static',
          'year': parks['year'],
          'indoor': false,
        },
      },
  ];
  test(
    'SF radius keeps three destinations, nearest first, regardless of date',
    () {
      final results = nearbyPlaces(rows, origin, filters);
      expect(results.length, 3);
      expect(results.first.name, startsWith('San Francisco Maritime'));
      expect(results.last.miles, lessThan(5));
      expect(results.first.details, contains('${parks['year']} data'));
      expect(nearbyPlaces(rows, null, filters).length, 6);
      expect(
        nearbyPlaces(rows, origin, filters.copyWith(indoorOnly: true)),
        isEmpty,
      );
    },
  );
  test('ignores ordinary venues and unsafe links', () {
    expect(
      nearbyPlaces(
        [
          {},
          {
            ...rows.first,
            'outing': {
              ...rows.first['outing'] as Map,
              'sourceUrl': 'javascript:void(0)',
            },
          },
        ],
        null,
        filters,
      ),
      isEmpty,
    );
  });
  final export = Platform.environment['PLACES_EXPORT'];
  if (export != null) {
    test('emulator venue documents are discoverable in the app', () {
      final data = (jsonDecode(File(export).readAsStringSync()) as List)
          .cast<Map<String, dynamic>>();
      expect(nearbyPlaces(data, null, filters).length, 13);
      expect(
        nearbyPlaces(data, null, filters.copyWith(indoorOnly: true)).length,
        4,
      );
      expect(nearbyPlaces(data, origin, filters).length, 3);
    });
  }
}
