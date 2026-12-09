import 'package:shared_preferences/shared_preferences.dart';

import 'filters.dart';

/// Filters and location choice, kept across app launches. "Indoor only" is not kept: every
/// launch shows indoor and outdoor activities, so an earlier rainy-day choice does not hide
/// park events.
class AppSettings {
  final ActivityFilters filters;

  /// A city picked in Settings, or null to use the device location.
  final String? cityName;

  const AppSettings({this.filters = const ActivityFilters(), this.cityName});

  AppSettings copyWith({
    ActivityFilters? filters,
    String? Function()? cityName,
  }) => AppSettings(
    filters: filters ?? this.filters,
    cityName: cityName != null ? cityName() : this.cityName,
  );
}

/// Usage events for what changed between two settings, e.g.
/// `filter_change {filter: distance, value: twenty}`. The picked city's name
/// is not reported, only whether a city or the device location is used.
List<(String, Map<String, Object>)> settingsChangeEvents(
  AppSettings before,
  AppSettings after,
) {
  final b = before.filters;
  final a = after.filters;
  (String, Map<String, Object>) filter(String name, String value) =>
      ('filter_change', {'filter': name, 'value': value});
  return [
    if (a.timeFrame != b.timeFrame) filter('time_frame', a.timeFrame.name),
    if (a.distance != b.distance) filter('distance', a.distance.name),
    if (a.ageBand != b.ageBand) filter('age', a.ageBand?.name ?? 'any'),
    if (a.indoorOnly != b.indoorOnly)
      filter('indoor_only', a.indoorOnly ? 'on' : 'off'),
    if (after.cityName != before.cityName)
      (
        'location_choice',
        {'choice': after.cityName == null ? 'device' : 'city'},
      ),
  ];
}

class SettingsStore {
  static const _timeFrame = 'filters.timeFrame';
  static const _ageBand = 'filters.ageBand';

  /// Written by earlier versions; removed on the next save.
  static const _indoorOnly = 'filters.indoorOnly';
  static const _distance = 'filters.distance';
  static const _city = 'location.city';

  static Future<AppSettings> load() async {
    final prefs = await SharedPreferences.getInstance();
    T? byName<T extends Enum>(List<T> values, String? name) {
      for (final v in values) {
        if (v.name == name) return v;
      }
      return null;
    }

    return AppSettings(
      filters: ActivityFilters(
        timeFrame:
            byName(TimeFrame.values, prefs.getString(_timeFrame)) ??
            TimeFrame.today,
        ageBand: byName(AgeBand.values, prefs.getString(_ageBand)),
        distance:
            byName(DistanceRange.values, prefs.getString(_distance)) ??
            DistanceRange.ten,
      ),
      cityName: prefs.getString(_city),
    );
  }

  static Future<void> save(AppSettings settings) async {
    final prefs = await SharedPreferences.getInstance();
    final f = settings.filters;
    await prefs.setString(_timeFrame, f.timeFrame.name);
    if (f.ageBand == null) {
      await prefs.remove(_ageBand);
    } else {
      await prefs.setString(_ageBand, f.ageBand!.name);
    }
    await prefs.remove(_indoorOnly);
    await prefs.setString(_distance, f.distance.name);
    if (settings.cityName == null) {
      await prefs.remove(_city);
    } else {
      await prefs.setString(_city, settings.cityName!);
    }
  }
}
