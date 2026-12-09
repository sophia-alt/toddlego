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
