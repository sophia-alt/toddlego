import 'package:cloud_firestore/cloud_firestore.dart';
import 'package:flutter/foundation.dart';
import 'package:shared_preferences/shared_preferences.dart';

import 'models/activity.dart';

/// Activities the user saved with the heart button. Kept on the device (no
/// account), as activity IDs; widgets listen to it to redraw their hearts.
class Favorites extends ChangeNotifier {
  Favorites._();

  static final Favorites instance = Favorites._();

  static const _key = 'favorites.ids';

  final Set<String> _ids = {};

  Set<String> get ids => Set.unmodifiable(_ids);

  bool contains(String id) => _ids.contains(id);

  /// Reads the saved IDs. Called once at startup, before the first frame.
  Future<void> load() async {
    final prefs = await SharedPreferences.getInstance();
    _ids
      ..clear()
      ..addAll(prefs.getStringList(_key) ?? const []);
    notifyListeners();
  }

  /// Saves or unsaves an activity. Returns whether it is now saved.
  bool toggle(String id) {
    final saved = _ids.add(id);
    if (!saved) _ids.remove(id);
    notifyListeners();
    _persist();
    return saved;
  }

  /// Forgets saved activities that no longer exist: past ones are deleted from
  /// the database a while after they end.
  void keepOnly(Set<String> existing) {
    final before = _ids.length;
    _ids.retainAll(existing);
    if (_ids.length == before) return;
    notifyListeners();
    _persist();
  }

  Future<void> _persist() async {
    final prefs = await SharedPreferences.getInstance();
    await prefs.setStringList(_key, _ids.toList()..sort());
  }
}

/// Firestore allows at most this many values in one `whereIn`.
const int _whereInLimit = 30;

/// The saved activities that still exist, in no particular order.
Future<List<Activity>> fetchActivitiesById(
  FirebaseFirestore db,
  Set<String> ids,
) async {
  final all = ids.toList();
  final snaps = await Future.wait([
    for (var i = 0; i < all.length; i += _whereInLimit)
      db
          .collection('activities')
          .where(
            FieldPath.documentId,
            whereIn: all.sublist(
              i,
              i + _whereInLimit > all.length ? all.length : i + _whereInLimit,
            ),
          )
          .get(),
  ]);
  final activities = <Activity>[];
  for (final snap in snaps) {
    for (final doc in snap.docs) {
      try {
        activities.add(Activity.fromFirestore(doc.data(), doc.id));
      } catch (e) {
        debugPrint('Failed to parse saved activity ${doc.id}: $e');
      }
    }
  }
  return activities;
}
