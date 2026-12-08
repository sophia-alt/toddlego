import 'package:cloud_firestore/cloud_firestore.dart';
import 'package:material_ui/material_ui.dart';

import '../favorites.dart';
import '../models/activity.dart';
import '../theme.dart';
import '../widgets/activity_card.dart';
import 'activity_detail_screen.dart';

/// The activities the user saved with the heart, soonest first.
class SavedScreen extends StatefulWidget {
  /// Distance to an activity from where the home screen measures, if known.
  final double? Function(Activity) distanceTo;

  /// Loads the saved activities that still exist. Replaced in tests.
  final Future<List<Activity>> Function(Set<String> ids)? loadActivities;

  const SavedScreen({super.key, required this.distanceTo, this.loadActivities});

  @override
  State<SavedScreen> createState() => _SavedScreenState();
}

class _SavedScreenState extends State<SavedScreen> {
  late Future<List<Activity>> _future = _load();

  Future<List<Activity>> _load() async {
    final ids = Favorites.instance.ids;
    if (ids.isEmpty) return const [];
    final load =
        widget.loadActivities ??
        (ids) => fetchActivitiesById(FirebaseFirestore.instance, ids);
    final activities = await load(ids);
    // Saved activities that are gone from the database have ended
    Favorites.instance.keepOnly({for (final a in activities) a.id});
    return activities;
  }

  Widget _message(String text, {Widget? action}) => Center(
    child: Padding(
      padding: const EdgeInsets.all(32),
      child: Column(
        mainAxisSize: MainAxisSize.min,
        children: [
          Text(
            text,
            textAlign: TextAlign.center,
            style: const TextStyle(
              fontSize: 16,
              height: 1.5,
              color: AppColors.textSecondary,
            ),
          ),
          if (action != null) ...[const SizedBox(height: 16), action],
        ],
      ),
    ),
  );

  @override
  Widget build(BuildContext context) {
    return Scaffold(
      appBar: AppBar(title: const Text('Saved')),
      body: FutureBuilder<List<Activity>>(
        future: _future,
        builder: (context, snapshot) {
          if (snapshot.hasError) {
            return _message(
              'Could not load your saved activities.\n${snapshot.error}',
              action: OutlinedButton.icon(
                onPressed: () => setState(() {
                  _future = _load();
                }),
                icon: const Icon(Icons.refresh),
                label: const Text('Retry'),
              ),
            );
          }
          if (!snapshot.hasData) {
            return const Center(child: CircularProgressIndicator());
          }
          // Redrawn when a heart is tapped, so an unsaved activity leaves the list
          return ListenableBuilder(
            listenable: Favorites.instance,
            builder: (context, _) {
              final now = DateTime.now();
              final nowSec = now.millisecondsSinceEpoch ~/ 1000;
              final items =
                  snapshot.data!
                      .where((a) => Favorites.instance.contains(a.id))
                      .toList()
                    ..sort((x, y) {
                      final xEnded = x.endTime <= nowSec;
                      final yEnded = y.endTime <= nowSec;
                      if (xEnded != yEnded) return xEnded ? 1 : -1;
                      return x.startTime.compareTo(y.startTime);
                    });
              if (items.isEmpty) {
                return _message(
                  'Nothing saved yet.\nTap the heart on an activity to keep it here.',
                );
              }
              return ListView.builder(
                padding: const EdgeInsets.fromLTRB(20, 20, 20, 32),
                itemCount: items.length,
                itemBuilder: (context, i) {
                  final a = items[i];
                  final distance = widget.distanceTo(a);
                  return ActivityCard(
                    activity: a,
                    distanceMiles: distance,
                    now: now,
                    onTap: () => Navigator.push(
                      context,
                      MaterialPageRoute(
                        builder: (_) => ActivityDetailScreen(
                          activity: a,
                          distanceMiles: distance,
                        ),
                      ),
                    ),
                  );
                },
              );
            },
          );
        },
      ),
    );
  }
}
