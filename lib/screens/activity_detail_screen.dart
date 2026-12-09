import 'package:cloud_firestore/cloud_firestore.dart';
import 'package:material_ui/material_ui.dart';
import 'package:url_launcher/url_launcher.dart';

import '../analytics.dart';
import '../calendar_link.dart';
import '../feedback.dart';
import '../filters.dart';
import '../models/activity.dart';
import '../theme.dart';
import '../widgets/components.dart';
import '../widgets/favorite_button.dart';
import 'feedback_screen.dart';

/// Opens an activity's detail screen. [from] is the list it was opened from
/// ("home", "saved"), for usage events.
void openActivity(
  BuildContext context,
  Activity activity, {
  double? distanceMiles,
  required String from,
}) {
  Analytics.event('activity_open', {
    'from': from,
    'source': activity.source ?? 'unknown',
  });
  Navigator.push(
    context,
    MaterialPageRoute(
      builder: (_) => ActivityDetailScreen(
        activity: activity,
        distanceMiles: distanceMiles,
      ),
    ),
  );
}

class ActivityDetailScreen extends StatelessWidget {
  final Activity activity;
  final double? distanceMiles;

  const ActivityDetailScreen({
    super.key,
    required this.activity,
    this.distanceMiles,
  });

  /// Opens a link outside the app. [action] names it in usage events
  /// ("open_map", "calendar_add", "open_source_page").
  Future<void> _open(BuildContext context, Uri uri, String action) async {
    Analytics.event(action, {'source': activity.source ?? 'unknown'});
    final ok = await launchUrl(uri, mode: LaunchMode.externalApplication);
    if (!ok && context.mounted) {
      ScaffoldMessenger.of(
        context,
      ).showSnackBar(const SnackBar(content: Text('Could not open the link.')));
    }
  }

  @override
  Widget build(BuildContext context) {
    final a = activity;
    final ages = formatAge(a);
    final now = DateTime.now();
    final status = timeStatus(a, now);
    final lastChecked = formatLastChecked(a, now);
    final trip = tripStatus(
      a,
      now,
      driveMinutes: distanceMiles == null ? null : driveMinutes(distanceMiles!),
    );
    final mapsUri = Uri.https('www.google.com', '/maps/search/', {
      'api': '1',
      'query': '${a.latitude},${a.longitude}',
    });
    final sourceUri = Uri.tryParse(a.sourceUrl);
    final hasSource =
        sourceUri != null && sourceUri.hasScheme && sourceUri.host.isNotEmpty;

    return Scaffold(
      appBar: AppBar(
        actions: [
          FavoriteButton(activityId: a.id),
          IconButton(
            icon: const Icon(Icons.feedback_outlined),
            tooltip: 'Report a problem with this activity',
            onPressed: () => openFeedback(
              context,
              category: FeedbackCategory.eventInfo,
              screenContext: {
                'screen': 'activity_detail',
                'activity': {
                  'id': a.id,
                  'title': a.title,
                  'venue': a.venue,
                  'venueId': a.venueId,
                  'seriesId': a.seriesId,
                  'start': DateTime.fromMillisecondsSinceEpoch(
                    a.startTime * 1000,
                  ).toIso8601String(),
                  'durationMinutes': a.durationMinutes,
                  'durationEstimated': a.durationEstimated,
                  'sourceUrl': a.sourceUrl,
                },
                'distanceMiles': distanceMiles == null
                    ? null
                    : double.parse(distanceMiles!.toStringAsFixed(1)),
              },
            ),
          ),
        ],
      ),
      body: ListView(
        padding: EdgeInsets.zero,
        children: [
          ActivityArt.banner(activity: a),
          Padding(
            padding: const EdgeInsets.fromLTRB(24, 28, 24, 32),
            child: Column(
              crossAxisAlignment: CrossAxisAlignment.start,
              children: [
                if (status != null) ...[
                  TimeStatusTag(status: status),
                  const SizedBox(height: 10),
                ],
                Text(
                  a.title,
                  style: const TextStyle(
                    fontSize: 30,
                    fontWeight: FontWeight.w500,
                  ),
                ),
                const SizedBox(height: 8),
                Text(
                  a.venue,
                  style: const TextStyle(
                    fontSize: 18,
                    color: AppColors.textSecondary,
                  ),
                ),
                if (a.locationDetails?.isNotEmpty ?? false) ...[
                  const SizedBox(height: 4),
                  Text(
                    a.locationDetails!,
                    style: const TextStyle(
                      fontSize: 16,
                      color: AppColors.textSecondary,
                    ),
                  ),
                ],
                if (a.venueId != null)
                  _VenueAddress(
                    venueId: a.venueId!,
                    onTap: () => _open(context, mapsUri, 'open_map'),
                  ),
                const SizedBox(height: 16),
                Text(
                  formatWhen(a, now),
                  style: TextStyle(
                    fontSize: 19,
                    decoration: a.cancelled ? TextDecoration.lineThrough : null,
                  ),
                ),
                if (a.cancelled) ...[
                  const SizedBox(height: 12),
                  const Text(
                    'The organizer cancelled this session.',
                    style: TextStyle(fontSize: 17, color: AppColors.warnText),
                  ),
                ],
                if (trip != null) ...[
                  const SizedBox(height: 12),
                  TripStatusBadge(status: trip),
                ],
                const SizedBox(height: 24),
                const Divider(color: AppColors.surfaceMuted, height: 1),
                const SizedBox(height: 16),
                if (formatDuration(a) != null)
                  _Row(
                    '⏱',
                    a.durationEstimated
                        ? 'About ${formatMinutes(a.durationMinutes)} · end time '
                              'not listed, check before you go'
                        : 'Lasts ${formatMinutes(a.durationMinutes)}',
                  ),
                _Row(
                  '👶',
                  ages == 'All ages'
                      ? 'Suitable for all ages'
                      : 'Suitable for ages $ages',
                ),
                _Row(
                  a.isIndoor ? '🏠' : '🌳',
                  a.isIndoor ? 'Indoor' : 'Outdoor',
                ),
                if (distanceMiles != null)
                  _Row('📍', '${driveMinutes(distanceMiles!)} min drive'),
                if (a.cost != null)
                  _Row(a.isFree ? '💵' : '🎟️', a.cost!)
                else if (a.isFree)
                  const _Row('💵', 'Free'),
                if (a.requiresBooking)
                  const _Row('📝', 'Registration required'),
                if (a.description != null &&
                    a.description!.trim().isNotEmpty) ...[
                  const SizedBox(height: 16),
                  Text(
                    a.description!.trim(),
                    style: const TextStyle(
                      fontSize: 17,
                      height: 1.6,
                      color: AppColors.textSecondary,
                    ),
                  ),
                ],
                const SizedBox(height: 24),
                const Divider(color: AppColors.surfaceMuted, height: 1),
                const SizedBox(height: 32),
                SizedBox(
                  width: double.infinity,
                  height: 56,
                  child: FilledButton(
                    style: FilledButton.styleFrom(
                      backgroundColor: AppColors.primary,
                      shape: RoundedRectangleBorder(
                        borderRadius: BorderRadius.circular(16),
                      ),
                    ),
                    onPressed: () => _open(context, mapsUri, 'open_map'),
                    child: const Text(
                      'Open in Google Maps',
                      style: TextStyle(fontSize: 18),
                    ),
                  ),
                ),
                // Nothing to plan for once it is over or called off
                if (status?.state != TimeState.ended && !a.cancelled) ...[
                  const SizedBox(height: 14),
                  _SecondaryButton(
                    label: 'Add to Google Calendar',
                    onPressed: () =>
                        _open(context, googleCalendarUri(a), 'calendar_add'),
                  ),
                ],
                if (hasSource) ...[
                  const SizedBox(height: 14),
                  _SecondaryButton(
                    label: 'View official event page',
                    onPressed: () =>
                        _open(context, sourceUri, 'open_source_page'),
                  ),
                ],
                if (lastChecked != null) ...[
                  const SizedBox(height: 20),
                  Center(
                    child: Text(
                      lastChecked,
                      textAlign: TextAlign.center,
                      style: const TextStyle(
                        fontSize: 14,
                        color: AppColors.textMuted,
                      ),
                    ),
                  ),
                ],
              ],
            ),
          ),
        ],
      ),
    );
  }
}

/// Street address from the activity's `venues` doc; tapping it opens the map.
/// Shows nothing while loading or when the venue has no address.
class _VenueAddress extends StatefulWidget {
  final String venueId;
  final VoidCallback onTap;

  const _VenueAddress({required this.venueId, required this.onTap});

  @override
  State<_VenueAddress> createState() => _VenueAddressState();
}

class _VenueAddressState extends State<_VenueAddress> {
  // Fetched once, not on every rebuild
  late final Future<String?> _address = FirebaseFirestore.instance
      .collection('venues')
      .doc(widget.venueId)
      .get()
      .then((doc) => (doc.data()?['address'] as String?)?.trim());

  @override
  Widget build(BuildContext context) {
    return FutureBuilder<String?>(
      future: _address,
      builder: (context, snapshot) {
        final address = snapshot.data;
        if (address == null || address.isEmpty) return const SizedBox.shrink();
        return Padding(
          padding: const EdgeInsets.only(top: 6),
          child: InkWell(
            onTap: widget.onTap,
            borderRadius: BorderRadius.circular(8),
            child: Text(
              address,
              style: const TextStyle(
                fontSize: 16,
                color: AppColors.primary,
                decoration: TextDecoration.underline,
                decorationColor: AppColors.primary,
              ),
            ),
          ),
        );
      },
    );
  }
}

class _SecondaryButton extends StatelessWidget {
  final String label;
  final VoidCallback onPressed;

  const _SecondaryButton({required this.label, required this.onPressed});

  @override
  Widget build(BuildContext context) {
    return SizedBox(
      width: double.infinity,
      height: 56,
      child: OutlinedButton(
        style: OutlinedButton.styleFrom(
          foregroundColor: AppColors.text,
          side: const BorderSide(color: AppColors.border, width: 1.5),
          shape: RoundedRectangleBorder(
            borderRadius: BorderRadius.circular(16),
          ),
        ),
        onPressed: onPressed,
        child: Text(label, style: const TextStyle(fontSize: 18)),
      ),
    );
  }
}

class _Row extends StatelessWidget {
  final String emoji;
  final String text;

  const _Row(this.emoji, this.text);

  @override
  Widget build(BuildContext context) {
    return Padding(
      padding: const EdgeInsets.symmetric(vertical: 10),
      child: Row(
        children: [
          Text(emoji, style: const TextStyle(fontSize: 20)),
          const SizedBox(width: 14),
          Expanded(child: Text(text, style: const TextStyle(fontSize: 18))),
        ],
      ),
    );
  }
}
