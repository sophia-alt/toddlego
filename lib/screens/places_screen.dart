import 'package:cloud_firestore/cloud_firestore.dart';
import 'package:material_ui/material_ui.dart';
import 'package:url_launcher/url_launcher.dart';

import '../filters.dart';
import '../weekly_schedule.dart' show distanceMiles;

typedef Place = ({String name, String details, Uri url, double? miles});

/// Small, reviewed directory. No date or assumed program age for a venue.
List<Place> nearbyPlaces(
  Iterable<Map<String, dynamic>> rows,
  ({double lat, double lng})? origin,
  ActivityFilters filters,
) {
  final results = <Place>[];
  for (final row in rows) {
    final outing = row['outing'];
    if (outing is! Map || outing['type'] != 'static') continue;
    if (filters.indoorOnly && outing['indoor'] != true) continue;
    final url = Uri.tryParse('${outing['sourceUrl']}');
    final lat = row['latitude'];
    final lng = row['longitude'];
    if (url == null ||
        url.scheme != 'https' ||
        url.host.isEmpty ||
        lat is! num ||
        lng is! num ||
        row['name'] is! String ||
        outing['tags'] is! List) {
      continue;
    }
    final miles = origin == null
        ? null
        : distanceMiles(origin.lat, origin.lng, lat.toDouble(), lng.toDouble());
    if (miles != null && miles > filters.distance.miles) continue;
    final tags = (outing['tags'] as List).join(' · ');
    results.add((
      name: row['name'] as String,
      details:
          '${outing['city']} · $tags\n${url.host} · ${outing['year']} data',
      url: url,
      miles: miles,
    ));
  }
  results.sort(
    (a, b) => origin == null
        ? a.name.compareTo(b.name)
        : a.miles!.compareTo(b.miles!),
  );
  return results;
}

class PlacesScreen extends StatefulWidget {
  final ({double lat, double lng})? origin;
  final ActivityFilters filters;

  const PlacesScreen({super.key, required this.origin, required this.filters});

  @override
  State<PlacesScreen> createState() => _PlacesScreenState();
}

class _PlacesScreenState extends State<PlacesScreen> {
  late final _places = FirebaseFirestore.instance
      .collection('venues')
      .where('outing.type', isEqualTo: 'static')
      .get()
      .then(
        (snap) => nearbyPlaces(
          snap.docs.map((d) => d.data()),
          widget.origin,
          widget.filters,
        ),
      );

  Future<void> _open(Uri url) async {
    try {
      if (await launchUrl(url, mode: LaunchMode.externalApplication)) return;
    } catch (_) {
      // No browser available.
    }
    if (mounted) {
      ScaffoldMessenger.of(
        context,
      ).showSnackBar(SnackBar(content: Text('Could not open ${url.host}')));
    }
  }

  @override
  Widget build(BuildContext context) {
    final area = widget.origin == null
        ? 'Bay Area'
        : 'Within ${widget.filters.distance.label}';
    return Scaffold(
      appBar: AppBar(title: const Text('Places to visit')),
      body: SafeArea(
        child: FutureBuilder<List<Place>>(
          future: _places,
          builder: (context, snapshot) {
            if (snapshot.hasError) {
              return const Center(child: Text('Could not load places.'));
            }
            if (!snapshot.hasData) {
              return const Center(child: CircularProgressIndicator());
            }
            return ListView(
              padding: const EdgeInsets.all(16),
              children: [
                Text(
                  '$area${widget.filters.indoorOnly ? ' · Indoor' : ''}',
                  style: Theme.of(context).textTheme.titleMedium,
                ),
                const SizedBox(height: 8),
                const Text(
                  'These places have no scheduled time or age filter. '
                  'Check the official site for ages, hours, closures and reservations.',
                ),
                const SizedBox(height: 16),
                if (snapshot.data!.isEmpty)
                  const Text('No places match your area and filters.'),
                for (final place in snapshot.data!)
                  Card(
                    child: ListTile(
                      title: Text(place.name),
                      subtitle: Text(
                        [
                          if (place.miles != null)
                            '${place.miles!.toStringAsFixed(1)} mi',
                          place.details,
                        ].join(' · '),
                      ),
                      trailing: const Icon(Icons.open_in_new),
                      onTap: () => _open(place.url),
                    ),
                  ),
              ],
            );
          },
        ),
      ),
    );
  }
}
