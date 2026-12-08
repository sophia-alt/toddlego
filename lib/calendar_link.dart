import 'models/activity.dart';

String _two(int n) => n.toString().padLeft(2, '0');

/// "20261214T183000Z"
String _utcStamp(int unixSeconds) {
  final t = DateTime.fromMillisecondsSinceEpoch(
    unixSeconds * 1000,
    isUtc: true,
  );
  return '${t.year}${_two(t.month)}${_two(t.day)}'
      'T${_two(t.hour)}${_two(t.minute)}${_two(t.second)}Z';
}

/// "20261214", the local calendar day.
String _localDay(DateTime t) => '${t.year}${_two(t.month)}${_two(t.day)}';

/// A link that opens Google Calendar's "new event" form filled in with this
/// activity. It works in the Google Calendar app on Android and in a browser,
/// so the same button serves the Android and web versions of the app.
Uri googleCalendarUri(Activity a) {
  final String dates;
  if (a.isAllDay ?? false) {
    // All-day events are whole local days; the end day is exclusive
    final start = DateTime.fromMillisecondsSinceEpoch(a.startTime * 1000);
    final last = a.endTime > a.startTime
        ? DateTime.fromMillisecondsSinceEpoch(a.endTime * 1000)
        : start;
    final end = DateTime(last.year, last.month, last.day + 1);
    dates = '${_localDay(start)}/${_localDay(end)}';
  } else {
    final endSec = a.endTime > a.startTime ? a.endTime : a.startTime + 3600;
    dates = '${_utcStamp(a.startTime)}/${_utcStamp(endSec)}';
  }

  final details = [
    if (a.durationEstimated && !(a.isAllDay ?? false))
      'End time not listed by the organizer; check before you go.',
    if (a.requiresBooking) 'Registration required.',
    if (a.description?.trim().isNotEmpty ?? false) a.description!.trim(),
    if (a.sourceUrl.isNotEmpty) a.sourceUrl,
  ].join('\n\n');

  final location = [
    a.venue,
    if (a.locationDetails?.isNotEmpty ?? false) a.locationDetails!,
  ].join(', ');

  return Uri.https('calendar.google.com', '/calendar/render', {
    'action': 'TEMPLATE',
    'text': a.title,
    'dates': dates,
    'location': location,
    if (details.isNotEmpty) 'details': details,
  });
}
