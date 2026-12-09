import 'dart:async';

import 'package:firebase_analytics/firebase_analytics.dart';
import 'package:flutter/foundation.dart';

/// Where usage events go. The app talks to [Analytics]; tests replace the sink.
abstract class AnalyticsSink {
  Future<void> event(String name, Map<String, Object> parameters);
  Future<void> screen(String name);
}

/// Anonymous usage events: which filters, screens and actions are used. No
/// event carries a location, a search text or anything the user typed, and
/// the only activity detail sent is which source it came from.
///
/// Until [useFirebase] is called (and in tests) events go nowhere. A failed
/// send is ignored: analytics must never get in the way of the app.
abstract final class Analytics {
  static AnalyticsSink? sink;

  /// Sends events to Firebase Analytics. Debug builds do not report, so
  /// development does not skew the numbers.
  static Future<void> useFirebase() async {
    final analytics = FirebaseAnalytics.instance;
    await analytics.setAnalyticsCollectionEnabled(!kDebugMode);
    // Usage counts only: nothing for advertising or ad personalization
    await analytics.setConsent(
      adStorageConsentGranted: false,
      adUserDataConsentGranted: false,
      adPersonalizationSignalsConsentGranted: false,
    );
    sink = _FirebaseSink(analytics);
  }

  /// [name] is snake_case, at most 40 characters; values are short strings
  /// or numbers (Firebase Analytics limits).
  static void event(String name, [Map<String, Object> parameters = const {}]) {
    _send((s) => s.event(name, parameters));
  }

  /// A screen other than home was opened.
  static void screen(String name) => _send((s) => s.screen(name));

  static void _send(Future<void> Function(AnalyticsSink) send) {
    final s = sink;
    if (s == null) return;
    try {
      unawaited(send(s).catchError((Object _) {}));
    } catch (_) {
      // Ignored, as above
    }
  }
}

class _FirebaseSink implements AnalyticsSink {
  final FirebaseAnalytics _analytics;

  _FirebaseSink(this._analytics);

  @override
  Future<void> event(String name, Map<String, Object> parameters) => _analytics
      .logEvent(name: name, parameters: parameters.isEmpty ? null : parameters);

  @override
  Future<void> screen(String name) =>
      _analytics.logScreenView(screenName: name);
}
