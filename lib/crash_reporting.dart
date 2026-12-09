import 'package:firebase_crashlytics/firebase_crashlytics.dart';
import 'package:flutter/foundation.dart';

/// Sends crashes and uncaught errors to Firebase Crashlytics.
///
/// Android only: Crashlytics has no web support, and the other platforms are
/// not set up for it. Off in debug builds, so development errors are not
/// reported.
abstract final class CrashReporting {
  static bool get supported =>
      !kIsWeb && defaultTargetPlatform == TargetPlatform.android;

  /// Call after Firebase is initialized and after any other error handlers
  /// are installed: the handlers already in place keep running.
  static Future<void> install() async {
    if (!supported) return;
    final crashlytics = FirebaseCrashlytics.instance;
    await crashlytics.setCrashlyticsCollectionEnabled(!kDebugMode);

    final onFlutterError = FlutterError.onError;
    FlutterError.onError = (details) {
      onFlutterError?.call(details);
      crashlytics.recordFlutterFatalError(details);
    };

    final onError = PlatformDispatcher.instance.onError;
    PlatformDispatcher.instance.onError = (error, stack) {
      final handled = onError?.call(error, stack) ?? false;
      crashlytics.recordError(error, stack, fatal: true);
      return handled;
    };
  }
}
