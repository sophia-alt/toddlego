import 'package:material_ui/material_ui.dart';

import '../analytics.dart';
import '../favorites.dart';
import '../theme.dart';

/// Heart that saves or unsaves an activity; filled while it is saved.
class FavoriteButton extends StatelessWidget {
  final String activityId;

  /// Smaller, with less padding, for the home list card.
  final bool compact;

  const FavoriteButton({
    super.key,
    required this.activityId,
    this.compact = false,
  });

  @override
  Widget build(BuildContext context) {
    return ListenableBuilder(
      listenable: Favorites.instance,
      builder: (context, _) {
        final saved = Favorites.instance.contains(activityId);
        return IconButton(
          icon: Icon(
            saved ? Icons.favorite : Icons.favorite_border,
            size: compact ? 24 : 26,
            color: saved ? AppColors.saved : AppColors.textMuted,
          ),
          tooltip: saved ? 'Remove from saved' : 'Save',
          visualDensity: compact ? VisualDensity.compact : null,
          padding: compact ? EdgeInsets.zero : null,
          onPressed: () {
            final nowSaved = Favorites.instance.toggle(activityId);
            Analytics.event(nowSaved ? 'activity_save' : 'activity_unsave');
          },
        );
      },
    );
  }
}
