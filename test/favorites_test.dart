import 'package:flutter_test/flutter_test.dart';
import 'package:shared_preferences/shared_preferences.dart';
import 'package:toddlego/favorites.dart';

void main() {
  final favorites = Favorites.instance;

  test('toggle saves, then unsaves, and tells listeners', () async {
    SharedPreferences.setMockInitialValues({});
    await favorites.load();
    var changes = 0;
    void count() => changes++;
    favorites.addListener(count);

    expect(favorites.toggle('a'), isTrue);
    expect(favorites.contains('a'), isTrue);
    expect(favorites.toggle('a'), isFalse);
    expect(favorites.contains('a'), isFalse);
    expect(changes, 2);

    favorites.removeListener(count);
  });

  test('saved activities are kept across launches', () async {
    SharedPreferences.setMockInitialValues({});
    await favorites.load();
    favorites.toggle('b');
    favorites.toggle('a');
    await pumpEventQueue();

    final prefs = await SharedPreferences.getInstance();
    expect(prefs.getStringList('favorites.ids'), ['a', 'b']);

    // Next launch
    await favorites.load();
    expect(favorites.ids, {'a', 'b'});
  });

  test('keepOnly forgets activities that no longer exist', () async {
    SharedPreferences.setMockInitialValues({
      'favorites.ids': ['a', 'b', 'c'],
    });
    await favorites.load();
    var changes = 0;
    void count() => changes++;
    favorites.addListener(count);

    favorites.keepOnly({'a', 'c', 'z'});
    await pumpEventQueue();
    expect(favorites.ids, {'a', 'c'});
    expect(changes, 1);
    final prefs = await SharedPreferences.getInstance();
    expect(prefs.getStringList('favorites.ids'), ['a', 'c']);

    // Nothing to forget: no write, no redraw
    favorites.keepOnly({'a', 'c'});
    expect(changes, 1);

    favorites.removeListener(count);
  });
}
