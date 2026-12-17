# Validation on December 17, 2026

## Baseline and delta

Node 24.22.3. Baseline cc71a08 passed 108 backend tests. Source arrays have 41 enabled tenants across six adapters (8 + 6 + 4 + 16 + 4 + 3), including 19 non-library configurations counting 12 civic calendars. Configured counts alone cannot establish live health. Historical figures of about 2,300 events in the pipeline notes are not a current baseline.

- Scheduled sources remain unchanged. Zero new upcoming activities verified. Live duplicate rate, age-band coverage, next-week availability and current production volume unknown.
- New static directory went from zero to 13 unique venue IDs in a clean Firestore emulator. Six NPS records across San Francisco, Richmond, Martinez and Mill Valley, plus seven existing configured locations. Ten cities total. No duplicate IDs after a second import (0/13). No activity count change.
- NPS tags cover exhibits, walking, wildlife, birdwatching, hands-on activities and crafts. Seven existing places add theme park, museum, nature center and trampoline park labels. Four indoor results. Three places within five miles of central SF. No age suitability assigned to any destination.
- Two network downloads produced identical normalized NPS JSON (SHA-256 e19324a14f3fe52810626bcd43754667a74a0413ec39138ac37e6d7fda678708). Underlying release December 26, 2021. Other venue facts from December 2026 repository configuration. No live venue hours checked.
- Sky Zone **synthetic** December 9 fixture through syncPark and Firestore. 13 slots, 4 off, 9 stored, 3 weekly series. Before the fix only 6 rows linked as recurring. Afterward 8 recurring and 1 one-off. Confirmed cancellation, reinstatement and stable count. No test session counts toward real coverage.
- Backend 114/114. Flutter analysis clean. Flutter 82/82 standard, 83/83 with emulator export. Client mapping tested against actual Firestore query output. No physical phone, live browser links or deployed app tested.
- Zero paid calls, zero additional scheduled jobs. An uncached directory open currently returns 13 documents before local filtering. Monthly dollar impact depends on opens and Firestore pricing. No production billing data used.

## Repeat from repository root

Run a fresh local Firestore emulator (tested with 1.19.8 and Java 21) on loopback port 8787. Use demo projects only. The two check scripts reject non-loopback targets and initialize separate demo project IDs.

```sh
python3 scripts/import_nps_places.py
(cd functions && npm test)
export FIRESTORE_EMULATOR_HOST=127.0.0.1:8787
node functions/check-skyzone.js
node functions/check-places.js > /tmp/places-run.log
tail -1 /tmp/places-run.log > /tmp/places.json
flutter analyze
PLACES_EXPORT=/tmp/places.json flutter test
```

The Python importer uses the standard library, pins the package hash and executes no downloaded code. For a reviewed newer NPS API export use `python3 scripts/import_nps_places.py parks.json YEAR` and inspect the diff. All six selected park codes must be present. The default command regenerates the archived version.
