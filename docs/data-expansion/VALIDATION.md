# Validation on December 17, 2026

## Original baseline and static directory

Node 24.22.3. Baseline cc71a08 passed 108 backend tests. Source arrays have 41 enabled tenants across six adapters (8 + 6 + 4 + 16 + 4 + 3), including 19 non-library configurations counting 12 civic calendars. Configured counts alone cannot establish live health. Historical figures of about 2,300 events in the pipeline notes are not a current baseline.

- The first stage added no scheduled events. See the live follow-up below. Production volume and overlap remain unknown.
- New static directory went from zero to 13 unique venue IDs in a clean Firestore emulator. Six NPS records across San Francisco, Richmond, Martinez and Mill Valley, plus seven existing configured locations. Ten cities total. No duplicate IDs after a second import (0/13). No activity count change.
- NPS tags cover exhibits, walking, wildlife, birdwatching, hands-on activities and crafts. Seven existing places add theme park, museum, nature center and trampoline park labels. Four indoor results. Three places within five miles of central SF. No age suitability assigned to any destination.
- Two network downloads produced identical normalized NPS JSON (SHA-256 e19324a14f3fe52810626bcd43754667a74a0413ec39138ac37e6d7fda678708). Underlying release December 26, 2021. Other venue facts from December 2026 repository configuration. No live venue hours checked.
- Sky Zone **synthetic** December 9 fixture through syncPark and Firestore. 13 slots, 4 off, 9 stored, 3 weekly series. Before the fix only 6 rows linked as recurring. Afterward 8 recurring and 1 one-off. Confirmed cancellation, reinstatement and stable count. No test session counts toward real coverage.
- First-stage backend 114/114. Flutter analysis clean. Flutter 82/82 standard, 83/83 with emulator export. Client mapping tested against actual Firestore query output. No physical phone, live browser links or deployed app tested.
- Directory only — zero paid calls, zero additional scheduled jobs. An uncached directory open currently returns 13 documents before local filtering. Monthly dollar impact depends on opens and Firestore pricing. No production billing data used.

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

## Live follow-up · December 17, 2026

Two separate live runs started 22:55:22 and 22:59:05 UTC. Each used five successful calendar requests. Both returned the same 37 stored IDs. Each run also replayed cached responses without network traffic. No duplicate venue/title/start keys (0/37), missing coordinates or unexpected removals. Production was never queried. The increment measures new-source coverage in an isolated database. It cannot establish uniqueness against all production sources.

| Source | Feed entries¹ | In 60 days | Next 7 days | Distinct titles | Venues | Successful requests |
|---|---:|---:|---:|---:|---:|---:|
| Hidden Villa | 51 | 19 | 13 | 3 | 1 | 1 |
| Children's Museum of Sonoma County | 61 | 16 | 2 | 2 | 1 | 3 |
| Gardens of Golden Gate Park | 22 | 2 | 0 | 2 | 2 | 1 |
| Total | 134 | 37 | 15 | 7 | 4 | 5 |

¹ After removing adjacent-month spillover, before program and time filtering. Dates run Dec 19 to Feb 15. 16 starts within 14 days. Configured tenants increased from 41 to 44 and non-library tenants from 19 to 22. Three new publishers verified in development. No deployed source count inferred.

- 16 recurring events in three series and 21 individually dated sessions. Four categories — storytime, farm program, farm tour and garden free day. 14 Spanish storytimes explicitly ages 1–5, overlapping both app bands. Two pre-K sessions without numeric ages, ten all-age events and 11 tours with no confirmed age range.
- Real Sky Zone dry runs on all nine sites returned 19 Fremont, 12 Concord and seven Vacaville eligible sessions, one cancellation and one elapsed session. Six disabled parks returned zero. Excluded these 38 existing-source sessions from all expansion totals.
- Firestore emulator verified upserts, source health counts, venue and series references, geohash/time queries and stable replay. Firebase Admin logged a metadata lookup 403 warning in Cloud. Local Firestore operations succeeded. No real cancellation was observed for the new sources. Synthetic tests cover cancellation, sold-out sessions, malformed input, expired events, pacing and retries.
- 122/122 Node tests. Flutter analysis clean. 84/84 Flutter tests with FAMILY_EXPORT, including decoding the actual emulator rows, distance and geohash bounds from Los Altos, Santa Rosa and San Francisco, date filters, indoor-only and age overlap. No device or production verification.
- No paid calls. At the second run's volume one daily scheduled invocation would fetch five calendar pages, upsert 37 activities, three series and three health documents plus venue resolution. No recurring charges incurred here. Future counts, Firebase pricing and multi-day reliability are unmeasured.

### Reproduce the live checks

Use the local emulator above with Node 24. Node's proxy option is needed in Cloud. Verify publisher permissions first. Omit `--skyzone` to skip the separate nine-park dry run.

```sh
export FIRESTORE_EMULATOR_HOST=127.0.0.1:8787
export FAMILY_EXPORT=/tmp/toddlego-family.json
node --use-env-proxy functions/check-family.js --skyzone
(cd functions && npm test)
flutter analyze
flutter test
```

The check uses demo-toddlego-family and never calls a production database. Exported rows reflect current results. Dates and counts will change. The optional Flutter integration test expects a nonempty sample from each publisher.
