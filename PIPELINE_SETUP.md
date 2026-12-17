# Event pipeline: where activities come from

Every activity in the app comes from a calendar platform's own structured feed (RSS or JSON) or, for city calendars, from the platform's public calendar pages, read with fixed rules. There is no LLM. Every source's robots.txt and crawl delay are followed, and sites that answer with HTTP 403 are left out. Each platform has one adapter in `functions/sources/`, and one adapter covers every library, city or museum that uses that platform.

## 1. Sources

| Job | Platform | Runs daily (UTC) | Covers |
|---|---|---|---|
| `bibliocommonsRssSync` | BiblioCommons (RSS) | 09:00 | 8 library systems: Alameda County, San Jose, Oakland, Contra Costa, Santa Clara County, Palo Alto, Marin, San Mateo County |
| `tecEventsSync` | The Events Calendar (JSON) | 09:30 | Children's Fairyland, Oakland Museum of California, CuriOdyssey, Environmental Volunteers EcoCenter |
| `libcalEventsSync` | Springshare LibCal (JSON) | 10:00 | 6 libraries: Mountain View, Burlingame, Mill Valley, San Leandro, San Mateo, Larkspur |
| `communicoEventsSync` | Communico (JSON) | 10:30 | Berkeley, Belvedere Tiburon, Solano and Napa libraries |
| `civicplusEventsSync` | CivicPlus (calendar pages) | 11:00 | 16 city and park district calendars (four of them for city libraries: Richmond, San Bruno, San Anselmo, St. Helena) |
| `skyzoneEventsSync` | Sky Zone (timetable JSON in park pages) | 11:30 | Little Leapers and Sensory Hours at Sky Zone Fremont, Concord and Vacaville |
| `familyEventsSync` | Schema.org Event JSON-LD and TEC JSON | 12:00 | Hidden Villa, Children’s Museum of Sonoma County, Gardens of Golden Gate Park (two destinations) |
| `sourceHealthCheck` | — | 13:00 | Emails the team when a source breaks (section 5) |

Each run upserts events for young children in the next 60 days, links weekly sessions into `series`, stamps each event it found with `lastVerifiedAt`, marks stored events the source has cancelled (`cancelled: true`, shown as cancelled in the app until they end), and removes events the source no longer lists. Sky Zone's weekly programs have no dates, so its sessions are generated from the timetable for the next 4 weeks; dates a park marks as off, and holiday closures, are marked cancelled. Only CivicPlus geocodes (new venues, once each), so it is the only job that needs the `GOOGLE_MAPS_API_KEY` secret.

## 2. Rules for adding a source

- Use only a feed the site publishes for the purpose. Read its `robots.txt` first and respect any crawl delay.
- If `robots.txt` disallows crawlers, or the site answers HTTP 403, do not add it and do not work around the block. Ask the organization for a feed instead.
- Every activity links back to its page on the source site.

Sites left out for these reasons: Hayward Public Library (its LibraryMarket site disallows all but named search engines), Livermore Public Library (403), Chabot Space & Science Center (configured in `sources/tec.js` but switched off), and about 20 city websites that return 403 (Mountain View, Sunnyvale, Fremont, San Jose and others).

## 3. Add a library, city or site on a supported platform

Add an entry to the list in the platform's adapter:

| Platform | List | File |
|---|---|---|
| BiblioCommons | `BAY_AREA_TENANTS` | `functions/sources/bibliocommons.js` |
| LibCal | `LIBCAL_LIBRARIES` | `functions/sources/libcal.js` |
| Communico | `COMMUNICO_LIBRARIES` | `functions/sources/communico.js` |
| CivicPlus | `CIVICPLUS_CITIES` | `functions/sources/civicplus.js` |
| The Events Calendar | `TEC_SITES` | `functions/sources/tec.js` |
| Sky Zone | `SKYZONE_PARKS` | `functions/sources/skyzone.js` |
| Family calendars | `calendars` and site-specific program rules | `functions/sources/familyCalendars.js` |

For family calendars use the [emulator validation procedure](docs/data-expansion/VALIDATION.md). Review the [source registry](docs/data-expansion/SOURCE_REGISTRY.md) before publication.

For BiblioCommons, `node discover-bibliocommons-audiences.js <tenant>` prints the audience IDs to paste in.

Then dry-run it. A dry run fetches and maps the events but reads and writes nothing in Firestore:

```bash
cd functions
GCLOUD_PROJECT=toddlego-81c25 TZ=America/Los_Angeles node -e '
const { syncLibrary } = require("./jobs/communicoEventsSync");
const { COMMUNICO_LIBRARIES } = require("./sources/communico");
syncLibrary(COMMUNICO_LIBRARIES[0], { dryRun: true }).then((r) => console.log(r.summary, r.built[0]));
'
```

The other jobs export the same kind of function: `syncTenant` (BiblioCommons), `syncSite` (TEC), `syncLibrary` (LibCal), `syncCity` (CivicPlus) and `syncPark` (Sky Zone).

## 4. Test and deploy

```bash
cd functions
npm install
npm test                           # offline: fixtures only, no network or Firestore
cd ..
firebase deploy --only functions
```

To run a deployed job now instead of waiting for its schedule, use Google Cloud Console → Cloud Scheduler → the job named `firebase-schedule-<job>-us-central1` → Force run. `firebase functions:log --only <job>` shows one summary line per library, site or city.

`node functions/check-results.js` prints activity counts by source site (needs a service account key at `scripts/service-account-key.json`).

## 5. Monitoring: get an email when a source breaks

Every run of every library, site or city is recorded in Firestore **source_health** (one doc each, e.g. `libcal__sanleandro`): last run, last success, events kept, error, and how many runs in a row failed or came back empty.

`sourceHealthCheck` emails the team inbox (subject starts `[ToddleGo][Pipeline]`) when:

- a source has not run for 36 hours (for example, its scheduler job is paused),
- a source failed 2 runs in a row, or returned no events 2 runs in a row,
- the number of activities starting in the next 7 days is zero or less than half its usual level.

Each problem is emailed once when it starts and once when it recovers, not every day. The rules and thresholds are in `functions/utils/sourceHealth.js`. It sends through the same Gmail account as feedback, so it needs the `FEEDBACK_GMAIL_APP_PASSWORD` secret and nothing else.

The check is itself a scheduled job: if it is paused or fails, no email is sent.

## 6. History

Until December 2026 four more jobs read web pages and search results with Gemini (`dailyLibraryScraper`, `cityCalendarScraper`, `serperDevFetchAndFilterEvents`, `rssFeedParser`). They were removed because they supplied 69 of about 2,300 upcoming activities, and the two sites behind 56 of those disallow crawlers. Their Firestore collections (`url_registry`, `city_calendars`, `rss_feeds`, `config_cities`) are no longer read and can be deleted. See `docs/architecture-review-2026-10.md` for the reasoning behind the move to platform adapters.

## Permanent destinations

The development-only [places import](docs/data-expansion/VALIDATION.md) adds an optional
`outing` field to reviewed venues. **Places to visit** queries this directory on demand.
No destination gets a scheduled time, recurrence or event verification timestamp.
Run the import in the emulator before testing the directory. There is no scheduled
refresh or production seed in this change.
