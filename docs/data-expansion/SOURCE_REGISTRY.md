# Source registry

## Requested HTTPS access by purpose

Dec 17 2026. Cloud CONNECT denied before origin. These are candidates, not verified feeds. Check robots, delays, calendar subscriptions, terms and commercial reuse before enabling. Stop on origin 403. No credentials or paid lookups requested. Keep package manager preset and storage.googleapis.com (Flutter, emulator).

- Existing embedded timetable and exceptions — www.skyzone.com
- Preschool play, science and museum calendars (look for TEC categories and timed sessions) — www.cdm.org, bayareadiscoverymuseum.org, www.bayareadiscoverymuseum.org, www.habitot.org, www.cmosc.org, www.lawrencehallofscience.org
- Zoo and farm family programs — happyhollow.org, www.happyhollow.org, www.sfzoo.org, www.oaklandzoo.org, www.paloaltozoo.org, www.hiddenvilla.org
- Nature walks and garden programs (check minimum age and trailhead) — www.parksconservancy.org, www.openspace.org, www.ebparks.org, www.nps.gov, filoli.org, www.filoli.org, gggp.org
- Public datasets for playgrounds and recreation — data.sfgov.org, data.cityofberkeley.info
- Recreation classes, seasonal and community events — sfrecpark.org, www.sfrecpark.org, www.smcgov.org, www.sanjoseca.gov, www.cityofpaloalto.org, www.sanjose.org. SF already has CivicPlus coverage. Respect historical San Jose block, only seek a separately sanctioned feed.

For all blocked candidates, inventory, price, auth, license, reliability, freshness and incremental counts remain unknown.

## Evidence and decisions

| Source | Practical finding | Use and outstanding risk |
|---|---|---|
| [National Park Service via nationalparks-v1 2.0.5](https://pypi.org/project/nationalparks-v1/2.0.5/) | Retrieved the published wheel from files.pythonhosted.org via pypi.org. Six Bay Area records with physical cities and activity tags. No key or paid call. | Fixed 2021 snapshot, low maintenance but stale. Retain factual fields and official links only. MIT package notice in NPS-LICENSE.txt. No images, endorsements, tours, hours, prices or age promises. Recheck current conditions before release. |
| NPS current parks and events | developer.nps.gov would require separate network access and API key. A current authorized parks JSON export can replace the snapshot. | Review current API conditions and quotas first. Require exact start and meeting location for timed ranger programs. |
| Other packaged data | PyPI nationalparksdata 0.1.1 targets attendance. national-parks-agglomerate 0.1.0 describes an API client. npm searches for farmers markets, museums and state parks yielded no validated current Bay Area schedules. | No imports. Avoid installing unreviewed wrappers or relying on stale opening times. |
| Sky Zone | d66b505 enabled Fremont, Concord and Vacaville. San Jose, Cambrian, San Carlos, Brentwood, Vallejo and Sacramento had no eligible sessions. Proxy denied a fresh check even outside sandbox. | Existing daily 28-day timetable, no new paid work. Leave six disabled. Confirm Little Leapers / Sensory Hours directly before expansion. Check reuse terms before broader redistribution. |
| TEC | Fairyland, OMCA, CuriOdyssey and EcoCenter configured. Chabot disabled due to cloud 403. | Reuse four configured venues. No new calendar reads. Prefer an authorized feed for Chabot. |
| CivicPlus | 1b776b2 records disallowed iCalendar path and 10s delay. Classic and modern public pages used instead. | Keep page adapter. Paid geocoding remains outside this work. Avoid new city endpoints previously returning 403. |
| Libraries | 8 BiblioCommons, 6 LibCal, 4 Communico and 4 CivicPlus library tenants. Hayward library robots restriction and Livermore 403 documented in PIPELINE_SETUP.md. | Preserve current feeds. Request permitted exports for excluded libraries. Hayward recreation is separate. |
| Aggregators | functions/index.js records discontinued Eventbrite public search and retired Google Places discovery. 0a4b746 removed low-yield Gemini scrapers. | Do not restore paid discovery. Prefer first-party subscriptions with cancellation signals. |

Additional exploratory robots checks that did not reach origin included www.sfbaywildlife.info, www.jscm.info, www.sonomacountyparks.org, www.sonomabg.org and www.sfbotanicalgarden.org. Defer these until publisher identity and incremental coverage are clearer.
