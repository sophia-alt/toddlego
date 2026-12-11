const { onSchedule } = require("firebase-functions/v2/scheduler");
const { partition, storeActivities } = require("../utils/sourceSync");
const skyzone = require("../sources/skyzone");
const { tracked } = require("../utils/sourceHealth");

const TIMEOUT_SECONDS = 300;

/**
 * Syncs one Sky Zone park: upserts the next weeks' sessions of its programs for young children
 * (with venue and weekly series), marks sessions that are off (excluded dates, holiday
 * closures), removes sessions it no longer lists, and removes Gemini-scraped activities it
 * supersedes.
 * @param {Object} park - Entry from skyzone.SKYZONE_PARKS.
 * @param {{dryRun?: boolean, fetchImpl?: Function}} options - dryRun fetches and maps the
 *   sessions but reads/writes nothing in Firestore.
 */
async function syncPark(park, { dryRun = false, fetchImpl } = {}) {
    const nowSec = Math.floor(Date.now() / 1000);
    const data = await skyzone.fetchPark(park, { fetchImpl });
    const sessions = skyzone.expandSessions(data, { nowSec });
    const { built, cancelledIds, skipped } =
        partition(sessions.map((s) => skyzone.buildActivity(park, s, { nowSec })), nowSec);

    const summary = { park: park.id, fetched: sessions.length, complete: true, mapped: built.length, cancelled: cancelledIds.length, skipped };
    if (dryRun) return { summary, built };

    const stored = await storeActivities({
        source: "skyzone",
        tenant: park.id,
        built,
        cancelledIds,
        // The whole timetable is on one page, so every read is complete
        complete: true,
        nowSec,
        isSuperseded: (url) => skyzone.isSupersededUrl(url, park),
    });
    return { summary: { ...summary, ...stored } };
}

/**
 * Sky Zone Events Sync (Daily)
 * Reads each park page's embedded program timetable: one request per park, no LLM and no
 * geocoding (coordinates are in the config). Daily so excluded dates and holiday hours show up
 * quickly.
 */
exports.skyzoneEventsSync = onSchedule(
    {
        schedule: "30 11 * * *", // Every day at 11:30 UTC, after the CivicPlus sync
        timeoutSeconds: TIMEOUT_SECONDS,
        memory: "256MiB",
    },
    async (event) => {
        const parks = skyzone.enabledParks();
        console.log(`🤸 Sky Zone events sync: ${parks.length} parks`);
        let failures = 0;
        for (const [i, park] of parks.entries()) {
            if (i > 0) await new Promise((r) => setTimeout(r, park.crawlDelaySec * 1000));
            try {
                const { summary } = await tracked("skyzone", park.id, () => syncPark(park));
                console.log(`✅ ${JSON.stringify(summary)}`);
            } catch (e) {
                failures++;
                console.error(`❌ ${park.id}: ${e.message}`);
            }
        }
        console.log(`🎉 Sky Zone events sync complete (${failures} parks failed)`);
        if (failures === parks.length) {
            throw new Error("All Sky Zone parks failed"); // surfaces as a failed run
        }
    },
);

exports.syncPark = syncPark;
