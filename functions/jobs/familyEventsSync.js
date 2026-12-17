const { onSchedule } = require("firebase-functions/v2/scheduler");
const { partition, storeActivities, HORIZON_SEC } = require("../utils/sourceSync");
const { tracked } = require("../utils/sourceHealth");
const { calendars, fetchEvents, buildActivity } = require("../sources/familyCalendars");

async function syncCalendar(site, { dryRun = false, ...options } = {}) {
    const nowSec = Math.floor(Date.now() / 1000);
    const events = await fetchEvents(site, nowSec, nowSec + HORIZON_SEC, options);
    const slots = new Map();
    for (const event of events) {
        const row = buildActivity(site, event, nowSec);
        if (row && !slots.get(row.activityId)?.cancelled) slots.set(row.activityId, row);
    }
    const { built, cancelledIds } = partition([...slots.values()], nowSec);
    const summary = { site: site.id, fetched: events.length, mapped: built.length, cancelled: cancelledIds.length };
    if (dryRun) return { summary, built };
    const stored = await storeActivities({ source: "family", tenant: site.id, nowSec,
        built, cancelledIds, complete: true });
    return { summary: { ...summary, ...stored } };
}

exports.syncCalendar = syncCalendar;
exports.familyEventsSync = onSchedule({ schedule: "0 12 * * *", timeoutSeconds: 600, memory: "256MiB" }, async () => {
    let failures = 0;
    for (const site of calendars) {
        try {
            const result = await tracked("family", site.id, () => syncCalendar(site));
            console.log(JSON.stringify(result.summary));
        } catch (error) {
            failures++;
            console.error(site.id, error.message);
        }
    }
    if (failures === calendars.length) throw new Error("All family calendars failed");
});
