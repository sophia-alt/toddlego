// Development only. Use an isolated emulator project. Replay the same responses
// without extra provider traffic to verify stable IDs and the app's query shape.
process.env.TZ = "America/Los_Angeles";
const assert = require("node:assert/strict");
const fs = require("node:fs");
assert.match(process.env.FIRESTORE_EMULATOR_HOST || "", /^127\.0\.0\.1:\d+$/);
require("firebase-admin").initializeApp({ projectId: "demo-toddlego-family" });
const { db } = require("./utils/helpers");
const { calendars } = require("./sources/familyCalendars");
const { syncCalendar } = require("./jobs/familyEventsSync");
const { tracked } = require("./utils/sourceHealth");
const { syncPark } = require("./jobs/skyzoneEventsSync");
const { SKYZONE_PARKS } = require("./sources/skyzone");

async function check() {
    const now = Math.floor(Date.now() / 1000);
    const results = [];
    for (const site of calendars) {
        const cache = new Map();
        const fetchImpl = async (url, options) => {
            const response = await fetch(url, options);
            if (response.ok) cache.set(url, await response.clone().text());
            return response;
        };
        try {
            const run = await tracked("family", site.id, () => syncCalendar(site, { fetchImpl }));
            const health = await db.collection("source_health").doc("family__" + site.id).get();
            assert.equal(health.get("lastCount"), run.summary.mapped);
            console.log({ ...run.summary, requests: cache.size });
            const query = db.collection("activities").where("source", "==", "family").where("tenant", "==", site.id);
            const first = await query.get();
            const replay = await syncCalendar(site, { sleep: async () => {}, fetchImpl: async url => {
                assert.ok(cache.has(url));
                return new Response(cache.get(url));
            } });
            const second = await query.get();
            assert.deepEqual(second.docs.map(d => d.id), first.docs.map(d => d.id));
            assert.equal(replay.summary.upserted, run.summary.mapped);
            assert.equal(replay.summary.removed, 0);
            results.push(site.id);
        } catch (error) {
            console.error(site.id, error);
            process.exitCode = 1;
        }
    }
    const snap = await db.collection("activities").where("endTime", ">", now)
        .where("startTime", "<", now + 60 * 86400).get();
    const rows = snap.docs.map(d => ({ id: d.id, ...d.data() }))
        .filter(a => results.includes(a.tenant) && !a.cancelled);
    const keys = new Set();
    const nearby = new Set();
    for (const hash of new Set(rows.map(a => a.geohash))) {
        const prefix = hash.slice(0, 5);
        const local = await db.collection("activities").where("geohash", ">=", prefix)
            .where("geohash", "<=", prefix + "~").where("endTime", ">", now)
            .where("startTime", "<", now + 60 * 86400).orderBy("geohash").get();
        for (const doc of local.docs) nearby.add(doc.id);
    }
    for (const a of rows) {
        assert.ok(a.startTime < a.endTime && a.sourceUrl.startsWith("https://") && a.geohash && a.venueId);
        assert.ok(a.lastVerifiedAt >= now);
        assert.ok(nearby.has(a.id));
        assert.ok((await db.collection("venues").doc(a.venueId).get()).exists);
        if (a.seriesId) assert.ok((await db.collection("series").doc(a.seriesId).get()).exists);
        const key = [a.venueId, a.title, a.startTime].join("|");
        assert.ok(!keys.has(key), key);
        keys.add(key);
    }
    console.log({ total: rows.length, next7: rows.filter(a => a.startTime < now + 7 * 86400).length,
        venues: new Set(rows.map(a => a.venueId)).size, categories: [...new Set(rows.map(a => a.category))],
        recurring: rows.filter(a => a.seriesId).length });
    if (process.env.FAMILY_EXPORT) fs.writeFileSync(process.env.FAMILY_EXPORT, JSON.stringify({ now, rows }));
    if (process.argv.includes("--skyzone")) {
        for (const park of SKYZONE_PARKS) {
            await new Promise(resolve => setTimeout(resolve, park.crawlDelaySec * 1000));
            console.log((await syncPark(park, { dryRun: true })).summary);
        }
    }
}
check().catch(err => { console.error(err); process.exitCode = 1; });
