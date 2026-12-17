// Run the real sync with synthetic input in a dedicated emulator project.
process.env.TZ = "America/Los_Angeles";
const assert = require("node:assert/strict");
const fs = require("node:fs");
const path = require("node:path");
assert.match(process.env.FIRESTORE_EMULATOR_HOST || "", /^127\.0\.0\.1:\d+$/);
require("firebase-admin").initializeApp({ projectId: "demo-skyzone-fixture" });
const { db } = require("./utils/helpers");
const { syncPark } = require("./jobs/skyzoneEventsSync");

async function check() {
    const page = fs.readFileSync(path.join(__dirname, "test/fixtures/skyzone-park.html"), "utf8");
    const park = { id: "example", venue: { name: "Sky Zone Example", lat: 37.53, lng: -122 } };
    const sync = html => syncPark(park, { fetchImpl: async () => new Response(html) });
    const now = Date.parse("2026-12-09T08:00:00Z");
    const clock = Date.now;
    Date.now = () => now;
    try {
        const { summary } = await sync(page);
        assert.equal(summary.upserted, 9);
        const query = db.collection("activities").where("startTime", ">=", now / 1000)
            .where("startTime", "<", now / 1000 + 28 * 86400).orderBy("startTime");
        const rows = (await query.get()).docs;
        assert.equal(rows.length, 9);
        assert.equal(rows.filter(d => d.data().type === "recurring").length, 8);
        assert.equal(rows.filter(d => d.data().type === "one_time").length, 1);
        const changed = page.replace('"20261223"', '"20261209","20261223"');
        assert.equal((await sync(changed)).summary.markedCancelled, 1);
        assert.equal((await rows[0].ref.get()).data().cancelled, true);
        await sync(page);
        assert.equal((await rows[0].ref.get()).data().cancelled, false);
        assert.equal((await query.get()).size, 9);
        console.log(summary);
    } finally {
        Date.now = clock;
    }
}
check().catch(err => { console.error(err); process.exitCode = 1; });
