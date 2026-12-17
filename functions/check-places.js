// Exercise the real write path twice and the same indexed query as the mobile client.
const assert = require("node:assert/strict");
assert.match(process.env.FIRESTORE_EMULATOR_HOST || "", /^127\.0\.0\.1:\d+$/);
require("firebase-admin").initializeApp({ projectId: "demo-toddlego" });
const { db } = require("./utils/helpers");
const { syncPlaces } = require("./jobs/placesSync");
const { places } = require("./sources/places");

async function check() {
    const query = db.collection("venues").where("outing.type", "==", "static");
    const activities = db.collection("activities");
    const before = await activities.get();
    await syncPlaces();
    const first = await query.get();
    await syncPlaces();
    const second = await query.get();
    assert.deepEqual(second.docs.map(d => d.id), first.docs.map(d => d.id));
    assert.equal(second.size, places().length);
    assert.equal((await activities.get()).size, before.size);
    const data = second.docs.map(d => d.data());
    for (const { venue, ...item } of places()) {
        const row = data.find(d => d.name === venue.name);
        assert.equal(row.latitude, venue.lat);
        assert.equal(row.longitude, venue.lng);
        assert.deepEqual(row.outing, { type: "static", ...item });
        assert.ok(row.geohash && !row.startTime);
    }
    console.log(JSON.stringify(data.map(({ name, latitude, longitude, outing }) =>
        ({ name, latitude, longitude, outing }))));
}
check().catch(err => { console.error(err); process.exitCode = 1; });
