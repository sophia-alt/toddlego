const test = require("node:test");
const assert = require("node:assert/strict");
const { places } = require("../sources/places");
const { validatePlaces } = require("../jobs/placesSync");

test("reviewed destinations have coordinates, provenance and no scheduled times", () => {
    const rows = validatePlaces(places());
    assert.equal(rows.length, 13);
    for (const row of rows) {
        assert.ok(row.city && row.tags.length && row.year);
        assert.ok(!row.startTime && !row.endTime && !row.ageRange);
        if (row.source === "nps") assert.equal(row.sourceUrl, `https://www.nps.gov/${row.id}/index.htm`);
    }
});

test("rejects invalid place imports before venue writes or geocoding", () => {
    const row = places()[0];
    assert.throws(() => validatePlaces([]), /empty/);
    assert.throws(() => validatePlaces([row, row]), /duplicate/);
    assert.throws(() => validatePlaces([{ ...row, venue: { ...row.venue, lat: null } }]), /invalid/);
    assert.throws(() => validatePlaces([{ ...row, sourceUrl: "javascript:alert()" }]), /invalid/);
});
