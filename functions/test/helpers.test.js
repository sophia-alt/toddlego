// Offline unit tests for utils/helpers.js. Run with: npm test
// Nothing here touches Firestore or any paid API.
process.env.TZ = "America/Los_Angeles"; // same as index.js, before any Date is created
process.env.GCLOUD_PROJECT = process.env.GCLOUD_PROJECT || "offline-test";

const test = require("node:test");
const assert = require("node:assert");
const { toDateKey, parseDate } = require("../utils/helpers");

test("date keys use Pacific time", () => {
    // 2026-10-14T06:30Z is 23:30 on Oct 13 in California
    const d = new Date("2026-10-14T06:30:00Z");
    assert.strictEqual(toDateKey(d), "2026-10-13");
});

test("parseDate keeps date-only strings on the same calendar day", () => {
    const d = parseDate("2026-10-12");
    assert.deepStrictEqual([d.getFullYear(), d.getMonth() + 1, d.getDate(), d.getHours()], [2026, 10, 12, 12]);
    assert.strictEqual(parseDate("TBD"), null);
});

test("sessionDuration keeps a listed end time and flags estimates", () => {
    const { sessionDuration } = require("../utils/duration");
    const start = Math.floor(new Date("2026-10-14T10:30:00").getTime() / 1000);
    assert.deepStrictEqual(sessionDuration("Baby Bounce", start, start + 20 * 60),
        { endTime: start + 20 * 60, durationMinutes: 20, durationEstimated: false });
    assert.deepStrictEqual(sessionDuration("Toddler Storytime", start, null),
        { endTime: start + 30 * 60, durationMinutes: 30, durationEstimated: true });
    assert.strictEqual(sessionDuration("Music & Movement", start, null).durationMinutes, 45);
    assert.strictEqual(sessionDuration("Lego Club", start, NaN).durationMinutes, 60);
    assert.ok(sessionDuration("Lego Club", start, start).durationEstimated, "end not after start");
});
