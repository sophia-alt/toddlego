// Offline tests for the Sky Zone adapter (sources/skyzone.js).
// Uses a synthetic park page and a fake fetch; no network, Firestore or paid APIs.
process.env.TZ = "America/Los_Angeles";
process.env.GCLOUD_PROJECT = process.env.GCLOUD_PROJECT || "offline-test";

const test = require("node:test");
const assert = require("node:assert");
const fs = require("fs");
const path = require("path");
const skyzone = require("../sources/skyzone");
const { partition } = require("../utils/sourceSync");

const PAGE = fs.readFileSync(path.join(__dirname, "fixtures", "skyzone-park.html"), "utf8");
// Wednesday 2026-12-09, midnight Pacific
const NOW = Math.floor(Date.parse("2026-12-09T08:00:00Z") / 1000);
const PARK = {
    id: "example",
    crawlDelaySec: 0,
    venue: { name: "Sky Zone Example", address: "1 Example Way, Fremont, CA 94538", lat: 37.53, lng: -122.0 },
};
const sessions = () => skyzone.expandSessions(skyzone.parseParkPage(PAGE), { nowSec: NOW });
const built = () => sessions().map((s) => skyzone.buildActivity(PARK, s, { nowSec: NOW }));

test("reads the timetable block and fails loudly when the page has none", () => {
    const data = skyzone.parseParkPage(PAGE);
    assert.strictEqual(data.events.length, 7);
    assert.throws(() => skyzone.parseParkPage("<html><body>Redesigned</body></html>"), /no timetable/);
});

test("parses 12-hour clock times", () => {
    assert.strictEqual(skyzone.parseClock("8:00am"), "08:00");
    assert.strictEqual(skyzone.parseClock("12:00pm"), "12:00");
    assert.strictEqual(skyzone.parseClock("12:30am"), "00:30");
    assert.strictEqual(skyzone.parseClock("3:30 PM"), "15:30");
    assert.strictEqual(skyzone.parseClock("7pm"), "19:00");
    assert.strictEqual(skyzone.parseClock(""), null);
});

test("keeps only programs for young children, for the next four weeks", () => {
    const titles = new Set(sessions().map((s) => s.title));
    assert.deepStrictEqual([...titles].sort(), ["Little Leapers", "Little Leapers Holiday Party", "Sensory Hours"]);
    // Dec 9 – Jan 5: 4 Wednesdays, 4 Thursdays, 4 Saturdays, and the party; the spring party is later
    assert.strictEqual(sessions().length, 13);
    assert.ok(sessions().every((s) => s.date >= "2026-12-09" && s.date <= "2027-01-05"));
});

test("marks excluded dates, holiday closures and sessions outside holiday hours as off", () => {
    const off = sessions().filter((s) => s.off).map((s) => `${s.title} ${s.date} ${s.off}`).sort();
    assert.deepStrictEqual(off, [
        "Little Leapers 2026-12-19 outside special hours", // the park opens at 10 that day
        "Little Leapers 2026-12-26 excluded",
        "Little Leapers 2026-12-31 closed",
        "Sensory Hours 2026-12-23 excluded",
    ]);
    // The party at 10:00 falls inside the holiday hours
    assert.strictEqual(sessions().find((s) => s.title === "Little Leapers Holiday Party").off, null);
});

test("maps a weekly session to an activity at the park", () => {
    const b = built().find((x) => x.activityId === "skyzone_example_little-leapers_20261210_1000");
    assert.ok(b, "Thursday Dec 10 session");
    const a = b.activity;
    assert.strictEqual(a.startTime, Date.parse("2026-12-10T18:00:00Z") / 1000, "10 AM PST");
    assert.strictEqual(a.endTime, Date.parse("2026-12-10T20:00:00Z") / 1000);
    assert.strictEqual(a.durationMinutes, 120);
    assert.strictEqual(a.durationEstimated, false);
    assert.strictEqual(a.venue, "Sky Zone Example");
    assert.deepStrictEqual(b.venue, PARK.venue);
    assert.strictEqual(a.ageRange, "0-6 years");
    assert.deepStrictEqual(a.age_range, [0, 6]);
    assert.match(a.description, /6 and under/);
    assert.strictEqual(a.sourceUrl, "https://www.skyzone.com/example/programs/little-leapers/");
    assert.strictEqual(a.source, "skyzone");
    assert.strictEqual(a.tenant, "example");
    assert.strictEqual(a.isIndoor, true);
    assert.strictEqual(a.isFree, false);

    const sensory = built().find((x) => x.activityId === "skyzone_example_sensory-hours_20261209_1200").activity;
    assert.strictEqual(sensory.ageRange, "All");
    assert.strictEqual(sensory.age_range, null);
});

test("maps a one-off event with times only in its text, its own description and the park page as link", () => {
    const a = built().find((x) => x.activityId === "skyzone_example_little-leapers-holiday-party_20261219_1000").activity;
    assert.strictEqual(a.startTime, Date.parse("2026-12-19T18:00:00Z") / 1000);
    assert.strictEqual(a.durationMinutes, 90);
    assert.strictEqual(a.description, "Crafts & jumping with Santa");
    assert.strictEqual(a.sourceUrl, "https://www.skyzone.com/example/");
});

test("sorts sessions into activities to store and cancelled IDs", () => {
    const { built: kept, cancelledIds, skipped } = partition(built(), NOW);
    assert.strictEqual(kept.length, 9);
    assert.strictEqual(cancelledIds.length, 4);
    assert.ok(cancelledIds.includes("skyzone_example_sensory-hours_20261223_1200"));
    assert.strictEqual(skipped, 0);
    // IDs are stable per program, date and time, so a re-run updates the same docs
    assert.strictEqual(new Set(kept.map((b) => b.activityId)).size, kept.length);
});

test("drops sessions that already ended today", () => {
    const afternoon = NOW + 15 * 60 * 60; // 3 PM: the noon Sensory Hours have ended
    const results = skyzone.expandSessions(skyzone.parseParkPage(PAGE), { nowSec: afternoon })
        .map((s) => skyzone.buildActivity(PARK, s, { nowSec: afternoon }));
    const { built: kept } = partition(results, afternoon);
    assert.ok(!kept.some((b) => b.activityId === "skyzone_example_sensory-hours_20261209_1200"));
    assert.ok(kept.some((b) => b.activityId === "skyzone_example_sensory-hours_20261216_1200"));
});

test("fetches a park page with the bot's user agent", async () => {
    let request;
    const fetchImpl = async (url, opts) => {
        request = { url, opts };
        return { ok: true, status: 200, text: async () => PAGE };
    };
    const data = await skyzone.fetchPark(PARK, { fetchImpl });
    assert.strictEqual(request.url, "https://www.skyzone.com/example/");
    assert.strictEqual(request.opts.headers["User-Agent"], skyzone.USER_AGENT);
    assert.strictEqual(data.events.length, 7);
    await assert.rejects(
        skyzone.fetchPark(PARK, { fetchImpl: async () => ({ ok: false, status: 503 }) }),
        /HTTP 503/,
    );
});

test("supersedes scraped activities from the park's own pages only", () => {
    assert.strictEqual(skyzone.isSupersededUrl("https://www.skyzone.com/example/programs/glow/", PARK), true);
    assert.strictEqual(skyzone.isSupersededUrl("https://skyzone.com/example/", PARK), true);
    assert.strictEqual(skyzone.isSupersededUrl("https://www.skyzone.com/example-two/", PARK), false);
    assert.strictEqual(skyzone.isSupersededUrl("https://www.skyzone.com/member-night/", PARK), false);
    assert.strictEqual(skyzone.isSupersededUrl("not a url", PARK), false);
});

test("every configured park has a venue with coordinates and a unique id", () => {
    const ids = skyzone.SKYZONE_PARKS.map((p) => p.id);
    assert.strictEqual(new Set(ids).size, ids.length);
    for (const p of skyzone.SKYZONE_PARKS) {
        assert.ok(p.venue.name.startsWith("Sky Zone "), p.id);
        assert.ok(p.venue.lat > 36 && p.venue.lat < 39 && p.venue.lng > -123 && p.venue.lng < -121, p.id);
    }
    assert.deepStrictEqual(skyzone.enabledParks().map((p) => p.id), ["fremont", "concord-ca", "vacaville"]);
});

test("a broken one-off cannot silently become weekly or erase previously stored sessions", () => {
    const entry = sessions()[0].entry;
    for (const date of ["202612xx", "20260230"]) {
        assert.throws(() => skyzone.expandSessions({ events: [{ ...entry, date }] }, { nowSec: NOW }), /invalid program date/);
    }
    for (const time of ["13pm", "0am", "2:67pm"]) assert.equal(skyzone.parseClock(time), null);
});

test("duplicate timetable rows yield one session and exclusions win in either order", () => {
    const original = sessions()[0].entry;
    const excluded = { ...original, exclude: ["20261209"] };
    for (const events of [[original, excluded], [excluded, original]]) {
        const rows = skyzone.expandSessions({ events }, { nowSec: NOW, days: 1 });
        assert.equal(rows.length, 1);
        assert.equal(rows[0].off, "excluded");
    }
});

test("retries a transient gateway error once, never a forbidden page", async () => {
    let calls = 0;
    await skyzone.fetchPark(PARK, { fetchImpl: async () => ++calls === 1 ?
        new Response("", { status: 502 }) : new Response(PAGE) });
    assert.equal(calls, 2);
    calls = 0;
    await assert.rejects(skyzone.fetchPark(PARK, { fetchImpl: async () => {
        calls++;
        return new Response("", { status: 403 });
    } }), /403/);
    assert.equal(calls, 1);
});
