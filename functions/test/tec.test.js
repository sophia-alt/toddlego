// Offline tests for The Events Calendar adapter (sources/tec.js).
// Uses synthetic API pages and a fake fetch; no network, Firestore or paid APIs.
process.env.TZ = "America/Los_Angeles";
process.env.GCLOUD_PROJECT = process.env.GCLOUD_PROJECT || "offline-test";

const test = require("node:test");
const assert = require("node:assert");
const fs = require("fs");
const path = require("path");
const tec = require("../sources/tec");

const page = (n) => JSON.parse(fs.readFileSync(path.join(__dirname, "fixtures", `tec-events-page${n}.json`), "utf8"));
const NOW = Math.floor(Date.parse("2026-10-13T00:00:00Z") / 1000);
const SITE = {
    id: "examplepark",
    baseUrl: "https://example-park.org",
    venue: { name: "Example Park", address: "1 Main St, Oakland, CA", lat: 37.8, lng: -122.26 },
    venueType: "park",
    isIndoor: false,
    crawlDelaySec: 10,
    ageRange: "0-8 years",
    ageRangeYears: [0, 8],
    costNote: "Included with park admission",
    category: "Park Program",
};
const allEvents = () => [...page(1).events, ...page(2).events];
const build = (id) => tec.buildActivity(SITE, allEvents().find((e) => e.id === id), { nowSec: NOW });

test("decodes WordPress entities and strips HTML", () => {
    assert.strictEqual(tec.decodeEntities("Paint &#038; Sip"), "Paint & Sip");
    assert.strictEqual(tec.decodeEntities("Earth&#8217;s moon"), "Earth’s moon");
    assert.strictEqual(tec.excerpt("<p>Playing at</p><p>the theater &#8211; 11 a.m.</p>"), "Playing at the theater – 11 a.m.");
});

test("drops opening hours, adult events, and shows for ages 6 and up", () => {
    assert.strictEqual(build(101), null, "park hours");
    assert.strictEqual(build(104), null, "Adults 18+");
    assert.strictEqual(build(105), null, "Ages 6 and up");
    const cls = (cats, title, desc) => tec.classifyEvent(cats, title, SITE, desc).include;
    assert.strictEqual(cls(["Special Hours"], "Halloween General Admission Hours"), false);
    assert.strictEqual(cls(["Special Event"], "CuriOdyssey will be closed for maintenance."), false);
    assert.strictEqual(cls(["Hikes"], "Hike & Sip", "Nature, History, and Stargazing Designed for adults 21 and over."), false);
    assert.strictEqual(cls(["Planetarium"], "Starry Night", "20 min Ages 3 and up"), true);
});

test("maps a puppet show with the site's venue, audience and admission note", () => {
    const { activityId, activity } = build(102);
    assert.strictEqual(activityId, "tec_examplepark_102");
    assert.strictEqual(activity.title, "Puppet Show: The Little Red Hen");
    assert.strictEqual(activity.venue, "Example Park");
    assert.strictEqual(activity.locationDetails, "Storybook Theater");
    assert.strictEqual(activity.startTime, Math.floor(Date.parse("2026-10-14T18:00:00Z") / 1000));
    assert.strictEqual(activity.durationMinutes, 30);
    assert.strictEqual(activity.durationEstimated, false);
    assert.strictEqual(activity.ageRange, "0-8 years");
    assert.strictEqual(activity.isFree, false);
    assert.strictEqual(activity.cost, "Included with park admission");
    assert.strictEqual(activity.isIndoor, false);
    assert.strictEqual(activity.venueType, "park");
    assert.strictEqual(activity.source, "tec");
    assert.strictEqual(activity.sourceUrl, "https://example-park.org/event/puppet-show/2026-10-14/");
});

test("narrower audiences, free events and show lengths", () => {
    const story = build(103).activity;
    assert.strictEqual(story.ageRange, "0-3 years");
    assert.strictEqual(story.isFree, true);
    assert.strictEqual(story.cost, "Free");
    const show = build(106).activity;
    assert.strictEqual(show.ageRange, "All", "\"All ages\" note");
    assert.strictEqual(show.durationMinutes, 16, "16-minute show in a 1-hour slot");
    assert.strictEqual(show.description, "16 minutes All ages Explores the nature of Earth’s moon.");
    assert.strictEqual(tec.showLengthMinutes("(25 min) Ever wondered"), 25);
    assert.strictEqual(tec.showLengthMinutes("Playing at 11 a.m."), null);
});

test("cancelled events are reported so a saved copy can be removed", () => {
    assert.deepStrictEqual(build(107), { activityId: "tec_examplepark_107", activity: null, cancelled: true });
});

test("fetchAllEvents pages through the API with the crawl delay", async () => {
    const urls = [];
    const waits = [];
    const fetchImpl = async (url) => {
        urls.push(url);
        const n = Number(new URL(url).searchParams.get("page"));
        return { ok: true, status: 200, json: async () => page(n) };
    };
    const { events, complete } = await tec.fetchAllEvents(SITE, {
        fromSec: NOW, toSec: NOW + 60 * 86400, fetchImpl, sleep: async (ms) => waits.push(ms),
    });
    assert.strictEqual(events.length, 7);
    assert.strictEqual(complete, true);
    assert.strictEqual(urls.length, 2);
    assert.match(urls[0], /\/wp-json\/tribe\/events\/v1\/events\?start_date=2026-10-13&end_date=2026-12-12&per_page=50&page=1$/);
    assert.deepStrictEqual(waits, [10000], "10 s between pages");
});

test("fetchAllEvents reports an incomplete read at the page cap", async () => {
    const fetchImpl = async () => ({ ok: true, status: 200, json: async () => page(1) });
    const { complete } = await tec.fetchAllEvents(SITE, { fromSec: NOW, toSec: NOW, fetchImpl, sleep: async () => {}, maxPages: 1 });
    assert.strictEqual(complete, false);
});

test("Gemini-scraped activities from the site are superseded", () => {
    assert.strictEqual(tec.isSupersededUrl("https://www.example-park.org/events", SITE), true);
    assert.strictEqual(tec.isSupersededUrl("https://other.org/events", SITE), false);
    assert.strictEqual(tec.isSupersededUrl("not a url", SITE), false);
});

test("disabled sites keep their config but are not synced", () => {
    const ids = tec.enabledSites().map((s) => s.id);
    assert.ok(ids.includes("fairyland"));
    assert.ok(!ids.includes("chabot"), "Chabot blocks Google Cloud requests");
    assert.ok(tec.TEC_SITES.some((s) => s.id === "chabot"));
});

test("sites with includeCategories keep only those categories; exhibition closings and member events are left out", () => {
    const museum = { ...SITE, includeCategories: ["Family"], ageRange: "All", ageRangeYears: null };
    const cls = (cats, title) => tec.classifyEvent(cats, title, museum).include;
    assert.strictEqual(cls(["Ticketed", "Family", "Free", "Live performance"], "Friday Nights at OMCA"), true);
    assert.strictEqual(cls(["Spotlight Sundays", "Ticketed", "Conversation / Lecture"], "Spotlight Sundays: Roadsongs"), false);
    assert.strictEqual(cls(["Family", "Free"], "Closing of Fairyland @ 75: A Legacy of Magic"), false);
    assert.strictEqual(tec.classifyEvent(["Special Event"], "Member Morning", SITE).include, false);
    assert.strictEqual(tec.classifyEvent(["Special Event"], "Sensory Sunday", SITE).include, true);
});

test("a site with a fixed-offset time zone is read in local Pacific time", () => {
    const event = { id: 901, title: "Science Saturday at the EcoCenter", status: "publish", categories: [{ name: "EcoCenter" }],
        start_date: "2026-12-12 10:00:00", end_date: "2026-12-12 13:00:00",
        utc_start_date: "2026-12-12 17:00:00", utc_end_date: "2026-12-12 20:00:00", url: "https://example.org/event/901" };
    const at10 = Date.parse("2026-12-12T18:00:00Z") / 1000; // 10:00 PST
    assert.strictEqual(tec.buildActivity({ ...SITE, localTimes: true }, event, { nowSec: NOW }).activity.startTime, at10);
    assert.strictEqual(tec.buildActivity({ ...SITE, localTimes: true }, event, { nowSec: NOW }).activity.durationMinutes, 180);
    assert.strictEqual(tec.buildActivity(SITE, event, { nowSec: NOW }).activity.startTime, at10 - 3600, "the UTC time is an hour early");
    const closed = { ...event, id: 902, title: "Winter Holidays \u2013 EV Offices Closed" };
    assert.strictEqual(tec.buildActivity(SITE, closed, { nowSec: NOW }), null, "closure notices are not activities");
});

test("fills in a site's notes for an all-day event listed with no description or cost", () => {
    const ncry = tec.TEC_SITES.find((s) => s.id === "ncry");
    // Shaped like the railway's feed: one all-day event per night, no description or cost
    const night = {
        id: 7393,
        title: "Train of Lights",
        description: "",
        excerpt: "",
        url: "https://www.ncry.org/event/train-of-lights-2026-12-11/",
        all_day: true,
        start_date: "2026-12-11 00:00:00",
        end_date: "2026-12-11 23:59:59",
        utc_start_date: "2026-12-11 08:00:00",
        utc_end_date: "2026-12-12 07:59:59",
        cost: "",
        categories: [],
        venue: { venue: "Sunol and Niles" },
        status: "publish",
    };
    const { activityId, activity } = tec.buildActivity(ncry, night, { nowSec: NOW });
    assert.strictEqual(activityId, "tec_ncry_7393");
    assert.strictEqual(activity.isAllDay, true);
    assert.strictEqual(activity.venue, "Niles Canyon Railway (Niles Station)");
    assert.match(activity.description, /Departure times and tickets are on the railway's site/);
    assert.strictEqual(activity.cost, "Tickets required; under 3 free on a lap");
    assert.strictEqual(activity.requiresBooking, true);
    assert.strictEqual(activity.registrationUrl, "https://www.ncry.org/ride/train-of-lights/");
    assert.strictEqual(activity.sourceUrl, night.url);
    assert.strictEqual(activity.ageRange, "All");

    // Another ride on the same site keeps its own text and gets only the site's cost note
    const other = tec.buildActivity(ncry, { ...night, id: 8001, title: "Easter Bunny Train", description: "<p>Ride with the bunny.</p>" }, { nowSec: NOW }).activity;
    assert.strictEqual(other.description, "Ride with the bunny.");
    assert.strictEqual(other.cost, "Tickets required");
    assert.strictEqual(other.requiresBooking, false);
    assert.strictEqual(other.registrationUrl, null);
});
