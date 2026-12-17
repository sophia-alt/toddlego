const test = require("node:test");
const assert = require("node:assert/strict");
const { calendars, schemaEvents, buildActivity, fetchEvents, months } = require("../sources/familyCalendars");
const { partition } = require("../utils/sourceSync");

const [farm, museum, gardens] = calendars;
const now = Date.parse("2026-12-17T20:00:00Z") / 1000;
const story = {
    "@type": "Event", name: "Cuentos con Ritmo (Stories with Rhythm)",
    url: museum.baseUrl + "/event/story/2027-01-07/",
    startDate: "2027-01-07T10:30:00+00:00", endDate: "2027-01-07T11:00:00+00:00",
};
const tour = {
    ...story, name: "Public Farm Tour", url: farm.baseUrl + "/programs/catalog/tour/",
    location: { name: "Hidden Villa", address: { addressLocality: "Los Altos Hills" } },
    offers: { priceCurrency: "USD", price: "18.00", availability: "https://schema.org/InStock" },
};
const script = data => `<script type="application/ld+json">${JSON.stringify(data)}</script>`;

test("accepts separate Event blocks, arrays and graphs, ignores Course copies", () => {
    assert.deepEqual(schemaEvents(script({ "@graph": [story] }) + script([tour]) +
        script({ "@type": "Course" })), [story, tour]);
    assert.deepEqual(schemaEvents(script(tour)), [tour]);
    assert.throws(() => schemaEvents("<html>bot challenge</html>"), /no Event/);
    assert.throws(() => schemaEvents(script({ "@type": "Event" })), /Incomplete/);
});

test("Sonoma clock is Pacific even for UTC-labelled Thursdays and across DST", () => {
    const { activity: a } = buildActivity(museum, story, now);
    assert.equal(a.startTime, Date.parse("2027-01-07T18:30:00Z") / 1000);
    assert.deepEqual(a.age_range, [1, 5]);
    assert.equal(a.durationMinutes, 30);
    const summer = buildActivity(museum, { ...story,
        startDate: "2027-06-03T10:30:00+00:00", endDate: "2027-06-03T11:00:00+00:00" }, now);
    assert.equal(summer.activity.startTime, Date.parse("2027-06-03T17:30:00Z") / 1000);
    assert.equal(buildActivity(museum, { ...story, name: "Member Mornings" }, now), null);
});

test("tour slots sharing a URL stay separate, unknown ages and costs remain honest", () => {
    const a = buildActivity(farm, tour, now);
    const b = buildActivity(farm, { ...tour, startDate: "2027-01-07T10:00:00-08:00" }, now);
    assert.notEqual(a.activityId, b.activityId);
    assert.equal(a.activity.registrationUrl, tour.url);
    assert.equal(a.activity.cost, "$18 per person");
    assert.equal(a.activity.age_range, null);
    assert.equal(a.weekly, false);
    assert.equal(buildActivity(farm, { ...tour, name: "Archery" }, now), null);
    const drop = buildActivity(farm, { ...tour, name: "Winter Drop In Programs" }, now);
    assert.equal(drop.activity.isFree, false);
    assert.match(drop.activity.cost, /parking/);
});

test("sold-out sessions disappear, cancelled IDs match originals, expired sessions drop", () => {
    const row = buildActivity(farm, tour, now);
    const off = buildActivity(farm, { ...tour, eventStatus: "https://schema.org/EventCancelled" }, now);
    assert.equal(off.activityId, row.activityId);
    assert.equal(off.cancelled, true);
    assert.equal(buildActivity(farm, { ...tour, offers: { availability: "https://schema.org/SoldOut" } }, now), null);
    assert.equal(partition([row], row.activity.endTime + 1).built.length, 0);
});

test("rejects unsafe destinations, location drift and malformed dates", () => {
    assert.throws(() => buildActivity(farm, { ...tour, url: "javascript:alert()" }, now), /origin/);
    assert.throws(() => buildActivity(farm, { ...tour, location: {} }, now), /location/);
    assert.throws(() => buildActivity(museum, { ...story, startDate: "2027-02-30T10:30:00Z" }, now), /time/);
});

test("garden free days follow the announced destination even with a shared venue field", () => {
    const event = { id: 55, title: "Free Day: Conservatory of Flowers", venue: { venue: "SF Botanical Garden" },
        url: gardens.baseUrl + "/event/example/", cost: "Free",
        start_date: "2027-01-05 10:00:00", end_date: "2027-01-05 16:30:00" };
    const row = buildActivity(gardens, event, now);
    assert.equal(row.activity.venue, "Conservatory of Flowers");
    assert.equal(row.activity.isFree, true);
    assert.equal(buildActivity(gardens, { ...event, title: "Yoga" }, now), null);
    assert.equal(buildActivity(gardens, { ...event, cost: "$45" }, now), null);
});

test("calendar pagination avoids query URLs, respects delays and discards overlapping dates", async () => {
    const end = Date.parse("2027-01-15T20:00:00Z") / 1000;
    assert.deepEqual(months(now, end), ["2026-12", "2027-01"]);
    const waits = [];
    const rows = await fetchEvents(museum, now, end, { sleep: ms => waits.push(ms), fetchImpl: async url => {
        assert.ok(!url.includes("?"));
        return new Response(`<time datetime="${url.split("/").at(-2)}"></time>` + script([story]));
    } });
    assert.deepEqual(waits, [15000]);
    assert.deepEqual(rows, [story]);
    await assert.rejects(fetchEvents(museum, now, end, { fetchImpl: async () => new Response(script(story)) }), /month/);
});

test("single delayed retry for transient failure and no retry on access denial", async () => {
    let count = 0;
    const data = await fetchEvents(farm, now, now, { sleep: ms => assert.equal(ms, 3000),
        fetchImpl: async () => ++count === 1 ? new Response("", { status: 502 }) : new Response(script(tour)) });
    assert.deepEqual(data, [tour]);
    count = 0;
    await assert.rejects(fetchEvents(farm, now, now, { fetchImpl: async () => {
        count++;
        return new Response("", { status: 403 });
    } }), /403/);
    assert.equal(count, 1);
});
