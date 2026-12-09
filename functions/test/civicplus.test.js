// Offline tests for the CivicPlus adapter (sources/civicplus.js) and the iCalendar parser
// (utils/ical.js). Synthetic events and pages and a fake fetch; no network, Firestore or paid
// APIs.
process.env.TZ = "America/Los_Angeles";
process.env.GCLOUD_PROJECT = process.env.GCLOUD_PROJECT || "offline-test";

const test = require("node:test");
const assert = require("node:assert");
const fs = require("fs");
const path = require("path");
const civicplus = require("../sources/civicplus");
const { parseEvents, parseDate } = require("../utils/ical");

const FEED = fs.readFileSync(path.join(__dirname, "fixtures", "civicplus-calendar.ics"), "utf8");
const NOW = Math.floor(Date.parse("2026-10-13T00:00:00Z") / 1000);
const CITY = {
    id: "examplecity",
    name: "City of Hayward",
    town: "Hayward",
    baseUrl: "https://www.example-city.gov",
    categories: { 31: "Special Events" },
    familyCategories: [],
    crawlDelaySec: 0,
};
const events = () => parseEvents(FEED).map((e) => ({ ...e, category: "Special Events", categoryId: 31 }));
const build = (uid) => civicplus.buildActivity(CITY, events().find((e) => e.uid === String(uid)), { nowSec: NOW });

test("parses folded lines, escaped text, Pacific local times and all-day dates", () => {
    const all = parseEvents(FEED);
    assert.strictEqual(all.length, 11, "the time zone's DTSTART/RRULE are not events");
    const preK = all.find((e) => e.uid === "501");
    assert.strictEqual(preK.summary, "Pre-K: Pumpkins, Ghosts & Giggles");
    assert.strictEqual(preK.location, "Kenneth C. Aitken Senior & Community Center > Room 2 - 17800 Redwood Road  Castro Valley CA 94546");
    assert.strictEqual(preK.start, Date.parse("2026-10-23T17:00:00Z") / 1000, "10 AM PDT");
    assert.strictEqual(preK.allDay, false);
    const festival = all.find((e) => e.uid === "507");
    assert.strictEqual(festival.allDay, true);
    assert.strictEqual(festival.start, Date.parse("2026-11-27T08:00:00Z") / 1000, "midnight PST");
    assert.strictEqual(parseDate("20261023T170000Z").sec, Date.parse("2026-10-23T17:00:00Z") / 1000);
    assert.ok(Number.isNaN(parseDate("soon").sec));
});

test("keeps events for young children and families, by title", () => {
    const cls = (t) => civicplus.classifyEvent(t);
    assert.deepStrictEqual(cls("Pre-K: Gratitude Gathering"), { include: true, ageRange: "3-5 years", ageRangeYears: [3, 5] });
    assert.strictEqual(cls("Serramonte Baby Bounce Storytime").ageRange, "0-3 years");
    assert.strictEqual(cls("Westlake Family Storytime").ageRange, "0-5 years");
    assert.strictEqual(cls("Elf Workshop (1-9 Yrs)").ageRange, "1-9 years");
    for (const t of ["Trunk or Treat", "Crawl-O-Ween", "Kids' Indoor Play Space", "Mobile Rec at Rochambeau Playground",
        "Photos with Santa at Magical Bridge", "Napa Dia de los Muertos", "Family Night: Halloween Bash"]) {
        assert.deepStrictEqual(cls(t), { include: true, ageRange: "All", ageRangeYears: null }, t);
    }
});

test("leaves out meetings, grown-up and older-child programs, and untagged events", () => {
    for (const t of ["Regular City Council Meeting", "Parks & Recreation Commission", "Halloween Movie Night at the Senior Center",
        "Holiday Adult 50+ Social Dance", "Tricks F'or Teens: Halloween Costume Workshop", "Boos and Brews on B Street",
        "Halloween Improv Night at the Village Theatre", "Parents' Night Out-LEGO STEM", "Kids Night Out",
        "Volunteer at the Randall Family Halloween Event", "Adaptive Halloween Dance", "Teen Adaptive Hangout Wednesdays, Grades 6-12",
        "Ages 6-12 Soccer Clinic", "Chess and Mahjong", "Christmas Day", "Howl-O-Ween - Dog Costume Contest and Party",
        "Golden Age Matinee"]) {
        assert.strictEqual(civicplus.classifyEvent(t).include, false, t);
    }
});

test("family categories keep untagged community events, but not grown-up, older-child or pet ones", () => {
    const fam = (t) => civicplus.classifyEvent(t, { familyCategory: true });
    assert.deepStrictEqual(fam("H.A.R.D. Holiday Lights: Meek Mansion"), { include: true, ageRange: "All", ageRangeYears: null });
    assert.strictEqual(fam("Pre-K: Gratitude Gathering").ageRange, "3-5 years", "a stated age still wins");
    assert.strictEqual(civicplus.classifyEvent("H.A.R.D. Holiday Lights: Meek Mansion").include, false, "other categories need a family word");
    for (const t of ["Volunteers in Parks -- Memorial Park", "Parents' Night Out-LEGO STEM", "Beneficial Bats - For Adult Nature Lovers",
        "Golden Age Matinee", "Howl-O-Ween - Dog Costume Contest and Party", "Board of Directors Meeting"]) {
        assert.strictEqual(fam(t).include, false, t);
    }
});

test("maps a Pre-K event with its venue, room and event page", () => {
    const { activityId, activity, venue } = build(501);
    assert.strictEqual(activityId, "civicplus_examplecity_501");
    assert.strictEqual(activity.title, "Pre-K: Pumpkins, Ghosts & Giggles");
    assert.strictEqual(activity.venue, "Kenneth C. Aitken Senior & Community Center, Castro Valley");
    assert.strictEqual(activity.locationDetails, "Room 2");
    assert.strictEqual(activity.durationMinutes, 60);
    assert.strictEqual(activity.durationEstimated, false);
    assert.strictEqual(activity.ageRange, "3-5 years");
    assert.strictEqual(activity.isIndoor, true);
    assert.strictEqual(activity.venueType, "community_center");
    assert.strictEqual(activity.isFree, false, "city calendars list no prices");
    assert.strictEqual(activity.description, null, "the description is only the page URL");
    assert.strictEqual(activity.sourceUrl, "https://www.example-city.gov/Calendar.aspx?EID=501");
    assert.strictEqual(activity.source, "civicplus");
    assert.strictEqual(activity.tenant, "examplecity");
    assert.deepStrictEqual(activity.tags, ["Special Events"]);
    assert.deepStrictEqual(venue, {
        name: "Kenneth C. Aitken Senior & Community Center, Castro Valley",
        geocodeQuery: "Kenneth C. Aitken Senior & Community Center, 17800 Redwood Road Castro Valley CA 94546",
    });
});

test("venue names carry their city, so places in different cities stay apart", () => {
    assert.strictEqual(build(502).activity.venue, "Kennedy Park, Hayward");
    assert.strictEqual(build(502).activity.isIndoor, false);
    assert.strictEqual(build(502).activity.venueType, "park");
    assert.strictEqual(build(505).activity.venue, "Serramonte Main Library, Daly City");
    assert.strictEqual(build(505).activity.venueType, "library");
    // A room inside a park building is indoors
    assert.strictEqual(build(511).activity.isIndoor, true);
    // No place name: the street address is the venue
    const streets = build(506);
    assert.strictEqual(streets.activity.venue, "Mission St and Avalon Avenue San Francisco");
    assert.strictEqual(streets.venue.geocodeQuery, "Mission St and Avalon Avenue San Francisco CA 94114");
    assert.strictEqual(streets.activity.description, "Come out to the Dunes for live music on every 2nd Sunday.");
    // HTML in the place name; the site's town when the address names none
    assert.strictEqual(civicplus.eventVenue(CITY, "<p>Civic Center Plaza</p> - 335 McAllister St").name, "Civic Center Plaza, Hayward");
});

test("an untagged event is kept only in a family category", () => {
    const tour = { uid: "601", summary: "Tour the Gardens", location: "Meek Estate Park - 240 Hampton Road  Hayward CA 94541",
        start: NOW + 86400, end: NOW + 90000, allDay: false, description: "", status: "", category: "Special Events", categoryId: 31 };
    assert.strictEqual(civicplus.buildActivity(CITY, tour, { nowSec: NOW }), null);
    const kept = civicplus.buildActivity({ ...CITY, familyCategories: [31] }, tour, { nowSec: NOW });
    assert.strictEqual(kept.activity.ageRange, "All");
    assert.strictEqual(kept.activity.venue, "Meek Estate Park, Hayward");
});

test("all-day events end on their day; events with no location are skipped", () => {
    const festival = build(507).activity;
    assert.strictEqual(festival.isAllDay, true);
    assert.strictEqual(festival.venue, "Historic Downtown, Danville");
    assert.strictEqual(festival.endTime - festival.startTime, 24 * 60 * 60 - 60);
    assert.strictEqual(build(508), null, "no place or address");
});

test("cancelled events are reported; left-out events are null", () => {
    assert.deepStrictEqual(build(509), { activityId: "civicplus_examplecity_509", activity: null, cancelled: true });
    for (const uid of [503, 504, 510]) assert.strictEqual(build(uid), null, String(uid));
});

const page = (name) => fs.readFileSync(path.join(__dirname, "fixtures", name), "utf8");
const pacific = (s) => Date.parse(`${s}-08:00`) / 1000; // December to March is PST
const DANVILLE = { ...CITY, id: "exampletown", town: "Danville", layout: "classic", categories: { 24: "Recreation Events", 25: "Community Events" }, familyCategories: [25], eventPages: [] };
const HARD = { ...CITY, id: "examplerec", layout: "modern", categories: { 14: "Main Calendar", 31: "Special Events" }, familyCategories: [31],
    eventPages: [{ path: "/2058/Special-Events", category: "Special Events", categoryId: 31 }] };
const DEC_8 = pacific("2026-12-08T09:00:00");

test("classic calendar pages: events with their category, times, place and address", () => {
    const got = civicplus.parseClassicList(page("civicplus-classic-list.html"));
    assert.deepStrictEqual(got.map((e) => e.uid), ["4151", "4150", "4085", "4200", "4151"]);
    const elf = got[0];
    assert.strictEqual(elf.summary, "Elf Workshop (1-9 Yrs)");
    assert.strictEqual(elf.category, "Recreation Events");
    assert.strictEqual(elf.categoryId, 24);
    assert.strictEqual(elf.start, pacific("2026-12-11T16:00:00"));
    assert.strictEqual(elf.end, pacific("2026-12-11T17:30:00"));
    assert.deepStrictEqual(elf.place, { place: "Danville Community Center & Library", room: "Valley Oak Room", address: "420 Front Street Danville CA 94526", town: "Danville" });
    // An event over several days, at a place nobody named
    assert.strictEqual(got[1].end, pacific("2026-12-11T17:00:00"));
    assert.deepStrictEqual(got[1].place, { place: "", room: null, address: "", town: "Danville" });
    // No time: all day
    assert.strictEqual(got[3].allDay, true);
    assert.strictEqual(got[3].start, pacific("2026-12-20T00:00:00"));

    const { activity, venue } = civicplus.buildActivity(DANVILLE, elf, { nowSec: DEC_8 });
    assert.strictEqual(activity.ageRange, "1-9 years");
    assert.strictEqual(activity.durationMinutes, 90);
    assert.strictEqual(activity.locationDetails, "Valley Oak Room");
    assert.strictEqual(activity.description, "Make a gift with Santa's helpers. Bring an apron.");
    assert.strictEqual(activity.sourceUrl, "https://www.example-city.gov/Calendar.aspx?EID=4151");
    assert.deepStrictEqual(venue, { name: "Danville Community Center & Library", geocodeQuery: "Danville Community Center & Library, 420 Front Street Danville CA 94526" });
    assert.strictEqual(civicplus.buildActivity(DANVILLE, got[1], { nowSec: DEC_8 }), null, "no place or address");
    assert.strictEqual(civicplus.buildActivity(DANVILLE, got[3], { nowSec: DEC_8 }).activity.venue, "Historic Downtown, Danville");
});

test("modern calendar pages: events by day, and the address from an event's own page", () => {
    const got = civicplus.parseModernList(page("civicplus-modern-list.html"), HARD);
    assert.strictEqual(got.length, 7);
    const preK = got[0];
    assert.strictEqual(preK.uid, "2688");
    assert.strictEqual(preK.summary, "HARD's Pre-K Holiday Helpers- Castro Valley");
    assert.strictEqual(preK.start, pacific("2026-12-11T13:00:00"));
    assert.strictEqual(preK.end, pacific("2026-12-11T16:00:00"));
    assert.strictEqual(preK.categoryId, 31);
    assert.strictEqual(preK.place.place, "Castro Valley Community Center");
    assert.strictEqual(preK.eventUrl, "https://www.example-city.gov/m/calendar/event/detail/2688");
    assert.strictEqual(got[2].summary, "California Revels Presents The Midwinter Revels", "stray characters are dropped");
    assert.strictEqual(got[2].end, undefined, "a start time only");
    assert.strictEqual(got[5].place.place, "District Office, Board Room");
    assert.strictEqual(got[5].categoryId, 14);

    const detail = civicplus.parseModernDetail(page("civicplus-modern-detail.html"));
    assert.strictEqual(detail.address, "18988 Lake Chabot Road Castro Valley CA 94546");
    assert.strictEqual(detail.town, "Castro Valley");
    assert.strictEqual(detail.cost, "$10");
    assert.strictEqual(detail.registrationUrl, "https://anc.apm.activecommunities.com/haywardrec/activity/search/detail/35430?onlineSiteId=0&locale=en-US");
    assert.match(detail.description, /Children will enjoy holiday arts n crafts/);
    assert.doesNotMatch(detail.description, /District Administration Office/);
});

test("a site's own event page: headings followed by a date, time and place", () => {
    const got = civicplus.parseEventPage(page("civicplus-event-page.html"), HARD, HARD.eventPages[0]);
    assert.deepStrictEqual(got.map((e) => e.summary), ["Royal Adventure Day", "Friday Night Social", "Lunar New Year Festival in the Park",
        "Pop-Up Spring Boutique", "82nd Annual Egg Hunt & Bonnet Parade"], "headings without a date are not events");
    const royal = got[0];
    assert.strictEqual(royal.uid, "page-royal-adventure-day-20270130");
    assert.strictEqual(royal.start, pacific("2027-01-30T10:00:00"));
    assert.strictEqual(royal.end, pacific("2027-01-30T11:30:00"));
    assert.deepStrictEqual(royal.place, { place: "Sorensdale Recreation Center", room: null, address: "275 Goodwin Street Hayward CA 94544", town: "Hayward" });
    assert.strictEqual(got[4].allDay, true, "Time TBD");
    assert.doesNotMatch(String(got[4].description), /More Events/, "the page's other widgets are not the description");

    const built = (e) => civicplus.buildActivity(HARD, e, { nowSec: DEC_8 });
    const { activityId, activity } = built(royal);
    assert.strictEqual(activityId, "civicplus_examplerec_page-royal-adventure-day-20270130");
    assert.strictEqual(activity.sourceUrl, "https://www.example-city.gov/2058/Special-Events");
    assert.strictEqual(activity.requiresBooking, true);
    assert.match(activity.registrationUrl, /activity\/search\/detail\/36902/);
    assert.strictEqual(activity.venue, "Sorensdale Recreation Center, Hayward");
    assert.match(activity.description, /^Embark on a majestic adventure!/);
    assert.strictEqual(built(got[2]).activity.requiresBooking, false, "a 'Learn more' link is not a sign-up");
    assert.strictEqual(built(got[1]), null, "described as for adults");
    assert.strictEqual(built(got[3]), null, "at a senior center");
    assert.strictEqual(built(got[4]).activity.venue, "Kennedy Park, Hayward");
});

test("a classic city is read a month at a time, with the crawl delay between requests", async () => {
    const urls = [];
    const waits = [];
    const fetchImpl = async (url) => {
        urls.push(url);
        if (url.includes("month=1&")) return { ok: false, status: 500 };
        return { ok: true, status: 200, text: async () => page("civicplus-classic-list.html") };
    };
    const { events: got, complete } = await civicplus.fetchAllEvents(DANVILLE, { fetchImpl, sleep: async (ms) => waits.push(ms), nowSec: DEC_8 });
    assert.deepStrictEqual(urls, [[2026, 12], [2027, 1], [2027, 2]].map(([y, m]) => `https://www.example-city.gov/calendar.aspx?view=list&year=${y}&month=${m}&CID=24,25`));
    assert.deepStrictEqual(waits, [0, 0], "CITY sets no delay; one wait before each later request");
    assert.deepStrictEqual(got.map((e) => e.uid), ["4151", "4150", "4085", "4200"], "an event listed twice is kept once");
    assert.strictEqual(got[0].categoryId, 24, "first listing wins");
    assert.strictEqual(complete, false, "a failed page means unlisted events are not removed");
    assert.strictEqual(civicplus.CIVICPLUS_CITIES[0].crawlDelaySec, 10, "robots.txt: Crawl-delay: 10");

    const down = async () => ({ ok: false, status: 403 });
    await assert.rejects(civicplus.fetchAllEvents(DANVILLE, { fetchImpl: down, sleep: async () => {}, nowSec: DEC_8 }), /every calendar page failed/);
});

test("a modern city: one list page, one event page per kept event and place, then its own pages", async () => {
    const urls = [];
    const fetchImpl = async (url) => {
        urls.push(url.replace("https://www.example-city.gov", ""));
        const name = url.includes("/event/detail/") ? "civicplus-modern-detail.html" :
            url.includes("/2058/") ? "civicplus-event-page.html" : "civicplus-modern-list.html";
        return { ok: true, status: 200, text: async () => page(name) };
    };
    const { events: got, complete } = await civicplus.fetchAllEvents(HARD, { fetchImpl, sleep: async () => {}, nowSec: DEC_8 });
    assert.deepStrictEqual(urls, [
        "/m/calendar?view=List&cat=14,31&startDate=12%2F08%2F2026&endDate=02%2F06%2F2027",
        "/m/calendar/event/detail/2688", // Pre-K
        "/m/calendar/event/detail/2734", // Midwinter Revels: three sessions, read once
        "/m/calendar/event/detail/2608", // Tour the Gardens
        "/2058/Special-Events",
    ], "Parents' Night Out and the board meeting are left out, so their pages are not read");
    assert.strictEqual(complete, true);
    assert.strictEqual(got.length, 6 + 5, "the session listed on two days once, plus the page's events");
    const preK = got.find((e) => e.uid === "2688");
    assert.strictEqual(preK.place.address, "18988 Lake Chabot Road Castro Valley CA 94546");
    assert.strictEqual(preK.cost, "$10");
    const { activity, venue } = civicplus.buildActivity(HARD, preK, { nowSec: DEC_8 });
    assert.strictEqual(activity.venue, "Castro Valley Community Center");
    assert.strictEqual(activity.cost, "$10");
    assert.strictEqual(activity.requiresBooking, true);
    assert.strictEqual(venue.geocodeQuery, "Castro Valley Community Center, 18988 Lake Chabot Road Castro Valley CA 94546");
    assert.strictEqual(got.find((e) => e.uid === "2735").place.address, "18988 Lake Chabot Road Castro Valley CA 94546", "shared with the first session");
});

test("supersedes Gemini-scraped activities from the same site", () => {
    assert.strictEqual(civicplus.isSupersededUrl("https://example-city.gov/Calendar.aspx?EID=9", CITY), true);
    assert.strictEqual(civicplus.isSupersededUrl("https://other.gov/events", CITY), false);
    assert.strictEqual(civicplus.isSupersededUrl("not a url", CITY), false);
});

test("site config: every city has a town and calendar categories, and reads its family categories", () => {
    const ids = new Set();
    for (const c of civicplus.CIVICPLUS_CITIES) {
        assert.ok(!ids.has(c.id), `duplicate ${c.id}`);
        ids.add(c.id);
        assert.ok(c.town && Object.keys(c.categories).length > 0, c.id);
        for (const id of c.familyCategories) assert.ok(String(id) in c.categories, `${c.id} family category ${id}`);
        assert.match(c.baseUrl, /^https:\/\/[^/]+$/);
    }
});
