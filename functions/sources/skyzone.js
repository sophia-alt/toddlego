// Sky Zone trampoline park adapter.
//
// Each park's page on skyzone.com carries its weekly program timetable as JSON, in a
// <script type="application/json" id="skyzone-park-hours-embed-..."> block that the site's
// own hours widget reads. Staff keep it up to date in WordPress: weekly programs have a
// weekday and times and list the dates they are off (`exclude`); one-off events have a date.
// The same block holds holiday hours (`futureSpecialHours`), which close the park or shorten
// its day. robots.txt only closes /wp-admin/, and every activity links back to the program page.
//
// Weekly programs have no dates of their own, so sessions are generated for the next few weeks
// from the timetable. Only programs made for young children are kept (Little Leapers, for 6
// and under with an adult, and Sensory Hours); GLOW nights and members' nights are left out.

const { sessionDuration } = require("../utils/duration");
const { decodeEntities, excerpt } = require("../utils/html");
const { pacificToSec, pacificDate } = require("../utils/pacificTime");

const USER_AGENT = "ToddleGoBot/0.1 (family events listing; links back to each event page)";
const BASE_URL = "https://www.skyzone.com";

/**
 * Bay Area parks. id is the park's path on skyzone.com; address as the park page gives it,
 * coordinates looked up from it on OpenStreetMap.
 * - enabled: false to keep a park's config but skip it in the daily sync (with the reason).
 *   A park whose timetable has no programs for young children would read as an empty source
 *   every day and trip the health alert, so it stays off until it adds one.
 */
const SKYZONE_PARKS = [
    {
        id: "fremont",
        venue: { name: "Sky Zone Fremont", address: "39177 Farwell Dr, Fremont, CA 94538", lat: 37.5315528, lng: -121.9974609 },
    },
    {
        id: "concord-ca",
        venue: { name: "Sky Zone Concord", address: "1631 Challenge Dr, Concord, CA 94520", lat: 37.9648187, lng: -122.0513991 },
    },
    {
        id: "vacaville",
        venue: { name: "Sky Zone Vacaville", address: "828 Alamo Dr, Vacaville, CA 95688", lat: 38.3481927, lng: -122.000609 },
    },
    // No Little Leapers or Sensory Hours in their timetables (December 2026): GLOW nights only
    {
        id: "san-jose",
        enabled: false,
        venue: { name: "Sky Zone San Jose", address: "1901 Monterey Rd, San Jose, CA 95112", lat: 37.3080359, lng: -121.8653137 },
    },
    {
        id: "san-jose-cambrian-ca",
        enabled: false,
        venue: { name: "Sky Zone San Jose Cambrian", address: "3171 Meridian Ave, San Jose, CA 95124", lat: 37.2682213, lng: -121.9053415 },
    },
    {
        id: "san-carlos",
        enabled: false,
        venue: { name: "Sky Zone San Carlos", address: "401 Quarry Rd, San Carlos, CA 94070", lat: 37.5183134, lng: -122.2658522 },
    },
    {
        id: "brentwood-ca",
        enabled: false,
        venue: { name: "Sky Zone Brentwood", address: "5641 Lone Tree Plaza Dr, Brentwood, CA 94513", lat: 37.957398, lng: -121.7489578 },
    },
    {
        id: "vallejo-ca",
        enabled: false,
        venue: { name: "Sky Zone Vallejo", address: "105 Plaza Dr, Vallejo, CA 94591", lat: 38.1319958, lng: -122.2162985 },
    },
    {
        id: "sacramento",
        enabled: false,
        venue: { name: "Sky Zone Sacramento", address: "5400 Date Ave Suite F, Sacramento, CA 95841", lat: 38.6650913, lng: -121.3537758 },
    },
].map((p) => ({ crawlDelaySec: 3, ...p })); // robots.txt sets no crawl delay

/**
 * Programs for young children, by title. Anything else on the timetable (GLOW nights,
 * members' nights, holiday events for all jumpers) is left out.
 */
const PROGRAMS = [
    {
        title: /little leapers/i,
        // Program page FAQ: "For Little Leapers a max age of 6 may attend with 1 adult"
        ageRange: "0-6 years",
        ageRangeYears: [0, 6],
        description: "Jump time for children 6 and under, each with one adult. Little ones bounce, climb and explore alongside children their own age.",
    },
    {
        title: /sensory/i,
        ageRange: "All",
        ageRangeYears: null,
        description: "A quieter, toned-down jumping session for children with sensory or other special needs.",
    },
];

/** Weeks of weekly sessions generated from the timetable on each run. */
const DAYS_AHEAD = 28;

const WEEKDAYS = ["sunday", "monday", "tuesday", "wednesday", "thursday", "friday", "saturday"];
const EMBED = /<script[^>]*\bid="skyzone-park-hours-embed-\d+"[^>]*>([\s\S]*?)<\/script>/;

const parkUrl = (park) => `${BASE_URL}/${park.id}/`;

/**
 * The timetable JSON embedded in a park page.
 * @throws when the page has no timetable, so a site change shows up as a failing source
 *   instead of a park that quietly has no programs.
 */
function parseParkPage(html) {
    const m = String(html || "").match(EMBED);
    if (!m) throw new Error("no timetable block on the park page");
    const data = JSON.parse(m[1]);
    if (!Array.isArray(data.events)) throw new Error("timetable has no events list");
    return data;
}

/** "10:00am" / "12:30 PM" to "10:00" / "12:30" (24-hour), or null. */
function parseClock(s) {
    const m = String(s || "").trim().match(/^(\d{1,2})(?::(\d\d))?\s*([ap])\.?m\.?$/i);
    if (!m || Number(m[1]) < 1 || Number(m[1]) > 12 || Number(m[2]) > 59) return null;
    let h = Number(m[1]) % 12;
    if (m[3].toLowerCase() === "p") h += 12;
    return `${String(h).padStart(2, "0")}:${m[2] || "00"}`;
}

/** Start and end clock times of a timetable entry, from its own fields or "6:00pm-8:00pm". */
function entryClock(entry) {
    const [from, to] = String(entry.time || "").split(/\s*[-–]\s*/);
    return {
        start: parseClock(entry.start_time) || parseClock(from),
        end: parseClock(entry.end_time) || parseClock(to),
    };
}

/** "20261210" to "2026-12-10", or null. */
const isoDate = (yyyymmdd) => {
    const m = String(yyyymmdd || "").match(/^(\d{4})(\d\d)(\d\d)$/);
    return m ? `${m[1]}-${m[2]}-${m[3]}` : null;
};

/** The `days` calendar dates from `fromDate` ("YYYY-MM-DD"), with their weekday (0 = Sunday). */
function calendarDays(fromDate, days) {
    const [y, m, d] = fromDate.split("-").map(Number);
    const out = [];
    for (let i = 0; i < days; i++) {
        const date = new Date(Date.UTC(y, m - 1, d + i));
        out.push({ date: date.toISOString().slice(0, 10), weekday: date.getUTCDay() });
    }
    return out;
}

const programFor = (title) => PROGRAMS.find((p) => p.title.test(title)) || null;

/**
 * Why a session does not happen on its date, or null when it does: the timetable lists the
 * date as off, or the park is closed or opens later / closes earlier that day.
 */
function offReason(entry, date, start, end, specialHours) {
    const excluded = Array.isArray(entry.exclude) ? entry.exclude.map(isoDate) : [];
    if (excluded.includes(date)) return "excluded";
    for (const s of specialHours || []) {
        const from = isoDate(s.dates && s.dates.start);
        const to = isoDate(s.dates && s.dates.end) || from;
        if (!from || date < from || date > to) continue;
        const open = parseClock(s.open);
        const closed = parseClock(s.closed);
        if (!open || !closed) return "closed";
        if (start < open || end > closed) return "outside special hours";
    }
    return null;
}

const slug = (s) => String(s).toLowerCase().replace(/[^a-z0-9]+/g, "-").replace(/^-|-$/g, "");

/** Activity doc ID for one session: park, program, date and start time. */
const activityId = (parkId, title, date, start) =>
    `skyzone_${parkId}_${slug(title)}_${date.replace(/-/g, "")}_${start.replace(":", "")}`;

/**
 * Sessions of the park's young-children programs from today for DAYS_AHEAD days: weekly
 * programs on each matching weekday, one-off events on their date.
 * @returns {Array<{entry: Object, program: Object, title: string, date: string, start: string,
 *   end: string, off: string|null}>} off says why a session does not happen, or is null.
 */
function expandSessions(data, { nowSec, days = DAYS_AHEAD }) {
    const window = calendarDays(pacificDate(nowSec), days);
    const sessions = new Map();
    for (const entry of data.events) {
        const title = decodeEntities(entry.title || "").trim();
        const program = programFor(title);
        if (!program) continue;
        const { start, end } = entryClock(entry);
        // A bad read must not turn a dated event into weekly sessions or
        // let a "complete" sync remove valid previously stored sessions.
        if (!start || (end && end <= start)) throw new Error("invalid program time");

        const date = isoDate(entry.date);
        if (entry.date && (!date || calendarDays(date, 1)[0].date !== date)) {
            throw new Error("invalid program date");
        }
        const weekday = WEEKDAYS.indexOf(String(entry.day || "").trim().toLowerCase());
        let dates;
        if (date) dates = window.some((d) => d.date === date) ? [date] : [];
        else if (weekday >= 0) dates = window.filter((d) => d.weekday === weekday).map((d) => d.date);
        else throw new Error("missing program weekday");

        for (const d of dates) {
            const off = offReason(entry, d, start, end || start, data.futureSpecialHours);
            const key = activityId("", title, d, start);
            // Duplicate rows can disagree on exclusions. Never list a cancelled slot.
            if (!sessions.has(key) || off) {
                sessions.set(key, { entry, program, title, date: d, start, end, off });
            }
        }
    }
    return [...sessions.values()];
}

/**
 * Maps one session to an activity, before venue and series are linked (the sync job adds
 * venueId, coordinates, seriesId and type, like the other jobs).
 * @returns {{activityId: string, activity: Object|null, venue?: Object, cancelled?: boolean}}
 *   { cancelled: true } for a session that is off that day, so a stored copy is marked cancelled.
 */
function buildActivity(park, session, { nowSec }) {
    const { entry, program, title, date, start, end } = session;
    const id = activityId(park.id, title, date, start);
    if (session.off) return { activityId: id, activity: null, cancelled: true };

    const startTime = pacificToSec(`${date} ${start}:00`);
    const listedEnd = end ? pacificToSec(`${date} ${end}:00`) : null;
    const { endTime, durationMinutes, durationEstimated } = sessionDuration(title, startTime, listedEnd);
    const link = entry.link && typeof entry.link === "object" ? entry.link.url : null;

    const activity = {
        title,
        venue: park.venue.name,
        description: excerpt(entry.desc) || program.description,
        startTime,
        endTime,
        durationMinutes,
        durationEstimated,
        isAllDay: false,
        ageRange: program.ageRange,
        age_range: program.ageRangeYears,
        isFree: false,
        cost: "Jump ticket required",
        requiresBooking: false,
        registrationUrl: null,
        locationDetails: null,
        isVirtual: false,
        isIndoor: true,
        sourceUrl: /^https:\/\/(www\.)?skyzone\.com\//i.test(link) ? link : parkUrl(park),
        source: "skyzone",
        sourceEventId: id,
        tenant: park.id,
        venueType: "indoor_play",
        tags: ["Trampoline Park"],
        category: "Indoor Play",
        lastVerifiedAt: nowSec,
        // Remove from the app shortly after the session ends (Firestore TTL on expireAt)
        expireAt: new Date((endTime + 10 * 60) * 1000),
    };
    return { activityId: id, activity, venue: park.venue, weekly: !entry.date };
}

/** Downloads and parses one park page. */
async function fetchPark(park, { fetchImpl = fetch } = {}) {
    const read = () => fetchImpl(parkUrl(park), {
        headers: { "User-Agent": USER_AGENT, Accept: "text/html" },
        signal: AbortSignal.timeout(30000),
    });
    let res = await read();
    // One bounded retry for transient upstream failures. Never retry access denials.
    if ([502, 503, 504].includes(res.status) && !res.headers?.has("retry-after")) {
        await new Promise(resolve => setTimeout(resolve, park.crawlDelaySec * 1000));
        res = await read();
    }
    if (!res.ok) throw new Error(`${park.id} park page: HTTP ${res.status}`);
    return parseParkPage(await res.text());
}

/** Whether an activity scraped from `url` (by the Gemini jobs) is covered by this park. */
function isSupersededUrl(url, park) {
    let u;
    try {
        u = new URL(url);
    } catch (e) {
        return false;
    }
    return u.host.toLowerCase().replace(/^www\./, "") === "skyzone.com" && u.pathname.startsWith(`/${park.id}/`);
}

/** Parks the daily sync reads. */
const enabledParks = () => SKYZONE_PARKS.filter((p) => p.enabled !== false);

module.exports = {
    SKYZONE_PARKS,
    PROGRAMS,
    DAYS_AHEAD,
    USER_AGENT,
    enabledParks,
    parseParkPage,
    parseClock,
    expandSessions,
    activityId,
    buildActivity,
    fetchPark,
    isSupersededUrl,
};
