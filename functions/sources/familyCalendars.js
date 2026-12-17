// Dated listings only. Do not copy marketing text, media or organizer contacts.
const { createHash } = require("node:crypto");
const { decodeEntities } = require("../utils/html");
const { pacificDate, pacificToSec } = require("../utils/pacificTime");
const { sessionDuration } = require("../utils/duration");
const tec = require("./tec");

const calendars = [
    { id: "hiddenvilla", baseUrl: "https://www.hiddenvilla.org", crawlDelaySec: 3 },
    { id: "cmosc", baseUrl: "https://www.cmosc.org", crawlDelaySec: 15 },
    { id: "gggp", baseUrl: "https://gggp.org", crawlDelaySec: 3 },
];

// Coordinates from the farm's Event.location.geo and the museums/gardens' directions links.
const farm = { name: "Hidden Villa", address: "26870 Moody Road, Los Altos Hills, CA 94022", lat: 37.354046, lng: -122.156658 };
const museum = { name: "Children’s Museum of Sonoma County", address: "1835 W Steele Ln, Santa Rosa, CA 95403", lat: 38.4608336, lng: -122.7368554 };
const gardens = new Map([
    ["Free Day: Conservatory of Flowers", {
        name: "Conservatory of Flowers", address: "100 John F. Kennedy Drive, San Francisco, CA 94118",
        lat: 37.7726187, lng: -122.4602558,
    }],
    ["Free Day: San Francisco Botanical Garden", {
        name: "San Francisco Botanical Garden", address: "1199 9th Avenue, San Francisco, CA 94122",
        lat: 37.7677096, lng: -122.4693109,
    }],
]);

function schemaEvents(html) {
    const events = [];
    for (const match of html.matchAll(/<script\b[^>]*\btype=["']application\/ld\+json["'][^>]*>([\s\S]*?)<\/script>/gi)) {
        const data = JSON.parse(match[1]);
        const entries = Array.isArray(data) ? data : data["@graph"] || [data];
        for (const entry of entries) {
            if (entry["@type"] === "Event") {
                if (!entry.name || !entry.url || !entry.startDate) throw new Error("Incomplete Event metadata");
                events.push(entry);
            }
        }
    }
    if (!events.length) throw new Error("Calendar has no Event metadata");
    return events;
}

// These calendars publish local wall times. Sonoma alternates between Pacific and
// +00:00 labels for the same local calendar. Use the displayed clock, including DST.
function localTime(value) {
    const parts = /^(\d{4}-\d\d-\d\d)[ T]([01]\d|2[0-3]):[0-5]\d:[0-5]\d(?:Z|[+-]\d\d:\d\d)?$/.exec(value);
    const sec = parts && pacificToSec(value);
    if (!parts || pacificDate(sec) !== parts[1]) throw new Error("Invalid local calendar time");
    return sec;
}

function program(site, e, title) {
    if (site.id === "gggp") {
        // The feed assigns both free days to SF Botanical Garden. The title and
        // admission announcement identify the actual destination.
        const venue = gardens.get(title);
        if (!venue) return null;
        if (!Number.isSafeInteger(e.id)) throw new Error("Invalid garden event ID");
        return { venue, venueType: "garden", category: "Garden Free Day", isFree: true, cost: "Free",
            isIndoor: venue.name === "Conservatory of Flowers", ageRange: "All", weekly: false };
    }
    if (site.id === "hiddenvilla") {
        const tour = /^(?:Public|Weekend) Farm Tour$/.test(title);
        if (!tour && title !== "Winter Drop In Programs") return null;
        if (e.location?.name !== farm.name || e.location.address?.addressLocality !== "Los Altos Hills") {
            throw new Error("Unexpected farm location");
        }
        const offer = e.offers;
        const price = offer?.priceCurrency === "USD" && /^\d+(?:\.\d+)?$/.test(offer.price) ? Number(offer.price) : null;
        return { venue: farm, venueType: "farm", category: tour ? "Farm Tour" : "Farm Program",
            cost: tour ? (price ? `$${price} per person` : null) : "Day parking pass required",
            requiresBooking: tour, ageRange: tour ? "Unknown" : "All", weekly: false };
    }
    const stories = title === "Cuentos con Ritmo (Stories with Rhythm)";
    if (!stories && title !== "Circle Time with Alya") return null;
    if (e.location && decodeEntities(e.location.name) !== museum.name) throw new Error("Unexpected museum location");
    return { venue: museum, venueType: "museum", category: "Storytime",
        tags: stories ? ["Storytime", "Spanish", "Music"] : ["Storytime", "Pre-K"],
        cost: "Museum admission may apply", ageRange: stories ? "1-5 years" : "Pre-K",
        ageYears: stories ? [1, 5] : null, isIndoor: true, weekly: true };
}

function buildActivity(site, e, nowSec) {
    const title = decodeEntities(e.name || e.title).trim().replace(/^(?:cancelled|canceled|postponed)\s*[:–-]?\s*/i, "");
    const p = program(site, e, title);
    if (!p) return null;
    const url = new URL(e.url);
    if (url.origin !== site.baseUrl || url.username || url.password) throw new Error("Unexpected event origin");
    const startTime = localTime(e.startDate || e.start_date);
    // Farm sessions share a catalog URL. Museum months overlap. Use one key per slot.
    const key = `${p.venue.name}|${title}|${startTime}`;
    const sourceEventId = site.id === "gggp" ? String(e.id) : createHash("sha256").update(key).digest("hex").slice(0, 32);
    const activityId = `family_${site.id}_${sourceEventId}`;
    if (/Event(Cancelled|Postponed)$/.test(e.eventStatus) || /^(?:cancelled|canceled|postponed)\b/i.test(e.name || e.title)) {
        return { activityId, cancelled: true };
    }
    if (site.id === "gggp" && !/^free$/i.test(e.cost)) return null;
    if (e.hide_from_listings || (e.status && e.status !== "publish") ||
        /(?:SoldOut|OutOfStock)$/.test(e.offers?.availability) || e.is_virtual ||
        /OnlineEventAttendanceMode$/.test(e.eventAttendanceMode)) return null;
    const end = localTime(e.endDate || e.end_date);
    if (end <= startTime || end - startTime > 86400) throw new Error("Invalid calendar duration");
    const duration = sessionDuration(title, startTime, end);
    return { activityId, venue: p.venue, weekly: p.weekly, activity: {
        title, venue: p.venue.name, description: null, startTime, ...duration,
        isAllDay: false, ageRange: p.ageRange, age_range: p.ageYears || null,
        isFree: !!p.isFree, cost: p.cost, requiresBooking: !!p.requiresBooking,
        registrationUrl: p.requiresBooking ? url.href : null, locationDetails: null,
        isVirtual: false, isIndoor: !!p.isIndoor, sourceUrl: url.href,
        source: "family", sourceEventId, tenant: site.id, venueType: p.venueType,
        category: p.category, tags: p.tags || [p.category], lastVerifiedAt: nowSec,
        expireAt: new Date((end + 600) * 1000),
    } };
}

function months(fromSec, toSec) {
    const start = new Date(pacificDate(fromSec).slice(0, 7) + "-01T00:00:00Z");
    const last = pacificDate(toSec).slice(0, 7);
    const result = [];
    while (start.toISOString().slice(0, 7) <= last) {
        result.push(start.toISOString().slice(0, 7));
        start.setUTCMonth(start.getUTCMonth() + 1);
    }
    return result;
}

async function fetchEvents(site, fromSec, toSec, { fetchImpl = fetch, sleep = ms => new Promise(r => setTimeout(r, ms)) } = {}) {
    let requests = 0;
    async function read(url, options = {}) {
        async function attempt() {
            if (requests++) await sleep(site.crawlDelaySec * 1000);
            return fetchImpl(url, { ...options, headers: { "User-Agent": tec.USER_AGENT, ...options.headers },
                redirect: "error", signal: AbortSignal.timeout(25000) });
        }
        let res = await attempt();
        if ([502, 503, 504].includes(res.status) && !res.headers.has("retry-after")) res = await attempt();
        if (!res.ok) throw new Error(`${site.id} HTTP ${res.status}`);
        return res;
    }
    if (site.id === "gggp") {
        // TEC formats query dates in UTC. Preserve the Pacific horizon even after 4pm.
        const midnight = sec => Date.parse(pacificDate(sec) + "T00:00:00Z") / 1000;
        const result = await tec.fetchAllEvents(site, {
            fromSec: midnight(fromSec), toSec: midnight(toSec), fetchImpl: read,
            sleep: async () => {}, // read() spaces all requests including retries
        });
        if (!result.complete || !result.events.length) throw new Error("Incomplete gardens calendar");
        return result.events;
    }
    if (site.id === "hiddenvilla") {
        const res = await read(site.baseUrl + "/calendar/individuals-families/region-HV/");
        return schemaEvents(await res.text());
    }
    const events = [];
    for (const month of months(fromSec, toSec)) {
        const res = await read(`${site.baseUrl}/calendar/${month}/`);
        const html = await res.text();
        if (!html.includes(`datetime="${month}"`)) throw new Error(`Missing calendar month ${month}`);
        // Adjacent months also contain days outside the selected month.
        const page = schemaEvents(html);
        for (const event of page) localTime(event.startDate);
        events.push(...page.filter(e => e.startDate.startsWith(month)));
    }
    return events;
}

module.exports = { calendars, schemaEvents, buildActivity, fetchEvents, months };
