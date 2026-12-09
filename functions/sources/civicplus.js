// CivicPlus calendar adapter, for city and park district event calendars.
//
// Many California cities and park districts run their websites on CivicPlus. This reads the
// public calendar pages people browse: since October 2026 these sites' robots.txt disallows
// the iCalendar and RSS feeds (/common/modules/icalendar/, /rss.aspx) and asks for a
// 10-second crawl delay, while the calendar pages stay open to crawlers. The pages come in
// two layouts, both server-rendered:
// - classic (/calendar.aspx?view=list): one page per month, each event with schema.org
//   microdata (name, start, description, place and street address);
// - modern (/m/calendar): one page for a date range, with the address, price and sign-up
//   link on each event's own page, read once per distinct event and place.
// A site can also list events on a page of its own (eventPages), written as a heading
// followed by the date, time and place.
// One adapter covers every such site; adding one is an entry in CIVICPLUS_CITIES with the
// calendar categories that hold public events. Every activity links back to the original
// event page.
//
// City calendars mix public events with council meetings, senior programs and closures, and
// carry no audience labels, so an event is kept only when its title names young children or
// families (storytimes, Pre-K, playground events, trunk-or-treats, festivals). Locations are
// free text ("Oak Hill Park & Community Center > Ballroom - 3005 Stone Valley Rd  Danville CA
// 94526"), so each new venue is geocoded once and found by name after that.
//
// Sites that answer our requests with HTTP 403 are left out rather than worked around.

const { sessionDuration } = require("../utils/duration");
const { decodeEntities, excerpt } = require("../utils/html");
const { pacificToSec } = require("../utils/pacificTime");
const { classifyEvent: classifyLibraryEvent } = require("../utils/libraryAudience");

const USER_AGENT = "ToddleGoBot/0.1 (family events listing; links back to each event page)";

/**
 * Bay Area cities and park districts whose calendars run on CivicPlus.
 * - town: the city, for venue names and geocoding when an address does not name one.
 * - categories: calendar category IDs (catID) with public events; meeting, closure and
 *   commission calendars are left out. A category is skipped when another adapter covers it
 *   (e.g. Dublin's library is Alameda County Library, read from BiblioCommons).
 * - familyCategories: categories of public events the city puts on for the community
 *   (festivals, holiday lights, playground pop-ups). Their events are kept unless the title
 *   says they are for grown-ups, older children or pets; in other categories the title has to
 *   name young children or families.
 * - layout: "classic" (default) or "modern", the site's calendar pages (see the top).
 * - eventPages: pages of the site's own that list events as headings; `categoryId` is the
 *   category their events are judged under.
 * - crawlDelaySec: pause between requests to the site (robots.txt: Crawl-delay: 10).
 */
const CIVICPLUS_CITIES = [
    {
        id: "haywardrec",
        town: "Hayward",
        name: "Hayward Area Recreation and Park District",
        baseUrl: "https://www.haywardrec.org",
        layout: "modern",
        categories: { 14: "Main Calendar", 31: "Special Events", 35: "Arts" },
        familyCategories: [31],
        // Events the district announces months ahead, before they are on the calendar
        eventPages: [{ path: "/2058/Special-Events", category: "Special Events", categoryId: 31 }],
    },
    {
        id: "sanmateo",
        town: "San Mateo",
        name: "City of San Mateo",
        baseUrl: "https://www.cityofsanmateo.org",
        // The library's calendars are read from LibCal (sanmateopublic)
        categories: { 15: "Parks and Recreation Events", 20: "Front Page Events Listing", 51: "Central Park Music Series" },
        familyCategories: [15],
    },
    {
        id: "burlingame",
        town: "Burlingame",
        name: "City of Burlingame",
        baseUrl: "https://www.burlingame.org",
        // The library's calendars are read from LibCal (burlingame)
        categories: { 14: "Main Calendar", 23: "Parks" },
    },
    {
        id: "campbell",
        town: "Campbell",
        name: "City of Campbell",
        baseUrl: "https://www.campbellca.gov",
        categories: { 29: "Recreation & Community Services", 47: "Campbell Community Event Calendar" },
    },
    {
        id: "losgatos",
        town: "Los Gatos",
        name: "Town of Los Gatos",
        baseUrl: "https://www.losgatosca.gov",
        categories: { 18: "Library" },
    },
    {
        id: "saratoga",
        town: "Saratoga",
        name: "City of Saratoga",
        baseUrl: "https://www.saratoga.ca.us",
        categories: { 35: "Community Events" },
    },
    {
        id: "danville",
        town: "Danville",
        name: "Town of Danville",
        baseUrl: "https://www.danville.ca.gov",
        categories: { 24: "Recreation Events", 25: "Community Events", 31: "Art, Theatre & Culture" },
        familyCategories: [24],
    },
    {
        id: "dalycity",
        town: "Daly City",
        name: "City of Daly City",
        baseUrl: "https://www.dalycity.org",
        categories: { 14: "Main Calendar", 22: "Library", 27: "Recreation" },
    },
    {
        id: "napa",
        town: "Napa",
        name: "City of Napa",
        baseUrl: "https://www.cityofnapa.org",
        categories: { 35: "Parks and Recreation Special Events", 54: "City Events" },
    },
    {
        id: "sfrecpark",
        town: "San Francisco",
        name: "San Francisco Recreation and Parks",
        baseUrl: "https://sfrecpark.org",
        categories: {
            14: "Main Calendar", 22: "Golden Gate Park", 30: "Mobile Rec", 37: "JFK Promenade Calendar",
            39: "EcoCenter Public Programs", 42: "Sunset Dunes",
        },
        // Mobile Rec brings play equipment and games to parks and street fairs
        familyCategories: [30],
    },
    {
        id: "dublin",
        town: "Dublin",
        name: "City of Dublin",
        baseUrl: "https://www.dublin.ca.gov",
        layout: "modern",
        // The library (29) is Alameda County Library, read from BiblioCommons
        categories: { 14: "Main City Calendar", 23: "Parks & Community Services" },
    },
    {
        id: "morganhill",
        town: "Morgan Hill",
        name: "City of Morgan Hill",
        baseUrl: "https://www.morganhill.ca.gov",
        // The government calendar also lists Santa Clara County Library events (BiblioCommons)
        categories: { 44: "Centennial Recreation Center Calendar", 46: "Parks & Recreation Calendar" },
    },
    {
        id: "richmond",
        town: "Richmond",
        name: "City of Richmond",
        baseUrl: "https://www.ci.richmond.ca.us",
        // The Richmond Public Library's storytimes are on the city calendar
        categories: { 17: "Library", 34: "Community Events", 58: "Recreation" },
    },
    {
        id: "sanbruno",
        town: "San Bruno",
        name: "City of San Bruno",
        baseUrl: "https://www.sanbruno.ca.gov",
        categories: { 14: "Main Calendar", 24: "Library Events & Programs" },
    },
    {
        id: "sananselmo",
        town: "San Anselmo",
        name: "Town of San Anselmo",
        baseUrl: "https://www.townofsananselmo.org",
        categories: { 22: "Library Calendar" },
    },
    {
        id: "sthelena",
        town: "St. Helena",
        name: "City of St. Helena",
        baseUrl: "https://www.cityofsthelena.gov",
        categories: { 14: "Main Calendar", 26: "Library Events", 27: "Parks & Recreation Events" },
    },
].map((c) => ({ crawlDelaySec: 10, layout: "classic", familyCategories: [], eventPages: [], ...c }));

/** Days of events read per sync (the sync stores the next 60 days). */
const DAYS = 60;

const CANCELLED = /\bcancel+ed\b|\bpostponed\b/i;
// Calendar entries that are not public activities for families
const NOT_AN_ACTIVITY = /\bmeeting\b|commission|committee|\bcouncil\b|\bboard\b|hearing|office hours|\bclosed\b|closure|deadline|^last day\b|volunteer|clean-?up|blood drive|evaluation/i;
// Programs for grown-ups and older children ("Golden Age Matinee" is for seniors), and
// drop-off nights ("Parents' Night Out")
const GROWN_UP = /\badults?\b|senior|golden age|\b(50|55|18|21)\s*\+|\bteens?\b|\btweens?\b|grades?\s*(?:[6-9]|1[0-2])\b|\bwine\b|\bbrews?\b|\bbeer\b|cocktail|happy hour|improv|comedy|book club|support group|caregiver|night out/i;
// Title words for young children or families. "Kids' Indoor Play Space", "Pre-K: Gratitude
// Gathering", "Trunk or Treat", "Photos with Santa at Magical Bridge", "Crawl-O-Ween", ...
const BABY_TODDLER = /\bbab(y|ies)\b|toddler|infant/i;
const PRE_K = /\bpre-?k\b|pre-?school/i;
const FAMILY_FRIENDLY = new RegExp([
    "\\bfamil(y|ies)\\b", "\\bkids?\\b", "\\bchild(ren)?\\b", "story ?time", "playground", "play ?(space|group)",
    "trunk[- ]or[- ]treat", "pumpkin", "\\bsanta\\b", "halloween", "o-?ween\\b", "spooktacular", "\\bboo at\\b",
    "egg hunt", "parade", "festival", "carnival", "puppet", "mobile rec", "d[ií]a de (los )?muertos",
    "day of the dead", "tree lighting", "lighting of the",
].join("|"), "i");
// A description saying who an event is for ("geared towards adults with ...")
const FOR_ADULTS = /\b(for|towards?) adults\b|\badults only\b/i;
// Events for pets ("Howl-O-Ween - Dog Costume Contest and Party")
const PETS = /\bdogs?\b|\bpets?\b|canine/i;
// Programs for people with disabilities are usually for teens and adults unless they say kids
const ADAPTIVE = /\badaptive\b/i;
// An age span, e.g. "Elf Workshop (1-9 Yrs)", "Ages 2-5"
const AGE_SPAN = /\bages?\s*(\d{1,2})\s*(?:-|–|to)\s*(\d{1,2})\b|\b(\d{1,2})\s*(?:-|–|to)\s*(\d{1,2})\s*(?:yrs?|years?)\b/i;

/** Youngest age ToddleGo is for is 0; programs whose minimum age is above this are left out. */
const MAX_MIN_AGE = 5;

/**
 * Decides whether a city calendar event suits young children, and the age range to show.
 * Only the title and category are used: CivicPlus calendars carry no audience labels.
 * @param {string} title
 * @param {{familyCategory?: boolean}} [opts] - familyCategory: the event is in one of the
 *   city's familyCategories, so it is kept unless the title rules it out.
 * @returns {{include: boolean, ageRange: string|null, ageRangeYears: number[]|null}}
 */
function classifyEvent(title, { familyCategory = false } = {}) {
    const no = { include: false, ageRange: null, ageRangeYears: null };
    if (NOT_AN_ACTIVITY.test(title) || GROWN_UP.test(title) || PETS.test(title)) return no;
    if (ADAPTIVE.test(title) && !/\bkids?\b|\bchild/i.test(title)) return no;

    const span = title.match(AGE_SPAN);
    if (span) {
        const [min, max] = (span[1] ? [span[1], span[2]] : [span[3], span[4]]).map(Number);
        if (min > MAX_MIN_AGE || max < min) return no;
        return { include: true, ageRange: `${min}-${max} years`, ageRangeYears: [min, max] };
    }
    const baby = BABY_TODDLER.test(title);
    const preK = PRE_K.test(title);
    if (baby && preK) return { include: true, ageRange: "0-5 years", ageRangeYears: [0, 5] };
    if (preK) return { include: true, ageRange: "3-5 years", ageRangeYears: [3, 5] };
    // Storytimes, "Baby Bounce", "Family Storytime": the library rules know their ages
    const library = classifyLibraryEvent([], [], title);
    if (library.include) return library;
    if (familyCategory || FAMILY_FRIENDLY.test(title)) return { include: true, ageRange: "All", ageRangeYears: null };
    return no;
}

const clean = (s) => excerpt(s, 200).replace(/\s+/g, " ").trim();

/**
 * Splits a CivicPlus location into the place, the room and the street address.
 * "Oak Hill Park & Community Center > Ballroom - 3005 Stone Valley Rd  Danville CA 94526"
 * gives place "Oak Hill Park & Community Center", room "Ballroom", address "3005 Stone
 * Valley Rd Danville CA 94526". The place can be empty (" - Mission St and Avalon Avenue ...")
 * or HTML ("<p>Civic Center Plaza</p> - 335 McAllister St, ...").
 * @returns {{place: string, room: string|null, address: string, town: string|null}}
 */
function parseLocation(location) {
    // The separator can start the text when the place is empty ("- Mission St ...")
    const text = ` ${String(location || "")}`;
    const sep = text.indexOf(" - ");
    const [placePart, addressPart] = sep >= 0 ? [text.slice(0, sep), text.slice(sep + 3)] : [text, ""];
    const [place, ...rooms] = clean(placePart).split(/\s+>\s+/);
    // The city follows the street after two or more spaces: "420 Front Street  Danville CA"
    const town = addressPart.match(/\s{2,}([A-Za-z][A-Za-z .]*?)\s+CA\b/);
    return { place: place || "", room: rooms.join(", ") || null, address: clean(addressPart), town: town ? town[1].trim() : null };
}

// Place names that are outdoors
const OUTDOOR = /\bpark\b|playground|plaza|grove|dunes|\bfield\b|garden|trail|beach|\bzoo\b|downtown|promenade|parking lot|\bfarm\b|\bstreets?\b|\bave(nue)?\b|\bblvd\b|\bway\b/i;

/**
 * The venue an event is at, to geocode when new: the place's name, or its street address
 * when the place has no name. Null when the location gives neither (the event is skipped).
 * Venues are found by name across all sources, so a name without its city gets one
 * ("Kennedy Park, Hayward"): otherwise every city's "Community Center" would be one venue.
 * @param {string|{place, room, address, town}} location - Free text, or its parts.
 */
function eventVenue(city, location) {
    const { place, room, address, town: addressTown } = typeof location === "object" && location ? location : parseLocation(location);
    // A place name over a sentence long is a pasted description, not a name
    const placeName = /[a-z]/i.test(place) && place.length <= 80 ? place : "";
    if (!placeName && !/\d|[a-z]{3}/i.test(address)) return null;
    const town = addressTown || city.town;
    // Judged on the place alone: a town name can have "Park" in it (Menlo Park)
    const outdoor = !room && OUTDOOR.test(placeName || address);
    if (!placeName) return { name: address.replace(/,?\s+CA\b.*$/, ""), room, outdoor, geocodeQuery: address };
    const name = placeName.toLowerCase().includes(town.toLowerCase()) ? placeName : `${placeName}, ${town}`;
    return { name, room, outdoor, geocodeQuery: address ? `${placeName}, ${address}` : `${name}, CA` };
}

/** Activity doc ID from the site's own event ID (each session has its own). */
const activityId = (cityId, uid) => `civicplus_${cityId}_${uid}`;

/**
 * Maps one calendar event to an activity, before venue and series are linked.
 * @param {Object} city - Entry from CIVICPLUS_CITIES.
 * @param {Object} event - From fetchAllEvents(): uid, summary, description, start, end,
 *   allDay, category (its name) and categoryId, and where it is: `place` ({place, room,
 *   address, town}) or `location` (free text). Optional: eventUrl, cost, registrationUrl.
 * @returns {null|{activityId, activity, venue, cancelled?}} null when the event is not for
 *   young children or cannot be placed; { cancelled: true } when the city marked it
 *   cancelled, so a stored copy can be marked cancelled.
 */
function buildActivity(city, event, { nowSec }) {
    const title = clean(event.summary);
    if (!title || !/^[\w-]+$/.test(event.uid)) return null;
    const id = activityId(city.id, event.uid);
    if (CANCELLED.test(title) || event.status === "CANCELLED") return { activityId: id, activity: null, cancelled: true };

    const familyCategory = city.familyCategories.includes(Number(event.categoryId));
    const audience = classifyEvent(title, { familyCategory });
    if (!audience.include) return null;
    if (!Number.isFinite(event.start)) return null;
    const venue = eventVenue(city, event.place || event.location);
    if (!venue) return null;
    // Senior centers' events and ones described as for adults are not for young children
    if (/\bsenior center\b/i.test(venue.name) || FOR_ADULTS.test(excerpt(event.description, 600))) return null;

    // An all-day event's DTEND is the next day; show it as the day it is on
    const listedEnd = event.allDay ? event.start + 24 * 60 * 60 - 60 : event.end;
    const { endTime, durationMinutes, durationEstimated } = sessionDuration(title, event.start, listedEnd);
    // The description is either the event page's URL or the event's text
    const description = /^https?:\/\/\S+$/.test(event.description) ? null : excerpt(event.description) || null;
    const library = /librar/i.test(venue.name) || /librar/i.test(event.category || "");

    const activity = {
        title,
        venue: venue.name,
        description,
        startTime: event.start,
        endTime,
        durationMinutes,
        durationEstimated,
        isAllDay: event.allDay,
        ageRange: audience.ageRange,
        age_range: audience.ageRangeYears,
        // Most city calendars list no prices; only say free when the title or price does
        isFree: /\bfree\b/i.test(title) || /^free\b/i.test(event.cost || ""),
        cost: event.cost && !/^free\b/i.test(event.cost) ? event.cost : null,
        requiresBooking: Boolean(event.registrationUrl),
        registrationUrl: event.registrationUrl || null,
        locationDetails: venue.room,
        isVirtual: false,
        isIndoor: !venue.outdoor,
        sourceUrl: event.eventUrl || `${city.baseUrl}/Calendar.aspx?EID=${event.uid}`,
        source: "civicplus",
        sourceEventId: event.uid,
        tenant: city.id,
        venueType: library ? "library" : venue.outdoor ? "park" : "community_center",
        tags: event.category ? [event.category] : [],
        category: library ? "Library Program" : "City Event",
        lastVerifiedAt: nowSec,
        // Remove from the app shortly after the event ends (Firestore TTL on expireAt)
        expireAt: new Date((endTime + 10 * 60) * 1000),
    };
    return { activityId: id, activity, venue: { name: venue.name, geocodeQuery: venue.geocodeQuery } };
}

const MONTHS = ["january", "february", "march", "april", "may", "june", "july", "august", "september", "october", "november", "december"];
const pad = (n) => String(n).padStart(2, "0");
/** Lines of text in an HTML fragment (a line per <br>), without the clipping excerpt() does. */
const lines = (html) => decodeEntities(String(html || "").replace(/&(nbsp|thinsp);/g, " ").replace(/<br\s*\/?>/gi, "\n").replace(/<[^>]+>/g, " "))
    .replace(/[  ﻿]/g, " ").split("\n").map((l) => l.replace(/\s+/g, " ").trim()).filter(Boolean);
/** Text of an HTML fragment on one line. */
const text = (html) => lines(html).join(", ");
const first = (html, re) => (String(html).match(re) || [])[1] || "";

/** "December 11, 2026" (anywhere in the text) to "2026-12-11"; null when there is none. */
function parseLongDate(s) {
    const m = String(s || "").match(/([A-Z][a-z]+)\.?\s+(\d{1,2}),?\s+(\d{4})/);
    const month = m ? MONTHS.indexOf(m[1].toLowerCase()) : -1;
    return month < 0 ? null : `${m[3]}-${pad(month + 1)}-${pad(m[2])}`;
}

/** "4:00 PM", "10:00AM" or "5 pm" (anywhere in the text) to "16:00"; null when there is none. */
function parseClock(s) {
    const m = String(s || "").match(/(\d{1,2})(?::(\d\d))?\s*([ap])\.?m\b/i);
    if (!m) return null;
    const hour = (Number(m[1]) % 12) + (m[3].toLowerCase() === "p" ? 12 : 0);
    return `${pad(hour)}:${m[2] || "00"}`;
}

/**
 * Start and end of an event on `date` ("2026-12-11") from its time text: "4:00 PM - 5:30 PM",
 * "8:00 AM - December 11, 2026, 5:00 PM" (ends on another day), or no time at all (all day).
 * @returns {{start: number, end: number|undefined, allDay: boolean}}
 */
function parseTimes(date, timeText) {
    const [from, ...rest] = String(timeText || "").split(/\s+[-–]\s+/);
    const to = rest.join(" - ");
    const startClock = parseClock(from);
    if (!startClock) return { start: pacificToSec(`${date} 00:00:00`), end: undefined, allDay: true };
    const endClock = parseClock(to);
    const end = endClock ? pacificToSec(`${parseLongDate(to) || date} ${endClock}:00`) : undefined;
    return { start: pacificToSec(`${date} ${startClock}:00`), end, allDay: false };
}

/**
 * Events on a classic calendar list page (/calendar.aspx?view=list). Each category is a
 * `<div id="CID24" class="calendar">` with its events as list items carrying schema.org
 * microdata.
 */
function parseClassicList(html) {
    const events = [];
    const sections = String(html).split(/<div id="CID(\d+)" class="calendar">/).slice(1);
    for (let i = 0; i < sections.length; i += 2) {
        const categoryId = Number(sections[i]);
        const category = text(first(sections[i + 1], /<h2 class="title">([\s\S]*?)<\/h2>/));
        for (const item of sections[i + 1].split(/<li>/).slice(1)) {
            const uid = first(item, /id="eventTitle_(\d+)"/);
            const startIso = first(item, /itemprop="startDate"[^>]*>([^<]+)</);
            if (!uid || !startIso) continue;
            const date = startIso.slice(0, 10);
            // "December 11, 2026, 4:00 PM - 5:30 PM": the text after the first date is the times
            const dateText = text(first(item, /<div class="date">([\s\S]*?)<\/div>/));
            const { start, end, allDay } = parseTimes(date, dateText.replace(/^[A-Z][a-z]+\.?\s+\d{1,2},?\s+\d{4},?\s*/, ""));
            const placeHtml = first(item, /itemprop="location"[^>]*>([\s\S]*?)<\/div>/);
            // A place nobody named is listed as "Event Location"
            const [place, ...rooms] = text(first(placeHtml, /itemprop="name">([\s\S]*?)<\/span>/)).replace(/^Event Location$/i, "").split(/\s+>\s+/);
            const street = text(first(placeHtml, /itemprop="streetAddress">([\s\S]*?)<\/span>/));
            const town = text(first(placeHtml, /itemprop="addressLocality">([\s\S]*?)<\/span>/));
            const zip = text(first(placeHtml, /itemprop="postalCode">([\s\S]*?)<\/span>/));
            events.push({
                uid,
                summary: text(first(item, /itemprop="name">([\s\S]*?)<\/span>/)),
                description: first(item, /itemprop="description">([\s\S]*?)<\/p>/),
                start, end, allDay, status: "", category, categoryId,
                // Without a street the town and ZIP code say nothing about where it is
                place: { place: place || "", room: rooms.join(", ") || null, address: street ? `${street} ${town} CA ${zip}`.trim() : "", town: town || null },
            });
        }
    }
    return events;
}

/**
 * Events on a modern calendar list page (/m/calendar?view=List): a section per day, each
 * event a list item with its title, time, place name and category. The address is on the
 * event's own page (see parseModernDetail).
 */
function parseModernList(html, city) {
    const events = [];
    const days = String(html).split(/id="calendar-events-header-(\d{4}-\d{2}-\d{2})"/).slice(1);
    const categoryIds = Object.fromEntries(Object.entries(city.categories).map(([id, name]) => [name.toLowerCase(), Number(id)]));
    for (let i = 0; i < days.length; i += 2) {
        const date = days[i];
        for (const item of days[i + 1].split(/<li id="event-/).slice(1)) {
            const uid = first(item, /^(\d+)"/);
            if (!uid) continue;
            const details = item.replace(/<svg[\s\S]*?<\/svg>/g, "");
            const timeText = text(first(details, /<div class="fw-bold d-flex gap-1 text-break">([\s\S]*?)<\/div>/));
            const category = text(first(details, /<div class="badge[^"]*">([\s\S]*?)<\/div>/));
            events.push({
                uid,
                summary: text(first(item, /<h3[^>]*>([\s\S]*?)<\/h3>/)),
                description: first(item, /<div class="redesign-text[^"]*">([\s\S]*?)<\/div>/),
                ...parseTimes(date, timeText), status: "", category,
                categoryId: categoryIds[category.toLowerCase()] ?? null,
                place: { place: text(first(details, /class="calendar-location-content">([\s\S]*?)<\/div>/)), room: null, address: "", town: null },
                eventUrl: `${city.baseUrl}/m/calendar/event/detail/${uid}`,
            });
        }
    }
    return events;
}

/** "18988 Lake Chabot Road, Castro Valley CA 94546" to its street address and town. */
function splitAddress(s) {
    const address = text(s).replace(/\s*,\s*/g, ", ").replace(/^, /, "");
    const town = address.match(/,\s*([A-Za-z][A-Za-z .]*?),?\s+CA\b/);
    return { address: address.replace(/,/g, ""), town: town ? town[1].trim() : null };
}

/** The address, description, price and sign-up link on a modern calendar's event page. */
function parseModernDetail(html) {
    const page = String(html);
    const sidebar = first(page, /<div class="col event-detail-sidebar">([\s\S]*?)<hr/);
    const cost = text(sidebar).match(/\$\d[\d,.]*(?:\s*-\s*\$\d[\d,.]*)?|\bfree\b/i);
    const body = page.split(/<div class="redesign-text fr-view mb-4">/)[1];
    return {
        ...splitAddress(first(page, /href="https?:\/\/maps\.google\.com\/maps\?q=[^"]*"[^>]*>([\s\S]*?)<\/a>/)),
        description: body ? body.split(/<footer|<\/main>|<hr/)[0] : "",
        cost: cost ? cost[0] : null,
        registrationUrl: decodeEntities(first(sidebar, /<a class="link-initially-underlined" href="(https?:[^"]+)"/)) || null,
    };
}

/**
 * Events on a page a site wrote by hand: a heading with the event's name, then a paragraph
 * with the date, the time and the place on a line each ("Saturday, January 30, 2027 /
 * 10:00AM - 11:30AM / Sorensdale Recreation Center, 275 Goodwin Street, Hayward, CA 94544"),
 * then its description. Headings that are not followed by a date are not events.
 * @param {{path: string, category: string, categoryId: number}} page
 */
function parseEventPage(html, city, page) {
    const events = [];
    const url = `${city.baseUrl}${page.path}`;
    for (const block of String(html).split(/<h2[^>]*>/).slice(1)) {
        // A script ends the page's own text; what follows is the site's furniture
        const [heading, rest = ""] = block.split(/<script/)[0].split(/<\/h2>/);
        const summary = text(heading);
        const [dateLine, timeLine = "", placeLine = ""] = lines(first(rest, /<p[^>]*>([\s\S]*?)<\/p>/));
        const date = parseLongDate(dateLine);
        if (!summary || !date) continue;
        const [place, ...addressParts] = placeLine.split(",");
        const after = rest.split(/<\/p>/).slice(1).join("</p>");
        events.push({
            // The page has no event IDs: the name and day identify a session
            uid: `page-${summary.toLowerCase().replace(/[^a-z0-9]+/g, "-").replace(/^-|-$/g, "")}-${date.replace(/-/g, "")}`,
            summary,
            description: after,
            ...parseTimes(date, timeLine), status: "", category: page.category, categoryId: page.categoryId,
            place: { place: place.trim(), room: null, ...splitAddress(addressParts.length ? `, ${addressParts.join(",")}` : "") },
            eventUrl: url,
            registrationUrl: decodeEntities(first(after, /<a href="(https?:[^"]+)"[^>]*>\s*(?:<[^>]+>\s*)*Register/i)) || null,
        });
    }
    return events;
}

/** The classic calendar's list page for one month and the city's categories. */
const classicListUrl = (city, year, month) =>
    `${city.baseUrl}/calendar.aspx?view=list&year=${year}&month=${month}&CID=${Object.keys(city.categories).join(",")}`;

/** The modern calendar's list page for a range of days ("MM/dd/yyyy") and the city's categories. */
const modernListUrl = (city, from, to) =>
    `${city.baseUrl}/m/calendar?view=List&cat=${Object.keys(city.categories).join(",")}` +
    `&startDate=${encodeURIComponent(from)}&endDate=${encodeURIComponent(to)}`;

/** Pacific calendar dates ({year, month, day}) from `nowSec` to DAYS days later. */
function dateRange(nowSec) {
    const at = (sec) => {
        const [year, month, day] = new Intl.DateTimeFormat("en-CA", { timeZone: "America/Los_Angeles" })
            .format(new Date(sec * 1000)).split("-").map(Number);
        return { year, month, day };
    };
    return { from: at(nowSec), to: at(nowSec + DAYS * 24 * 60 * 60) };
}

/** Whether an event would be kept, so only those have their own page read. */
const wanted = (city, e) => !CANCELLED.test(e.summary) &&
    classifyEvent(e.summary, { familyCategory: city.familyCategories.includes(Number(e.categoryId)) }).include;

/**
 * Reads a city's calendar pages for the next DAYS days, and its event pages, one request at
 * a time with the crawl delay between them. An event listed twice is kept once; an event on
 * an event page that the calendar also has (same name and day) comes from the calendar.
 * @returns {Promise<{events: Object[], complete: boolean}>} complete is false when a page
 *   failed, so callers do not treat its events as removed.
 */
async function fetchAllEvents(city, { fetchImpl = fetch, sleep, nowSec = Math.floor(Date.now() / 1000) } = {}) {
    const wait = sleep || ((ms) => new Promise((r) => setTimeout(r, ms)));
    let requests = 0;
    /** The page's HTML, or null when the request failed. */
    const get = async (url) => {
        if (requests++ > 0) await wait(city.crawlDelaySec * 1000);
        try {
            const res = await fetchImpl(url, { headers: { "User-Agent": USER_AGENT, Accept: "text/html" }, signal: AbortSignal.timeout(30000) });
            if (res.ok) return await res.text();
            console.warn(`⚠️ ${city.id} ${url}: HTTP ${res.status}`);
        } catch (e) {
            console.warn(`⚠️ ${city.id} ${url}: ${e.message}`);
        }
        return null;
    };

    const events = [];
    const seen = new Set();
    const add = (list) => list.forEach((e) => {
        if (!seen.has(e.uid)) {
            seen.add(e.uid);
            events.push(e);
        }
    });
    let complete = true;
    let calendarPages = 0;
    const { from, to } = dateRange(nowSec);

    if (city.layout === "modern") {
        const day = (d) => `${pad(d.month)}/${pad(d.day)}/${d.year}`;
        const html = await get(modernListUrl(city, day(from), day(to)));
        if (html === null) {
            complete = false;
        } else {
            calendarPages++;
            add(parseModernList(html, city));
            // The address is on each event's page; sessions of one event at one place share it
            const details = new Map();
            for (const e of events.filter((ev) => wanted(city, ev))) {
                const key = `${e.summary} | ${e.place.place}`;
                if (!details.has(key)) {
                    const page = await get(e.eventUrl);
                    details.set(key, page === null ? null : parseModernDetail(page));
                }
                const d = details.get(key);
                if (!d) continue; // placed by name alone
                e.place = { ...e.place, address: d.address, town: d.town };
                e.description = d.description || e.description;
                e.cost = d.cost;
                e.registrationUrl = d.registrationUrl;
            }
        }
    } else {
        for (let y = from.year, m = from.month; y < to.year || (y === to.year && m <= to.month); m === 12 ? (y++, m = 1) : m++) {
            const html = await get(classicListUrl(city, y, m));
            if (html === null) {
                complete = false;
            } else {
                calendarPages++;
                add(parseClassicList(html));
            }
        }
    }
    if (calendarPages === 0) throw new Error(`${city.id}: every calendar page failed`);

    const listed = new Set(events.map((e) => `${e.summary.toLowerCase()} | ${e.start}`));
    for (const page of city.eventPages) {
        const html = await get(`${city.baseUrl}${page.path}`);
        if (html === null) {
            complete = false;
            continue;
        }
        add(parseEventPage(html, city, page).filter((e) => !listed.has(`${e.summary.toLowerCase()} | ${e.start}`)));
    }
    return { events, complete };
}

/** Whether an activity scraped from `url` (by the Gemini jobs) is covered by this city's calendar. */
function isSupersededUrl(url, city) {
    let host;
    try {
        host = new URL(url).host.toLowerCase().replace(/^www\./, "");
    } catch (e) {
        return false;
    }
    return host === new URL(city.baseUrl).host.replace(/^www\./, "");
}

module.exports = {
    CIVICPLUS_CITIES,
    USER_AGENT,
    classifyEvent,
    parseLocation,
    eventVenue,
    activityId,
    buildActivity,
    parseTimes,
    parseClassicList,
    parseModernList,
    parseModernDetail,
    parseEventPage,
    classicListUrl,
    modernListUrl,
    fetchAllEvents,
    isSupersededUrl,
};
