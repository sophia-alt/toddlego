// Writes one tenant's mapped activities from a structured source (LibCal, Communico,
// CivicPlus) to Firestore: venues, weekly series, upserts, marking cancelled activities,
// and removal of unlisted and superseded ones.

const { db } = require("./helpers");
const { resolveVenue, venueLocationFields } = require("./venues");
const { linkSeries, seriesOccurrence } = require("./series");
const { writeQueue } = require("./writeQueue");

/** Only events in the next 60 days are stored; later runs pick up later ones. */
const HORIZON_SEC = 60 * 24 * 60 * 60;

/** Activities other jobs scraped with Gemini; replaced by structured sources they overlap. */
const SUPERSEDED_SOURCES = ["city_calendar", "web_scrape"];

/**
 * Fields for an activity the source listed on this run: when it was last confirmed, and
 * that it is on (it may have been marked cancelled by an earlier run and reinstated).
 */
function verifiedFields(nowSec) {
    return { lastVerifiedAt: nowSec, cancelled: false, cancelledAt: null };
}

/**
 * Marks stored activities the source now reports as cancelled, so the app can say so
 * instead of the activity silently disappearing. They stay until they expire after their
 * end time. Cancelled events that were never stored are ignored.
 * @param {Array} previousDocs - The tenant's stored activity docs.
 * @returns {number} How many were marked.
 */
function markCancelled(queue, previousDocs, cancelledIds, nowSec) {
    const stored = new Map(previousDocs.map((doc) => [doc.id, doc]));
    let marked = 0;
    for (const id of cancelledIds) {
        const doc = stored.get(id);
        if (!doc) continue;
        const data = doc.data();
        queue.set(doc.ref, {
            cancelled: true,
            // Keep the day it was first seen cancelled
            cancelledAt: data.cancelled && data.cancelledAt ? data.cancelledAt : nowSec,
            lastVerifiedAt: nowSec,
        }, { merge: true });
        marked++;
    }
    return marked;
}

/**
 * Removes upcoming activities from an earlier run that the source no longer lists (or that
 * this version's rules now leave out). Cancelled ones are kept: the source still lists them.
 * @returns {number} How many were removed.
 */
function removeUnlisted(queue, previousDocs, listedIds, cancelledIds, nowSec) {
    const keep = new Set([...listedIds, ...cancelledIds]);
    let removed = 0;
    for (const doc of previousDocs) {
        if (!keep.has(doc.id) && doc.data().startTime > nowSec) {
            queue.delete(doc.ref);
            removed++;
        }
    }
    return removed;
}

/** The tenant's stored activities. */
async function storedActivities(source, tenant) {
    const snap = await db.collection("activities")
        .where("source", "==", source)
        .where("tenant", "==", tenant)
        .get();
    return snap.docs;
}

/**
 * Sorts a source's mapped events into activities to store, cancelled IDs, and skipped.
 * @param {Array<null|{activityId, activity, venue, cancelled?}>} results - buildActivity output.
 */
function partition(results, nowSec) {
    const built = [];
    const cancelledIds = [];
    let skipped = 0;
    for (const b of results) {
        if (b && b.cancelled) {
            cancelledIds.push(b.activityId);
        } else if (!b || b.activity.endTime < nowSec || b.activity.startTime > nowSec + HORIZON_SEC) {
            skipped++;
        } else {
            built.push(b);
        }
    }
    return { built, cancelledIds, skipped };
}

/**
 * Stores one tenant's activities.
 * @param {Object} p
 * @param {string} p.source - Activity `source` field ("libcal", "communico").
 * @param {string} p.tenant
 * @param {Array} p.built - From partition(); each has activityId, activity and venue:
 *   {name, lat, lng, address} with known coordinates, or {name, geocodeQuery} for a venue
 *   to geocode when it is new.
 * @param {string[]} p.cancelledIds
 * @param {boolean} p.complete - Whether the source was read in full; unlisted upcoming
 *   activities are only removed after a complete read.
 * @param {number} p.nowSec
 * @param {(url: string) => boolean} [p.isSuperseded] - Whether a Gemini-scraped activity's
 *   source URL is covered by this tenant.
 * @param {string} [p.apiKey] - Google Maps key, for sources whose venues have no coordinates.
 * @param {Object} [p.budget] - Run budget from createRunBudget(), capping paid geocodes.
 */
async function storeActivities({ source, tenant, built, cancelledIds, complete, nowSec, isSuperseded, apiKey, budget }) {
    // Venues: coordinates from the source config when it has them; otherwise geocoded once per
    // new venue (later runs find it by name)
    const memo = new Map();
    const occurrences = [];
    let skipped = 0;
    for (const b of built) {
        const known = Number.isFinite(b.venue.lat) ? b.venue : undefined;
        const venue = await resolveVenue(b.venue.name, {
            memo, apiKey, budget, knownCoords: known, geocodeQuery: b.venue.geocodeQuery,
        });
        if (venue) occurrences.push({ ...b, resolved: venue });
        else skipped++;
    }

    const queue = writeQueue();
    const seriesLinks = await linkSeries(queue, occurrences.map((o) => o.weekly === false ? null : seriesOccurrence(o.resolved, {
        venueName: o.activity.venue,
        weekly: o.weekly,
        title: o.activity.title,
        startTime: o.activity.startTime,
        endTime: o.activity.endTime,
        durationEstimated: o.activity.durationEstimated,
        sourceUrl: o.activity.sourceUrl,
        ageRange: o.activity.ageRange,
    })));
    const seriesIds = new Set();
    occurrences.forEach((o, i) => {
        const series = seriesLinks[i];
        if (series) seriesIds.add(series.seriesId);
        queue.set(db.collection("activities").doc(o.activityId), {
            ...o.activity,
            ...venueLocationFields(o.resolved, o.activity.venue),
            ...verifiedFields(nowSec),
            seriesId: series ? series.seriesId : null,
            type: series ? "recurring" : "one_time",
            timing: {
                is_all_day: o.activity.isAllDay,
                start_time: o.activity.startTime,
                end_time: o.activity.endTime,
                recurrence: series ? series.rrule : null,
                business_hours: null,
            },
        }, { merge: true });
    });

    const previous = await storedActivities(source, tenant);
    const markedCancelled = markCancelled(queue, previous, cancelledIds, nowSec);

    // Unlisted events are only judged on a complete read, so a capped read never deletes
    // real events
    const removed = complete
        ? removeUnlisted(queue, previous, occurrences.map((o) => o.activityId), cancelledIds, nowSec)
        : 0;

    // Gemini-scraped activities that this source now covers
    let superseded = 0;
    for (const scraped of isSuperseded ? SUPERSEDED_SOURCES : []) {
        const snap = await db.collection("activities").where("source", "==", scraped).get();
        for (const doc of snap.docs) {
            if (isSuperseded(doc.data().sourceUrl || "")) {
                queue.delete(doc.ref);
                superseded++;
            }
        }
    }

    await queue.commit();
    return {
        upserted: occurrences.length,
        venues: new Set(occurrences.map((o) => o.resolved.venueId)).size,
        series: seriesIds.size,
        markedCancelled,
        removed,
        superseded,
        unresolvedVenues: skipped,
    };
}

module.exports = {
    HORIZON_SEC,
    partition,
    storeActivities,
    verifiedFields,
    markCancelled,
    removeUnlisted,
    storedActivities,
};
