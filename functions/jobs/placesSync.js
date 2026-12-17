// Manual import of reviewed snapshots. No scheduler or paid geocoding.
const { db, validateCoordinates } = require("../utils/helpers");
const { resolveVenue, normalizeVenueName } = require("../utils/venues");
const { places } = require("../sources/places");
const { FieldValue } = require("firebase-admin/firestore");

function validatePlaces(rows) {
    if (!rows.length) throw new Error("Refusing empty destination snapshot");
    const names = new Set();
    const ids = new Set();
    for (const { venue, sourceUrl, source, id, tags, year, city } of rows) {
        const name = normalizeVenueName(venue.name);
        const key = `${source}:${id}`;
        if (!name || names.has(name) || ids.has(key) || !city || !tags.length || !tags.every(Boolean) ||
            !Number.isInteger(year) || year > new Date().getUTCFullYear() ||
            new URL(sourceUrl).protocol !== "https:" || !validateCoordinates(venue.lat, venue.lng)) {
            throw new Error(`Review invalid or duplicate destination ${key}`);
        }
        names.add(name);
        ids.add(key);
    }
    return rows;
}

async function syncPlaces() {
    const rows = validatePlaces(places());
    const venues = db.collection("venues");
    const previous = await venues.where("outing.type", "==", "static").get();
    const seen = new Set();
    const batch = db.batch();
    for (const { venue, ...outing } of rows) {
        const { venueId } = await resolveVenue(venue.name, { knownCoords: venue });
        if (seen.has(venueId)) throw new Error(`Venue alias collision: ${venueId}`);
        seen.add(venueId);
        batch.update(venues.doc(venueId), { outing: { type: "static", ...outing } });
    }
    for (const doc of previous.docs) {
        if (!seen.has(doc.id)) batch.update(doc.ref, { outing: FieldValue.delete() });
    }
    await batch.commit();
    return seen.size;
}

module.exports = { syncPlaces, validatePlaces };
