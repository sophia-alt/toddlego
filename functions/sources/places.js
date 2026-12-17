// Permanent destinations only. Never infer hours or age ranges from a program.
const { enabledSites } = require("./tec");
const { enabledParks } = require("./skyzone");
const nps = require("./nps.json");

// Reviewed against the December 2026 repository snapshot. New calendar tenants
// need a separate review before being suggested as standalone destinations.
const destinations = {
    fairyland: ["Oakland", "Theme park"],
    omca: ["Oakland", "Museum"],
    curiodyssey: ["San Mateo", "Museum"],
    envvolunteers: ["Palo Alto", "Nature center"],
    fremont: ["Fremont", "Trampoline park"],
    "concord-ca": ["Concord", "Trampoline park"],
    vacaville: ["Vacaville", "Trampoline park"],
};

function places() {
    const rows = nps.places.map(({ id, city, tags, sourceUrl, ...venue }) => ({
        venue, source: "nps", id, sourceUrl, year: nps.year, tags, city, indoor: false,
    }));
    for (const { id, venue, baseUrl, isIndoor } of [...enabledSites(), ...enabledParks()]) {
        if (!Object.hasOwn(destinations, id)) continue;
        const [city, category] = destinations[id];
        rows.push({
            venue, id, city, tags: [category], year: 2026,
            source: baseUrl ? "tec" : "skyzone",
            sourceUrl: baseUrl || `https://www.skyzone.com/${id}/`,
            indoor: isIndoor ?? true,
        });
    }
    return rows;
}

module.exports = { places };
