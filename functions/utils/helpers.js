const admin = require("firebase-admin");
const { Client } = require("@googlemaps/google-maps-services-js");
const { sessionDuration } = require("./duration");

// Initialize Firebase Admin if not already initialized
if (!admin.apps.length) {
    admin.initializeApp();
}

const mapsClient = new Client({});
const db = admin.firestore();

/**
 * Per-run limits on paid API calls and wall-clock time.
 * Each job creates one at the start of a run and passes it to helpers that call paid APIs.
 * @param {{geocodeCalls: number, timeoutSeconds: number}} limits
 */
function createRunBudget({ geocodeCalls, timeoutSeconds }) {
    // Stop starting new work 2 minutes before the function timeout so the run can finish cleanly.
    const deadlineMs = Date.now() + (timeoutSeconds - 120) * 1000;
    return {
        geocodeCallsLeft: geocodeCalls,
        geocodeMisses: new Set(),
        outOfTime: () => Date.now() > deadlineMs,
        summary() {
            return `geocode calls left=${this.geocodeCallsLeft}`;
        },
    };
}

/**
 * Helper to check if cached coordinates are still fresh (less than 6 months old)
 */
const isCoordinatesCacheFresh = (timestamp) => {
    if (!timestamp) return false;
    const sixMonthsAgo = Date.now() - 180 * 24 * 60 * 60 * 1000;
    return timestamp > sixMonthsAgo;
};

/**
 * Dynamically fetches coordinates for any venue string using Google Maps.
 * Uses a local Firestore cache to minimize API calls.
 * @param {string} venueName - The name of the library or place.
 * @param {string} apiKey - Your Google Maps API Key.
 * @param {Object} [budget] - Run budget from createRunBudget(); limits paid geocoding calls.
 * @returns {Promise<Object>} { lat, lng, address, placeId }
 */
async function getDynamicCoordinates(venueName, apiKey, budget) {
    if (!venueName || typeof venueName !== 'string') {
        return { lat: null, lng: null, address: null };
    }

    // Normalize venue name and generate cache ID
    const normalizedName = String(venueName).trim().toLowerCase();
    if (!normalizedName) {
        return { lat: null, lng: null, address: null };
    }

    // Check cache first
    // Use a safe encoding that avoids special characters in Firestore doc IDs
    const cacheId = Buffer.from(normalizedName).toString("base64")
        .replace(/[\/+=]/g, '') // Remove characters that might cause issues
        .substring(0, 50);
    const cacheRef = db.collection("geocoding_cache").doc(cacheId);
    const cacheDoc = await cacheRef.get();

    if (cacheDoc.exists) {
        const cached = cacheDoc.data();
        if (isCoordinatesCacheFresh(cached.cachedAt)) {
            console.log(`✅ Cache hit for ${normalizedName}`);
            return {
                lat: cached.lat,
                lng: cached.lng,
                address: cached.address,
                placeId: cached.placeId || null,
            };
        }
    }

    // Already failed earlier in this run - don't pay for the same lookup again
    if (budget && budget.geocodeMisses.has(normalizedName)) {
        return { lat: null, lng: null, address: null };
    }

    // Each paid geocode request goes through here so the run budget is enforced
    const geocode = (address) => {
        if (budget) {
            if (budget.geocodeCallsLeft <= 0) return null;
            budget.geocodeCallsLeft--;
        }
        return mapsClient.geocode({ params: { address, key: apiKey } });
    };

    // Cache miss or expired - call API
    try {
        console.log(`🔎 Geocoding miss for ${normalizedName}`);

        // Add rate limiting: delay before geocoding to avoid hitting API limits
        await new Promise(resolve => setTimeout(resolve, 200)); // 200ms delay

        // Use original venueName for geocoding (preserves formatting that might help API)
        const geocodeQuery = typeof venueName === 'string' ? venueName.trim() : String(venueName);

        // First try with California constraint
        let response = await geocode(`${geocodeQuery}, California`);

        // If no results with California constraint, try without it (fallback)
        if (response && response.data.results.length === 0) {
            console.warn(
                `⚠️ No results for "${geocodeQuery}, California" - retrying without location constraint`,
            );
            response = await geocode(geocodeQuery);
        }

        if (!response) {
            console.warn(`⚠️ Geocoding budget exhausted - skipping ${normalizedName}`);
            return { lat: null, lng: null, address: null };
        }

        if (response.data.results.length > 0) {
            const result = response.data.results[0];
            const address = result.formatted_address;
            const lat = result.geometry.location.lat;
            const lng = result.geometry.location.lng;
            const placeId = result.place_id || null;
            const inCaliforniaArea =
                lat >= 32.5 && lat <= 42 && lng <= -114 && lng >= -124;

            if (!inCaliforniaArea) {
                console.warn(
                    `⚠️ Geocoded address is likely outside California: ${address}`,
                );
            }

            // Store in cache
            await cacheRef.set(
                {
                    venueName: normalizedName,
                    lat: lat,
                    lng: lng,
                    address: address,
                    placeId: placeId,
                    cachedAt: Date.now(),
                },
                { merge: true }
            );

            console.log(`📍 Geocoded ${normalizedName}: ${address}`);
            return {
                lat: lat,
                lng: lng,
                address: address,
                placeId: placeId,
            };
        }
    } catch (error) {
        const errorName = typeof venueName === 'string' ? venueName : 'unknown';
        console.error(
            `[Geocoding Error] Could not find: ${errorName}`,
            error.message,
        );
    }

    if (budget) budget.geocodeMisses.add(normalizedName);
    return { lat: null, lng: null, address: null };
}

/**
 * Validate coordinates are valid for saving to Firestore
 * @param {number} lat - Latitude
 * @param {number} lng - Longitude
 * @returns {boolean} True if coordinates are valid
 */
function validateCoordinates(lat, lng) {
    // Check if coordinates exist
    if (lat == null || lng == null || lat === undefined || lng === undefined) {
        return false;
    }

    // Check if coordinates are not the default (0, 0)
    if (lat === 0.0 && lng === 0.0) {
        return false;
    }

    // Validate coordinate ranges
    if (lat < -90 || lat > 90 || lng < -180 || lng > 180) {
        return false;
    }

    // Check if coordinates are valid numbers
    if (isNaN(lat) || isNaN(lng) || !isFinite(lat) || !isFinite(lng)) {
        return false;
    }

    return true;
}

/** "YYYY-MM-DD" for a Date in the process timezone (America/Los_Angeles). */
const toDateKey = (d) =>
    `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, "0")}-${String(d.getDate()).padStart(2, "0")}`;

/**
 * Parse date string into Date object, handling various formats
 * @returns {Date|null} Parsed date or null if invalid
 */
const parseDate = (dateStr) => {
    if (!dateStr || ["TBD", "ongoing", "TBA"].includes(dateStr)) return null;

    // Check if date string includes time (has T or space followed by time pattern)
    const hasTime = /T\d{2}:\d{2}/.test(dateStr) || /\s+\d{1,2}:\d{2}/.test(dateStr);

    // new Date("YYYY-MM-DD") is UTC midnight, which is the previous day in Pacific time,
    // so build date-only ISO strings from their parts as a local date instead.
    const isoDateOnly = String(dateStr).match(/^(\d{4})-(\d{2})-(\d{2})$/);
    let eventDate = isoDateOnly
        ? new Date(Number(isoDateOnly[1]), Number(isoDateOnly[2]) - 1, Number(isoDateOnly[3]))
        : new Date(dateStr);

    if (isNaN(eventDate.getTime())) {
        // Try parsing various formats
        const monthDayYear = dateStr.match(/(\w+)\s+(\d+),?\s+(\d{4})/i);
        if (monthDayYear) {
            eventDate = new Date(`${monthDayYear[1]} ${monthDayYear[2]}, ${monthDayYear[3]}`);
        }

        const slashDate = dateStr.match(/(\d{1,2})[\/\-](\d{1,2})[\/\-](\d{2,4})/);
        if (slashDate && isNaN(eventDate.getTime())) {
            const year = slashDate[3].length === 2 ? `20${slashDate[3]}` : slashDate[3];
            eventDate = new Date(`${year}-${slashDate[1].padStart(2, '0')}-${slashDate[2].padStart(2, '0')}`);
        }

        const monthDay = dateStr.match(/(\w+)\s+(\d+)/i);
        if (monthDay && isNaN(eventDate.getTime())) {
            const currentYear = new Date().getFullYear();
            eventDate = new Date(`${monthDay[1]} ${monthDay[2]}, ${currentYear}`);
            if (eventDate.getTime() < Date.now() - 7 * 24 * 60 * 60 * 1000) {
                eventDate = new Date(`${monthDay[1]} ${monthDay[2]}, ${currentYear + 1}`);
            }
        }

        if (isNaN(eventDate?.getTime())) {
            return null;
        }
    }

    // If date was parsed without time, set to noon (12:00 PM) local time to avoid timezone issues
    // This is safer than midnight which can cause timezone conversion problems
    if (!hasTime) {
        // Get date components and set to noon local time
        const year = eventDate.getFullYear();
        const month = eventDate.getMonth();
        const day = eventDate.getDate();
        eventDate = new Date(year, month, day, 12, 0, 0); // Noon local time
    }

    return eventDate;
};

module.exports = {
    createRunBudget,
    getDynamicCoordinates,
    toDateKey,
    sessionDuration,
    parseDate,
    validateCoordinates,
    db,
};
