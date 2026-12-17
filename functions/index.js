// Main index file - exports all Cloud Functions from separate job files

// Scraped event times have no UTC offset (e.g. "2026-10-12T10:30:00") and are
// local Bay Area times. Cloud Functions run in UTC, so pin the process timezone
// before any Date parsing happens; otherwise every event is shifted by 7-8 hours.
process.env.TZ = "America/Los_Angeles";

// Initialize Firebase Admin (only once)
const admin = require("firebase-admin");
if (!admin.apps.length) {
    admin.initializeApp();
}

// Import and re-export all scheduled functions
const { bibliocommonsRssSync } = require("./jobs/bibliocommonsRssSync");
const { tecEventsSync } = require("./jobs/tecEventsSync");
const { libcalEventsSync } = require("./jobs/libcalEventsSync");
const { communicoEventsSync } = require("./jobs/communicoEventsSync");
const { civicplusEventsSync } = require("./jobs/civicplusEventsSync");
const { skyzoneEventsSync } = require("./jobs/skyzoneEventsSync");
const { familyEventsSync } = require("./jobs/familyEventsSync");
const { feedbackEmailer } = require("./jobs/feedbackEmailer");
const { sourceHealthCheck } = require("./jobs/sourceHealthCheck");
// Note: eventbriteEventsFetcher removed - Eventbrite deprecated public search API in 2019
// No replacement API endpoint available. Using alternative data sources instead.
// Note: discoverCaliforniaLibraries (Google Places discovery, ~$15/run) removed - library
// branches now come from IMLS survey data via scripts/import_library_sources.py
// Note: the Gemini-based scrapers (dailyLibraryScraper, cityCalendarScraper,
// serperDevFetchAndFilterEvents, rssFeedParser) removed 2026-12. Together they supplied 69 of
// ~2,300 upcoming activities; the two sites behind 56 of those (Hayward and Livermore
// libraries) disallow crawlers. Every remaining source is a structured feed with no LLM.

// Export all functions
exports.bibliocommonsRssSync = bibliocommonsRssSync;
exports.tecEventsSync = tecEventsSync;
exports.libcalEventsSync = libcalEventsSync;
exports.communicoEventsSync = communicoEventsSync;
exports.civicplusEventsSync = civicplusEventsSync;
exports.skyzoneEventsSync = skyzoneEventsSync;
exports.familyEventsSync = familyEventsSync;
exports.feedbackEmailer = feedbackEmailer;
exports.sourceHealthCheck = sourceHealthCheck;
