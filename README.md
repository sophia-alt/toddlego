# ToddleGo - Toddler Activity Finder

A comprehensive Flutter application (Android and web) that helps parents find activities for toddlers (ages 0-4) in California, with a focus on the Bay Area. The app combines real-time location-based filtering with automated event discovery from multiple sources.

🚀 **Try it in your browser:** [toddlego-81c25.web.app/app](https://toddlego-81c25.web.app/app/)

🌐 **Project page:** [toddlego-81c25.web.app](https://toddlego-81c25.web.app/)

---

## 📋 Table of Contents

- [Project Overview](#project-overview)
- [Architecture](#architecture)
- [Code Structure](#code-structure)
- [Design Decisions](#design-decisions)
- [Data Models](#data-models)
- [API Integrations](#api-integrations)
- [Features](#features)
- [Configuration](#configuration)
- [Deployment](#deployment)
- [Development Workflow](#development-workflow)

---

## 🎯 Project Overview

**ToddleGo** is a Flutter app (Android and web) that shows toddler-friendly events near you, gathered from public libraries, city and park district calendars, and museums. The app provides:

- **Nearby activities** for today, tomorrow, this week or next week, within 5, 10 or 20 miles of your location or a city you pick
- **Filters** for age (0-2, 2-4) and indoor only
- **Practical detail on every activity**: how long it lasts, the drive time, whether you'd arrive late, walk-in or registration
- **A weekly schedule** of programs that repeat every week
- **Saved activities** and an "Add to Google Calendar" button
- **Trustworthy listings**: cancelled sessions are shown as cancelled, and each activity says when it was last checked against the organizer's calendar
- **Automated data collection** via daily cloud functions that read each calendar platform's structured feed
- **Source monitoring** that emails the team when a source breaks

### Target Audience
Parents and caregivers looking for activities for children aged 0-4 years in California, with primary focus on the San Francisco Bay Area.

### Tech Stack
- **Frontend**: Flutter (Dart 3.10.4+)
- **Backend**: Firebase (Firestore, Cloud Functions, Hosting)
- **Data Pipeline**: Structured adapters for BiblioCommons, LibCal, Communico, CivicPlus, The Events Calendar, Sky Zone and family calendars (no LLM)
- **APIs**: Google Maps (geocoding new venues)

---

## 🏗️ Architecture

### High-Level Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                     Flutter Mobile App                       │
│  (Android, Web)                                              │
│                                                              │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐     │
│  │  Screens     │  │  Filters     │  │  Models      │     │
│  │  & widgets   │  │  & queries   │  │              │     │
│  └──────────────┘  └──────────────┘  └──────────────┘     │
└───────────────────────┬──────────────────────────────────────┘
                        │
                        │ Geohash queries near the user
                        ▼
┌─────────────────────────────────────────────────────────────┐
│                    Firebase Backend                          │
│                                                              │
│  ┌────────────────────────────────────────────────────┐    │
│  │              Firestore Database                     │    │
│  │  activities · venues · series · source_health       │    │
│  │  feedback · geocoding_cache                         │    │
│  └────────────────────────────────────────────────────┘    │
│                                                              │
│  ┌────────────────────────────────────────────────────┐    │
│  │          Cloud Functions (Node.js)                  │    │
│  │                                                      │    │
│  │  • bibliocommonsRssSync   • libcalEventsSync        │    │
│  │  • communicoEventsSync    • civicplusEventsSync     │    │
│  │  • tecEventsSync          • skyzoneEventsSync       │    │
│  │                           (all daily)               │    │
│  │  • sourceHealthCheck (daily) • feedbackEmailer      │    │
│  └────────────────────────────────────────────────────┘    │
└───────────────────────┬──────────────────────────────────────┘
                        │
                        │ Daily syncs of structured feeds
                        ▼
┌─────────────────────────────────────────────────────────────┐
│              External Data Sources                           │
│                                                              │
│  • Library calendars: BiblioCommons, LibCal, Communico      │
│  • City and park district calendars: CivicPlus              │
│  • Museums and parks: The Events Calendar                   │
│  • Farm, museum and garden calendars: JSON-LD and TEC       │
│  • Trampoline parks: Sky Zone timetables                    │
│  • Google Maps API (geocoding new venues)                   │
└─────────────────────────────────────────────────────────────┘
```

### Three-Tier Architecture

1. **Presentation Layer** (Flutter App)
   - UI components and user interaction
   - Location services
   - Real-time data streaming
   - State management

2. **Application Layer** (Firebase Cloud Functions)
   - Daily syncs from calendar platforms
   - Venue and weekly-series linking
   - Source health tracking and alerts

3. **Data Layer** (Firestore)
   - Activities, venues and weekly series
   - Per-source health records
   - Geocoding cache

---

## 📁 Code Structure

### Project Directory Layout

```
apps/toddlego/
├── lib/                          # Flutter application source code
│   ├── main.dart                # App entry point
│   ├── screens/                 # Home, activity detail, saved, settings, feedback
│   ├── widgets/                 # Activity card, city picker, shared components
│   ├── models/                  # Activity and weekly series
│   ├── filters.dart             # Filters, time and trip status, display formatting
│   ├── nearby_queries.dart      # Geohash queries for activities and series near a point
│   ├── favorites.dart           # Saved activities, kept on the device
│   └── firebase_options.dart    # Firebase configuration (generated)
│
├── functions/                    # Firebase Cloud Functions
│   ├── index.js                 # Exports every function
│   ├── jobs/                    # One scheduled job per calendar platform, plus alerts and feedback email
│   ├── sources/                 # Platform adapters: fetch a feed and map it to activities
│   ├── utils/                   # Venues, weekly series, source health, shared sync logic
│   ├── test/                    # Offline tests with recorded fixtures
│   └── package.json             # Node.js dependencies
│
├── scripts/                      # Python utilities
│   ├── import_library_sources.py # Library systems and branches from IMLS survey data
│   ├── delete_activities.py     # Utility to delete activities
│   ├── deploy_web.sh            # Build and publish the web app
│   ├── requirements.txt         # Python dependencies
│   └── service-account-key.json # Firebase Admin SDK key (not committed)
│
├── android/                      # Android platform-specific code
├── ios/                          # iOS platform-specific code
├── web/                          # Web platform-specific code
├── macos/                        # macOS platform-specific code
├── linux/                        # Linux platform-specific code
├── windows/                      # Windows platform-specific code
│
├── test/                         # Unit and widget tests
│
├── pubspec.yaml                  # Flutter dependencies
├── firebase.json                 # Firebase configuration
├── analysis_options.yaml         # Dart/Flutter linting rules
└── README.md                     # This file
```

### Detailed Code Organization

#### Frontend (`lib/`)

- **`main.dart`**: initializes Firebase, loads saved activities, and starts the app. On wide screens the phone layout is centered.
- **`screens/home_screen.dart`**: the "Near you" list. Finds the device location (or uses a picked city), loads activities for the next 14 days around it, and applies the filters.
- **`screens/activity_detail_screen.dart`**: one activity, with its address, drive advice, map link, calendar button and source link.
- **`screens/saved_screen.dart`**: activities saved with the heart.
- **`weekly_schedule_screen.dart`**: programs that repeat every week, by weekday.
- **`screens/settings_screen.dart`**, **`screens/feedback_screen.dart`**: default filters and city; in-app feedback with debugging context.
- **`filters.dart`**: filter rules and everything shown about time: "Upcoming · in 25 min", "Ongoing", "Ended", "Cancelled", and whether leaving now is worth the drive.
- **`nearby_queries.dart`**, **`geohash.dart`**: geohash range queries so only nearby documents are read.
- **`models/activity.dart`**: the `Activity` model and `Activity.fromFirestore()`.

#### Backend (`functions/`)

See [PIPELINE_SETUP.md](PIPELINE_SETUP.md) for the full source list, schedules, and how to add a source.

**Sync jobs** (`functions/jobs/`, each daily): `bibliocommonsRssSync`, `tecEventsSync`, `libcalEventsSync`, `communicoEventsSync`, `civicplusEventsSync`, `skyzoneEventsSync`. Each one:
- reads every configured library, site or city through its platform adapter in `functions/sources/`,
- keeps events for young children in the next 60 days,
- resolves the venue (`utils/venues.js`) and links weekly sessions into a series (`utils/series.js`),
- stamps each event it found with `lastVerifiedAt`, marks events the source has cancelled, and removes ones it no longer lists,
- records how the run went in `source_health` (`utils/sourceHealth.js`).

**Other functions**:
- `sourceHealthCheck` (daily): emails the team when a source stops running, fails or returns no events twice in a row, or when upcoming activities drop by half.
- `feedbackEmailer`: emails each in-app feedback report to the team inbox.

#### Scripts (`scripts/`)

- **`import_library_sources.py`**: Builds `library_systems` and `library_branches` from the IMLS Public Libraries Survey
- **`delete_activities.py`**: Utility to clean up the activities collection
- **`deploy_web.sh`**: Builds the web app and publishes it under `/app`

---

## 🎨 Design Decisions

### 1. **One-Time Queries Near the User**

**Decision**: Load activities with one-time geohash range queries around the user, not a live subscription to all future activities

**Rationale**:
- Firestore bills per document read; reading only what is nearby keeps the cost per app open small as coverage grows
- Listings change daily, not by the second; pull-to-refresh is enough

**Implementation**: `fetchNearbyActivities()` in `lib/nearby_queries.dart` runs one query per geohash range covering the search circle, for the next 14 days. It needs the composite index (geohash, endTime, startTime) in `firestore.indexes.json`. The exact distance filter is applied on the device.

### 2. **Settings and Saved Activities on the Device**

**Decision**: Keep filters, the picked city and saved activities in `SharedPreferences`; no accounts

**Rationale**:
- Nothing to sign up for, and no personal data on the server
- Saved activities are stored as IDs and loaded from Firestore when the Saved screen opens; ones that no longer exist are dropped

### 3. **Dual Schema Support**

**Decision**: Support both flat and nested data structures in Activity model

**Rationale**:
- Backward compatibility during schema migration
- Flexibility for future enhancements
- Handles both old and new event formats

**Example**:
```dart
// Supports both:
{ latitude: 37.7749, longitude: -122.4194 }  // Flat
{ location: { geopoint: GeoPoint(...) } }    // Nested
```

### 4. **Structured Feeds Instead of Scraping**

**Decision**: Read each calendar platform's own feed (RSS, JSON), or its public calendar pages where robots.txt closes the feed (CivicPlus), with a per-platform adapter; no LLM

**Rationale**:
- No per-event cost, and no invented or misread events
- One adapter covers every organization on that platform
- Platform event IDs make cancellations and schedule changes detectable

**Rules**: only feeds a site publishes for the purpose; `robots.txt` and crawl delays are respected; a site that disallows crawlers or answers 403 is left out.

### 5. **Venue Reuse and Geocoding Cache**

**Decision**: Store each venue once and reuse its coordinates

**Rationale**:
- Most feeds supply branch coordinates, so nothing is geocoded
- CivicPlus venues are free text; each new one is geocoded once, with a per-run cap, then found by name

### 6. **Error Handling Strategy**

**Decision**: Graceful degradation with detailed error messages

**Rationale**:
- Don't crash entire app if one event has bad data
- Provide user-friendly error messages
- Log errors for debugging
- Allow retry actions

**Implementation**:
- Try-catch around Activity parsing
- Validation in `fromFirestore()` factory
- Error UI with retry button
- Continue processing if individual items fail

### 7. **Modular Function Design**

**Decision**: Separate functions for different data sources

**Rationale**:
- Independent scheduling
- Easy to enable/disable specific sources
- Isolated failures don't affect others
- Easier to monitor and debug

---

## 📊 Data Models

### Activity Model

**Firestore Collection**: `activities`

The full model is `lib/models/activity.dart`. The main fields:

| Field | Meaning |
|---|---|
| `title`, `venue`, `description` | What and where |
| `startTime`, `endTime` | Unix seconds; `durationEstimated` is true when the source listed no end time |
| `latitude`, `longitude`, `geohash` | Location, and the key for nearby queries |
| `venueId`, `locationDetails` | The `venues` doc (street address) and the room inside it |
| `seriesId`, `recurrence` | The weekly series this session belongs to, and its RRULE |
| `ageRange`, `age_range` | Display label and `[min, max]` in years |
| `isIndoor`, `isFree`, `cost`, `requiresBooking`, `registrationUrl` | Practical details |
| `sourceUrl`, `source`, `tenant` | The event's page and which adapter and organization it came from |
| `lastVerifiedAt` | When a sync last found it listed (Unix seconds) |
| `cancelled`, `cancelledAt` | Set when the source cancels a stored session |
| `expireAt` | Firestore TTL: removed shortly after it ends |

**Firestore Document Structure** (Dual Schema):

```javascript
// Flat Structure (Legacy)
{
  title: "Storytime",
  venue: "Oakland Public Library",
  latitude: 37.8044,
  longitude: -122.2712,
  startTime: 1704067200,  // Unix timestamp
  endTime: 1704070800,
  ageRange: "0-4 years",
  isFree: true,
  // ... other fields
}

// Nested Structure (New)
{
  title: "Storytime",
  venue: "Oakland Public Library",
  location: {
    name: "Oakland Public Library",
    geopoint: GeoPoint(37.8044, -122.2712),
    geohash: "9q8yy..."
  },
  timing: {
    start_time: 1704067200,
    end_time: 1704070800,
    is_all_day: false,
    recurrence: null
  },
  age_range: [0, 4],
  // ... other fields
}
```

### Supporting Collections

**`venues`** - One doc per venue, with coordinates and street address; activities reference it by `venueId`

**`series`** - Weekly programs (same venue, title, weekday and start time), with an RRULE; activities reference one by `seriesId`

**`source_health`** - One doc per library, site or city, written by every sync run
```javascript
{
  source: "libcal",
  tenant: "sanleandro",
  lastRunAt: 1796760618,        // Unix seconds
  lastSuccessAt: 1796760618,
  lastStatus: "ok" | "empty" | "error",
  lastCount: 38,                // events kept by the last successful run
  lastError: null,
  consecutiveFailures: 0,
  consecutiveEmpty: 0
}
```

**`geocoding_cache`** - Geocoding results cache
```javascript
{
  venueName: "Oakland Public Library",
  lat: 37.8044,
  lng: -122.2712,
  address: "125 14th St, Oakland, CA 94612",
  cachedAt: 1704067200000  // Milliseconds timestamp
}
```

---

## 🔌 API Integrations

### Active APIs

1. **Firebase Services**
   - **Firestore**: Real-time database
   - **Cloud Functions**: Serverless backend
   - **Hosting**: Web app deployment

2. **Google Maps API**
   - **Geocoding**: Coordinates for new CivicPlus venues, once each
   - **Caching**: Venues are reused by name; results also cached for 6 months

3. **Calendar platforms** (public feeds, no API keys)
   - **BiblioCommons** (RSS), **Springshare LibCal** (JSON), **Communico** (JSON): library events
   - **CivicPlus** (calendar pages): city and park district calendars
   - **The Events Calendar** (JSON): museums and parks

---

## ✨ Features

### Core Features

1. **Nearby activities**
   - Uses the device location, or a Bay Area city picked from a searchable list
   - Time frames: Today, Tomorrow, This Week, Next Week
   - Distance: 5, 10 or 20 miles; nearest first
   - Age (0-2, 2-4) and indoor-only filters; filters and city are remembered

2. **Activity information**
   - Title, venue, street address and room, date and time, length, age range
   - Free or paid, walk-in or registration required
   - Drive time, and a warning when you would arrive late or after it ends
   - Links to Google Maps and the organizer's event page

3. **Weekly schedule**
   - Programs that repeat every week, grouped by weekday

4. **Saving and planning**
   - Save activities with the heart; the Saved screen lists them soonest first
   - Add an activity to Google Calendar

5. **Trust**
   - A cancelled session is shown as cancelled until it would have ended
   - Each activity says when it was last checked against the organizer's calendar

6. **Feedback**
   - In-app reports (bug, wrong info, idea) emailed to the team with debugging context

### UI Features

- **Material Design 3** theme from the Figma design
- **Cards** with art picked by activity type, time status tag, and trip and booking badges
- **Phone layout on every screen size**: fits 360dp phones; centered column on desktop browsers
- **Empty and error states** with a hint or a retry

---

## ⚙️ Configuration

### Firebase Secrets

Required secrets (set via `firebase functions:secrets:set`):
- `GOOGLE_MAPS_API_KEY` - Google Maps API key (geocoding new CivicPlus venues)
- `FEEDBACK_GMAIL_APP_PASSWORD` - Gmail app password for feedback and pipeline alert emails

### Environment Variables

**Flutter App** (`firebase_options.dart`):
- Auto-generated by `flutterfire configure`
- Contains Firebase project configuration
- Platform-specific implementations

**Cloud Functions** (`functions/utils/secrets.js`):
- Secrets accessed via `defineSecret()` and `.value()`

### Flutter Dependencies (`pubspec.yaml`)

**Core**:
- `flutter`: SDK
- `material_ui`
- `firebase_core`, `cloud_firestore`
- `geolocator`
- `url_launcher`, `shared_preferences`, `package_info_plus`

**Dev**:
- `flutter_test`: SDK
- `flutter_lints`

### Node.js Dependencies (`functions/package.json`)

**Core**:
- `firebase-admin: ^13.6.0`
- `firebase-functions: ^7.0.0`
- `@googlemaps/google-maps-services-js: ^3.4.2`
- `geofire-common: ^6.0.0`
- `nodemailer: ^10.0.10`
- `xml2js: ^0.6.2`

**Python Dependencies** (`scripts/requirements.txt`):
- `firebase-admin: 6.4.0`
- `pandas: 2.2.0`
- `requests: >=2.31.0`
- `certifi: >=2023.7.22`

---

## 🚀 Deployment

### Prerequisites

1. **Firebase Project Setup**:
   ```bash
   # Install Firebase CLI
   npm install -g firebase-tools
   
   # Login to Firebase
   firebase login
   
   # Initialize project (if not done)
   firebase init
   ```

2. **Flutter Setup**:
   ```bash
   # Install Flutter SDK
   # Configure FlutterFire
   flutter pub global activate flutterfire_cli
   flutterfire configure
   ```

### Deploy Flutter Web App

```bash
# Build for web
flutter build web

# Deploy to Firebase Hosting
firebase deploy --only hosting
```

### Deploy Cloud Functions

```bash
cd apps/toddlego

# Install dependencies
cd functions
npm install
cd ..

# Deploy all functions
firebase deploy --only functions

# Or deploy specific function
firebase deploy --only functions:libcalEventsSync
```

### Set Firebase Secrets

```bash
# Set each secret (you'll be prompted to enter the value)
firebase functions:secrets:set GOOGLE_MAPS_API_KEY
firebase functions:secrets:set FEEDBACK_GMAIL_APP_PASSWORD

# View all secrets
firebase functions:secrets:access
```

### Data Pipeline

**See [PIPELINE_SETUP.md](PIPELINE_SETUP.md)** for the sources, their schedules, how to add one, and monitoring. Once the functions are deployed, the daily syncs fill `activities` with no further setup.

---

## 💻 Development Workflow

### Local Development

1. **Flutter App**:
   ```bash
   # Install dependencies
   flutter pub get
   
   # Run on device/emulator
   flutter run
   
   # Run on web
   flutter run -d chrome
   
   # Run tests
   flutter test
   ```

2. **Cloud Functions**:
   ```bash
   cd functions

   # Install dependencies
   npm install

   # Run the offline tests
   npm test
   ```
   To try a source against its live feed without touching Firestore, use a dry run (see [PIPELINE_SETUP.md](PIPELINE_SETUP.md)).

3. **Python Scripts**:
   ```bash
   cd scripts
   
   # Create virtual environment
   python3 -m venv venv
   source venv/bin/activate  # On Windows: venv\Scripts\activate
   
   # Install dependencies
   pip install -r requirements.txt
   
   # Run script
   python import_library_sources.py --dry-run
   ```

### Testing

**Flutter Tests** (`flutter test`):
- Unit tests for filters, time and trip status, geohash queries, the weekly schedule, favorites and the calendar link
- Widget tests for the activity card, the detail screen and the Saved screen

Both test suites, the analyzer and the formatter run on every pull request (`.github/workflows/ci.yml`).

**Cloud Functions**:
- Offline tests with recorded fixtures: `cd functions && npm test`
- Dry-run a source against its live feed: see [PIPELINE_SETUP.md](PIPELINE_SETUP.md)
- Check results: `node functions/check-results.js`
- Monitor logs: `firebase functions:log`

**Python Scripts**:
- Run with test data first
- Verify Firestore writes
- Check batch sizes (stay under 500 limit)

### Code Quality

**Linting**:
```bash
# Flutter/Dart
flutter analyze

# Fix issues
dart fix --apply
```

**Formatting**:
```bash
# Flutter/Dart
dart format lib/

# Node.js (functions)
cd functions
npx prettier --write index.js
```

---

## 📈 Performance Considerations

### Optimizations Applied

1. **Nearby reads only**
   - Geohash range queries read the activities around the user for the next 14 days, not the whole collection
   - A smaller distance or another filter is applied to what is already loaded, without another read

2. **Venue caching**
   - Venues are stored once and reused by name
   - 6-month geocoding cache

3. **Polite, cheap syncs**
   - One structured feed request (or a few pages) per organization per day; crawl delays respected
   - No LLM calls

### Scalability

**Current Scale** (December 2026):
- About 2,300 upcoming activities
- 31 libraries, cities and sites across 5 calendar platforms, all in the Bay Area

**Growing further**:
- New organizations on a supported platform are a config entry; a new platform is one adapter
- The city list in `lib/cities.dart` is fixed to the Bay Area and would need to become data

---

## 🔒 Security & Privacy

### Data Privacy

- **No Accounts**: Filters, the picked city and saved activities stay on the device
- **Location Data**: Used on the device to find nearby activities; not stored
- **Feedback**: A report the user chooses to send is stored and emailed to the team (see the privacy policy in `site/privacy.html`)
- **Public Data Only**: All activities are publicly available events

### API Security

- **Secrets Management**: Use Firebase Secrets (never commit)
- **API Keys**: Stored securely in Firebase Secrets
- **Service Account**: Python scripts use service account JSON (gitignored)

### Firestore Security Rules

**Recommendation**: Set up security rules:

```javascript
rules_version = '2';
service cloud.firestore {
  match /databases/{database}/documents {
    match /activities/{activityId} {
      allow read: if true;  // Public read
      allow write: if false;  // Only via Admin SDK
    }
    
    // Other collections...
  }
}
```

---

## 🐛 Known Issues & Limitations

1. **Bay Area only**: sources and the city list cover the San Francisco Bay Area.
2. **Some organizations are missing**: sites that disallow crawlers or answer 403 are left out (see [PIPELINE_SETUP.md](PIPELINE_SETUP.md)).
3. **Estimated end times**: when a source lists no end time, a typical length is used and the app says so.
4. **Rescheduled sessions**: some platforms report a moved session as cancelled, with the new time as a separate event.
5. **No usage analytics or crash reporting** yet.
6. **Android and web only**: the iOS project exists but is not released.

---

## 🔮 Future Enhancements

1. **Analytics and crash reporting**
2. **Reminders** for saved activities
3. **Share** an activity as a link to the web app
4. **More coverage**: more library systems on supported platforms, then beyond the Bay Area
5. **Map view**
6. **Offline viewing** of the last loaded list

---

## 📚 Additional Documentation

- `scripts/README.md` - Python scripts documentation

---

## 🤝 Contributing

### Development Setup

1. Clone repository
2. Install Flutter SDK (3.10.4+)
3. Install Node.js (24+) and npm
4. Install Python 3.8+ (for scripts)
5. Configure Firebase project
6. Set up Firebase secrets
7. Run `flutter pub get` and `npm install` in functions

### Code Style

- **Dart**: Follow Flutter style guide (enforced by `analysis_options.yaml`)
- **JavaScript**: Use ESLint configuration (to be added)
- **Python**: Follow PEP 8 style guide
- **Comments**: Document complex logic and decisions

### Testing

- Write tests for new features
- Run existing tests before committing
- Test on multiple platforms (iOS, Android, Web)

---

## 📄 License

[Add your license here]

---

## 👥 Authors

- **Sophia Jin**

---

## 🙏 Acknowledgments

- IMLS Public Libraries Survey for library data
- Google Maps API for geocoding
- All the libraries and community centers providing toddler activities

---

**Last Updated**: December 2026  
**Version**: 1.0.0  
**Status**: Active Development
