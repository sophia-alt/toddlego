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

**Toddlego** is a cross-platform mobile application built with Flutter that aggregates and displays toddler-friendly events from multiple sources. The app provides:

- **Real-time event discovery** from libraries, community centers, and online sources
- **Location-based filtering** with customizable radius (5, 10, 25 miles)
- **Distance-based sorting** to show nearest events first
- **Automated data collection** via daily cloud functions that read each calendar platform's structured feed
- **Source monitoring** that emails the team when a source breaks

### Target Audience
Parents and caregivers looking for activities for children aged 0-4 years in California, with primary focus on the San Francisco Bay Area.

### Tech Stack
- **Frontend**: Flutter (Dart 3.10.4+)
- **Backend**: Firebase (Firestore, Cloud Functions, Hosting)
- **Data Pipeline**: Structured adapters for BiblioCommons, LibCal, Communico, CivicPlus and The Events Calendar (no LLM)
- **APIs**: Google Maps (geocoding new venues)

---

## 🏗️ Architecture

### High-Level Architecture

```
┌─────────────────────────────────────────────────────────────┐
│                     Flutter Mobile App                       │
│  (iOS, Android, Web, macOS, Linux, Windows)                  │
│                                                              │
│  ┌──────────────┐  ┌──────────────┐  ┌──────────────┐     │
│  │  UI Layer    │  │  State Mgmt  │  │  Models      │     │
│  │  (main.dart) │  │  (Stateful)  │  │ (activity.dart)│   │
│  └──────────────┘  └──────────────┘  └──────────────┘     │
└───────────────────────┬──────────────────────────────────────┘
                        │
                        │ Real-time Stream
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
│  │  • tecEventsSync          (all daily)               │    │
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
│   ├── main.dart                # Main app entry point, UI components
│   ├── models/
│   │   └── activity.dart        # Activity data model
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
│   └── widget_test.dart
│
├── pubspec.yaml                  # Flutter dependencies
├── firebase.json                 # Firebase configuration
├── analysis_options.yaml         # Dart/Flutter linting rules
└── README.md                     # This file
```

### Detailed Code Organization

#### Frontend (`lib/`)

**`lib/main.dart`** (551 lines)
- **Entry Point**: `main()` - Initializes Flutter and Firebase
- **App Widget**: `ToddlerActivityApp` - Root MaterialApp configuration
- **Main Screen**: `ActivityListScreen` - Primary UI with location filtering
  - Location permission handling
  - Distance calculation and caching
  - Activity filtering and sorting
  - Radius selector UI
- **UI Components**: `ActivityCard` - Displays individual activity information
  - Badge rendering (FREE, etc.)
  - Info chips (date, time, age range)
  - Distance display
  - Navigation placeholder

**`lib/models/activity.dart`** (120 lines)
- **Data Model**: `Activity` class
  - Properties: id, title, venue, description, timing, location, etc.
  - Factory constructor: `Activity.fromFirestore()` - Parses Firestore documents
  - Supports both flat and nested data structures (backward compatibility)
  - Validation and error handling

#### Backend (`functions/`)

See [PIPELINE_SETUP.md](PIPELINE_SETUP.md) for the full source list, schedules, and how to add a source.

**Sync jobs** (`functions/jobs/`, each daily): `bibliocommonsRssSync`, `tecEventsSync`, `libcalEventsSync`, `communicoEventsSync`, `civicplusEventsSync`. Each one:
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

### 1. **Real-Time Data Streaming**

**Decision**: Use Firestore `snapshots()` for real-time updates

**Rationale**:
- Users see new events immediately without refreshing
- Automatic UI updates when data changes
- Efficient - only sends changes, not full datasets

**Implementation**:
```dart
Stream<QuerySnapshot> _activitiesTodayAndFuture() {
  final todayStartSec = DateTime.now().millisecondsSinceEpoch ~/ 1000;
  return FirebaseFirestore.instance
      .collection('activities')
      .where('startTime', isGreaterThanOrEqualTo: todayStartSec)
      .orderBy('startTime', descending: false)
      .snapshots();
}
```

### 2. **Client-Side Distance Filtering**

**Decision**: Calculate distances in Flutter app rather than Firestore queries

**Rationale**:
- Firestore geohash queries require specific field structure
- Client-side filtering is more flexible
- Caching distances avoids recalculation
- User's location changes frequently

**Trade-off**: All future events are downloaded, then filtered. Acceptable for current scale (~1000 events).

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

**Decision**: Read each calendar platform's own feed (RSS, iCalendar, JSON) with a per-platform adapter; no LLM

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

```dart
class Activity {
  final String id;              // Document ID (generated hash)
  final String title;           // Event title (required)
  final String venue;           // Venue name (required)
  final String? description;    // Optional description
  final int startTime;          // Unix timestamp (seconds)
  final int endTime;            // Unix timestamp (seconds)
  final String ageRange;        // "0-2", "2-4", "All", etc.
  final bool isIndoor;          // Indoor vs outdoor
  final String sourceUrl;       // Original source URL
  final bool isFree;            // Free event flag
  final bool requiresBooking;   // Registration required
  final String? registrationUrl;// Registration link
  final double latitude;        // Location latitude
  final double longitude;       // Location longitude
  final String? type;           // "one_time", "recurring", "static"
  final bool? isAllDay;         // All-day event flag
}
```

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
   - **CivicPlus** (iCalendar): city and park district calendars
   - **The Events Calendar** (JSON): museums and parks

---

## ✨ Features

### Core Features

1. **Real-Time Event Discovery**
   - Automatic event updates via Firestore streams
   - Multiple data sources (libraries, cities, park districts, museums)
   - Scheduled data collection

2. **Location-Based Filtering**
   - GPS-based location detection
   - Customizable search radius (5, 10, 25 miles)
   - Distance-based sorting (nearest first)
   - Works without location (shows all events)

3. **Activity Information**
   - Event title and description
   - Venue name and location
   - Date and time
   - Age range
   - Free/paid indication
   - Registration requirements
   - Distance from user

4. **Smart Caching**
   - Geocoding cache (6-month TTL)
   - Distance calculation caching

5. **Error Handling**
   - Graceful degradation
   - User-friendly error messages
   - Retry mechanisms
   - Detailed logging

### UI Features

- **Material Design 3** theme (orange color scheme)
- **Responsive cards** with activity information
- **Badges** for FREE events
- **Info chips** for date, time, age range
- **Distance highlighting** (< 2 miles in bold)
- **Location error dialog** with retry option
- **Empty state messages** with helpful text
- **Loading indicators** during data fetch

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
- `firebase_core: ^4.3.0`
- `cloud_firestore: ^6.1.1`
- `geolocator: ^14.0.2`

**Dev**:
- `flutter_test`: SDK
- `flutter_lints: ^6.0.0`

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

**Flutter Tests**:
- Unit tests: `test/widget_test.dart`
- Widget tests: Test individual components
- Integration tests: Full app flow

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

1. **Distance Calculation Caching**
   - Calculate once per activity
   - Store in map for reuse
   - Avoid recalculation during sorting

2. **Firestore Query Optimization**
   - Filter by `startTime >= today` on server
   - Client-side filtering for distance only
   - Index on `startTime` for efficient queries

3. **Rate Limiting**
   - Delays between API calls
   - Batch processing
   - Caching to minimize API usage

4. **Venue Caching**
   - Venues are stored once and reused by name
   - 6-month geocoding cache

### Scalability

**Current Scale**:
- ~100-200 events per day
- ~700-1000 events total in database
- 31 libraries, cities and sites across 5 calendar platforms

**Future Scaling**:
- Consider Firestore geohash queries for location filtering
- Implement pagination for large result sets
- Add composite indexes for complex queries
- Consider CDN for static assets

---

## 🔒 Security & Privacy

### Data Privacy

- **No Personal Data**: App doesn't collect user information
- **Location Data**: Stays on device, not stored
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

1. **Client-Side Filtering**: All future events downloaded, then filtered
   - **Impact**: Minor for current scale
   - **Solution**: Use Firestore geohash queries for large scale

2. **No Pagination**: Shows all filtered events at once
   - **Impact**: Performance with >100 events
   - **Solution**: Implement pagination or virtual scrolling

3. **Limited Date Parsing**: Some date formats may fail
   - **Impact**: Some events with unusual date formats skipped
   - **Solution**: Use date parsing library (e.g., `date-fns`)

4. **Geocoding Failures**: Events dropped if geocoding fails
   - **Impact**: Some events lost
   - **Mitigation**: Fallback to city center coordinates (implemented)

5. **No Offline Support**: Requires internet connection
   - **Impact**: No functionality without network
   - **Solution**: Implement Firestore offline persistence

---

## 🔮 Future Enhancements

### Planned Features

1. **Activity Details Screen**: Navigate to full event details
2. **Favorites/Bookmarks**: Save events for later
3. **Notifications**: Alert for new nearby events
4. **Calendar Integration**: Add events to device calendar
5. **Map View**: Show events on interactive map
6. **Filters**: Filter by age range, free/paid, indoor/outdoor
7. **Search**: Search events by keyword
8. **Offline Mode**: Cache events for offline viewing

### Technical Improvements

1. **Firestore Geohash Queries**: Server-side location filtering
2. **Pagination**: Handle large result sets efficiently
3. **Date Parsing Library**: Better date format support
4. **Unit Tests**: Comprehensive test coverage
5. **Integration Tests**: End-to-end testing
6. **Performance Monitoring**: Firebase Performance Monitoring
7. **Crash Reporting**: Firebase Crashlytics
8. **Analytics**: Firebase Analytics integration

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

**Last Updated**: January 2025  
**Version**: 1.0.0  
**Status**: Active Development
