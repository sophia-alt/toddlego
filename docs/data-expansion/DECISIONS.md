# Engineering decisions

- Use the existing Firestore venues and alias lookup. Add only a nested static outing object. Refresh its fields in a batch and remove obsolete directory markers without deleting shared venues. Resolve with validated, known coordinates to avoid paid geocoding. Existing venue coordinates take precedence.
- Treat NPS coordinates as representative points, not entrances. Retain walking, wildlife, exhibit and hands-on tags. Exclude regional centroids, remote parks, ferry trips and restricted tours. Keep snapshot year visible. Verify ages, accessibility and reservations with each operator.
- Show the small directory on demand, sorted by distance or name. Apply indoor and exact distance filters locally. Venue age eligibility is unknown even when a program has an age range. Keep these results out of timed recommendations, favorites, calendar and weekly series. Revisit geohash pagination if the directory grows.
- For Sky Zone, dated entries stay one-offs. Weekly entries retain their cadence across closures. Other adapters still infer series from dated sessions. Prefer cancellation on duplicate slots. Abort on malformed program dates or missing starts before reconciling Firestore. Retry a transient gateway failure once after the crawl delay unless Retry-After is present. Leave explicit backoff or denial to a later run.
- Existing functions are scheduled with source health reporting. This manual snapshot has no scheduler. No production data or source health reads were used.

## Live family calendars

- Keep the existing TEC paginator for the gardens. Use published JSON-LD for the farm and museum. Map only reviewed programs. A missing month or parsing error aborts that tenant before reconciliation. Daily sync records health separately per tenant.
- The garden feed mislabels the Conservatory venue. Use the exact free-day title and official directions. Farm events share URLs, so key by venue, program and Pacific start. The museum repeats adjacent-month entries. Take only the requested month's events and preserve the local clock verified on the program pages.
- Only museum weekly programs join series. Farm tours and special free days remain dated sessions even when separated by seven days. Never project future dates. Remove unlisted and sold-out future records after a complete read. Mark explicit cancellations by stable ID.
- Source facts are verified at ingestion, not reservations or accessibility. Age filters follow the existing permissive behavior for unknown ranges. Store pre-K as text. The directory remains independent of this scheduled job.
