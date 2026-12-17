# Handoff

Branch dev/data-expansion. Audit, archived park import, directory, Sky Zone fixes and local regression completed. No production changes. See [validation](VALIDATION.md).

1. Enable narrowly scoped public HTTPS access from [the registry](SOURCE_REGISTRY.md). The cloud confirmation did not complete. Check effective grants before retrying. Verify crawler rules, redirects and commercial terms per host. An environment CONNECT denial is independent of an origin refusal.
2. Prioritize CDM San Jose and Bay Area Discovery Museum for preschool sessions, Hidden Villa for farm visits, then East Bay Regional Park District for family walks. Inspect published structured feeds and cancellation coverage. Compare with existing civic tenants. Do not enable unverified feeds.
3. Refresh NPS facts with a current authorized export and confirm access before release. Recheck disabled Sky Zone parks with the existing dry-run sync only after clearance. Inspect the timetable before changing configuration.
4. Android development check against seeded demo Firestore — select San Francisco, five miles, open Places to visit, confirm three results and source links. Try indoor-only in Fremont. Confirm no destination appears as an event in Every week. No production seed or deployment authorized.
