# Bay Area data expansion

Scope starts at cc71a08. Prioritize parents of children aged 0–2 and 2–4 in the existing city picker and 5/10/20 mile radii.

1. Audit configured feeds, test the baseline and verify at least one non-library import. Local snapshot path verified. Current publisher verification pending.
2. Verify three independent new publishers across categories. Start with children's museums, a farm and outdoor programs. The six NPS sites count as one dataset.
3. For each approved feed, dry-run against the same clock and compare unique venue, program, local date and start time against existing sources. Check overlap by age band, area and next 7/60 days. Separate destinations throughout.
4. Re-run emulator and client checks, measure duplicate rates, read/write costs and freshness across repeated days, document gaps. Local regression done. No production writes, merges or deployment.
