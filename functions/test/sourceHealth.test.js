// Offline tests for source health tracking and alerts (utils/sourceHealth.js).
// Firestore is replaced by a small in-memory fake; nothing is emailed.
process.env.TZ = "America/Los_Angeles"; // same as index.js, before any Date is created
process.env.GCLOUD_PROJECT = process.env.GCLOUD_PROJECT || "offline-test";

const test = require("node:test");
const assert = require("node:assert");
const {
    UPCOMING_DOC_ID,
    healthDocId,
    nextHealth,
    problemOf,
    upcomingProblem,
    buildReport,
    alertSubject,
    alertBody,
    recordRun,
    tracked,
    runHealthCheck,
} = require("../utils/sourceHealth");

const DAY = 24 * 60 * 60;
/** Unix seconds for a local (Pacific) date-time string. */
const at = (local) => Math.floor(new Date(local).getTime() / 1000);
const DAY1 = at("2026-12-01T05:00:00");

/** The parts of Firestore that sourceHealth.js uses, kept in memory. */
function fakeDb(activityStartTimes = []) {
    const docs = new Map(); // "collection/id" -> data
    const write = (path, data, options) => {
        docs.set(path, options && options.merge ? { ...(docs.get(path) || {}), ...data } : { ...data });
    };
    const snapshot = (path) => ({
        id: path.split("/")[1],
        exists: docs.has(path),
        data: () => docs.get(path),
    });
    const db = {
        docs,
        activityStartTimes,
        collection: (name) => ({
            doc: (id) => ({
                path: `${name}/${id}`,
                get: async () => snapshot(`${name}/${id}`),
                set: async (data, options) => write(`${name}/${id}`, data, options),
            }),
            get: async () => ({
                docs: [...docs.keys()].filter((p) => p.startsWith(`${name}/`)).map(snapshot),
            }),
            where: (field, op, from) => ({
                where: (field2, op2, to) => ({
                    count: () => ({
                        get: async () => ({
                            data: () => ({ count: db.activityStartTimes.filter((t) => t >= from && t < to).length }),
                        }),
                    }),
                }),
            }),
        }),
        batch: () => {
            const ops = [];
            return {
                set: (ref, data, options) => ops.push(() => write(ref.path, data, options)),
                commit: async () => ops.forEach((op) => op()),
            };
        },
    };
    return db;
}

test("a healthy run resets the failure and empty counts", () => {
    const failed = nextHealth(null, { error: "HTTP 503" }, DAY1);
    assert.strictEqual(failed.lastStatus, "error");
    assert.strictEqual(failed.consecutiveFailures, 1);
    assert.strictEqual(failed.lastSuccessAt, null);

    const ok = nextHealth(failed, { count: 12 }, DAY1 + DAY);
    assert.deepStrictEqual(ok, {
        lastRunAt: DAY1 + DAY,
        lastSuccessAt: DAY1 + DAY,
        lastNonEmptyAt: DAY1 + DAY,
        lastCount: 12,
        lastStatus: "ok",
        lastError: null,
        consecutiveFailures: 0,
        consecutiveEmpty: 0,
    });
});

test("empty runs are counted, and a failed run in between does not reset them", () => {
    let h = nextHealth(null, { count: 8 }, DAY1);
    h = nextHealth(h, { count: 0 }, DAY1 + DAY);
    assert.strictEqual(h.lastStatus, "empty");
    assert.strictEqual(h.consecutiveEmpty, 1);
    h = nextHealth(h, { error: "timeout" }, DAY1 + 2 * DAY);
    assert.strictEqual(h.consecutiveEmpty, 1);
    assert.strictEqual(h.lastCount, 0);
    h = nextHealth(h, { count: 0 }, DAY1 + 3 * DAY);
    assert.strictEqual(h.consecutiveEmpty, 2);
    assert.strictEqual(h.lastNonEmptyAt, DAY1);
});

test("long error messages are shortened", () => {
    assert.strictEqual(nextHealth(null, { error: "x".repeat(1000) }, DAY1).lastError.length, 300);
});

test("one bad run is not a problem; two in a row are", () => {
    let h = nextHealth(null, { count: 8 }, DAY1);
    assert.strictEqual(problemOf(h, DAY1), null);

    h = nextHealth(h, { error: "HTTP 403" }, DAY1 + DAY);
    assert.strictEqual(problemOf(h, DAY1 + DAY), null);
    h = nextHealth(h, { error: "HTTP 403" }, DAY1 + 2 * DAY);
    assert.deepStrictEqual(problemOf(h, DAY1 + 2 * DAY), {
        kind: "failing",
        detail: "failed 2 runs in a row: HTTP 403",
    });

    let e = nextHealth(nextHealth(null, { count: 8 }, DAY1), { count: 0 }, DAY1 + DAY);
    assert.strictEqual(problemOf(e, DAY1 + DAY), null);
    e = nextHealth(e, { count: 0 }, DAY1 + 2 * DAY);
    assert.deepStrictEqual(problemOf(e, DAY1 + 2 * DAY), {
        kind: "empty",
        detail: "no events for 2 runs in a row (last had events on 2026-12-01)",
    });

    const never = nextHealth(nextHealth(null, { count: 0 }, DAY1), { count: 0 }, DAY1 + DAY);
    assert.match(problemOf(never, DAY1 + DAY).detail, /has never had events/);
});

test("a source with no run for a day and a half is stale", () => {
    const h = nextHealth(null, { count: 8 }, DAY1);
    assert.strictEqual(problemOf(h, DAY1 + DAY + 8 * 3600), null); // the health check, 8 hours after the next sync was due
    assert.deepStrictEqual(problemOf(h, DAY1 + 2 * DAY), {
        kind: "stale",
        detail: "has not run since 2026-12-01",
    });
});

test("the upcoming count alerts when it is zero or half its usual level", () => {
    assert.strictEqual(upcomingProblem(400, null), null);
    assert.strictEqual(upcomingProblem(210, 400), null);
    assert.strictEqual(upcomingProblem(199, 400).kind, "dropped");
    assert.strictEqual(upcomingProblem(0, null).kind, "none");
});

test("doc IDs are safe for tenants with a slash", () => {
    assert.strictEqual(healthDocId("libcal", "sfpl"), "libcal__sfpl");
    assert.strictEqual(healthDocId("civicplus", "ca/hayward"), "civicplus__ca_hayward");
});

test("a report lists what started, what is still broken and what recovered", () => {
    const failing = { source: "tec", tenant: "chabot", ...nextHealth({ consecutiveFailures: 1 }, { error: "HTTP 403" }, DAY1) };
    const stillEmpty = {
        source: "libcal", tenant: "sfpl", alertedProblem: "empty",
        ...nextHealth({ consecutiveEmpty: 4, lastNonEmptyAt: DAY1 - 9 * DAY }, { count: 0 }, DAY1),
    };
    const fixed = { source: "communico", tenant: "berkeley", alertedProblem: "failing", ...nextHealth(null, { count: 30 }, DAY1) };
    const fine = { source: "bibliocommons", tenant: "sjpl", ...nextHealth(null, { count: 200 }, DAY1) };

    const report = buildReport([
        { id: "tec__chabot", data: failing },
        { id: "libcal__sfpl", data: stillEmpty },
        { id: "communico__berkeley", data: fixed },
        { id: "bibliocommons__sjpl", data: fine },
    ], { count: 420, baseline: 400, alertedProblem: null }, DAY1);

    assert.deepStrictEqual(report.started, ["tec / chabot: failed 2 runs in a row: HTTP 403"]);
    assert.deepStrictEqual(report.ongoing, ["libcal / sfpl: no events for 5 runs in a row (last had events on 2026-11-22)"]);
    assert.deepStrictEqual(report.recovered, ["communico / berkeley"]);
    assert.strictEqual(report.changed, true);
    assert.deepStrictEqual([...report.alerted], [["tec__chabot", "failing"], ["communico__berkeley", null]]);
    assert.strictEqual(report.upcomingBaseline, 420);

    assert.strictEqual(alertSubject(report), "[ToddleGo][Pipeline] 1 new problem");
    assert.strictEqual(alertBody(report), [
        "New problems (1):",
        "- tec / chabot: failed 2 runs in a row: HTTP 403",
        "",
        "Still broken (1):",
        "- libcal / sfpl: no events for 5 runs in a row (last had events on 2026-11-22)",
        "",
        "Recovered (1):",
        "- communico / berkeley",
        "",
        "Activities starting in the next 7 days: 420",
        "",
        "Source health is in the Firestore collection `source_health`.",
    ].join("\n"));

    const onlyRecovered = buildReport([{ id: "communico__berkeley", data: fixed }], { count: 420, baseline: 400, alertedProblem: null }, DAY1);
    assert.strictEqual(alertSubject(onlyRecovered), "[ToddleGo][Pipeline] Recovered");
});

test("nothing changed means no email is due", () => {
    const fine = { source: "bibliocommons", tenant: "sjpl", ...nextHealth(null, { count: 200 }, DAY1) };
    const report = buildReport([{ id: "bibliocommons__sjpl", data: fine }], { count: 400, baseline: 400, alertedProblem: null }, DAY1);
    assert.strictEqual(report.changed, false);
    assert.strictEqual(report.alerted.size, 0);
});

test("the usual upcoming level is kept while the count is low", () => {
    const dropped = buildReport([], { count: 100, baseline: 400, alertedProblem: null }, DAY1);
    assert.deepStrictEqual(dropped.started, ["All sources: only 100 activities in the next 7 days, down from 400"]);
    assert.strictEqual(dropped.upcomingBaseline, 400);
    assert.strictEqual(dropped.alerted.get(UPCOMING_DOC_ID), "dropped");

    const stillLow = buildReport([], { count: 120, baseline: 400, alertedProblem: "dropped" }, DAY1 + DAY);
    assert.strictEqual(stillLow.changed, false);
    assert.strictEqual(stillLow.upcomingBaseline, 400);

    const back = buildReport([], { count: 380, baseline: 400, alertedProblem: "dropped" }, DAY1 + 2 * DAY);
    assert.deepStrictEqual(back.recovered, ["All sources"]);
    assert.strictEqual(back.upcomingBaseline, 380);
});

test("tracked() records the sync's result and passes errors on", async () => {
    const db = fakeDb();
    const result = await tracked("libcal", "sfpl", async () => ({ summary: { mapped: 14 } }), { db, nowSec: DAY1 });
    assert.deepStrictEqual(result, { summary: { mapped: 14 } });
    assert.strictEqual(db.docs.get("source_health/libcal__sfpl").lastCount, 14);
    assert.strictEqual(db.docs.get("source_health/libcal__sfpl").source, "libcal");
    assert.strictEqual(db.docs.get("source_health/libcal__sfpl").tenant, "sfpl");

    await assert.rejects(
        tracked("libcal", "sfpl", async () => { throw new Error("HTTP 500"); }, { db, nowSec: DAY1 + DAY }),
        /HTTP 500/,
    );
    const health = db.docs.get("source_health/libcal__sfpl");
    assert.strictEqual(health.lastError, "HTTP 500");
    assert.strictEqual(health.consecutiveFailures, 1);
    assert.strictEqual(health.lastCount, 14);
});

test("a health write that fails does not fail the sync", async () => {
    const broken = { collection: () => { throw new Error("Firestore unavailable"); } };
    const original = console.error;
    console.error = () => {};
    try {
        const result = await tracked("libcal", "sfpl", async () => ({ summary: { mapped: 3 } }), { db: broken, nowSec: DAY1 });
        assert.strictEqual(result.summary.mapped, 3);
    } finally {
        console.error = original;
    }
});

test("over a week, each problem is emailed once and its recovery once", async () => {
    const db = fakeDb();
    const emails = [];
    const sendEmail = async (message) => emails.push(message);
    const fillWeek = (n, from) => { db.activityStartTimes = Array.from({ length: n }, (_, i) => from + 5 * 3600 + i * 60); }; // after that day's check
    const check = (day) => runHealthCheck({ db, sendEmail, nowSec: DAY1 + day * DAY + 4 * 3600 });
    const sync = (day, tenant, run) => recordRun("libcal", tenant, run, { db, nowSec: DAY1 + day * DAY });

    // Day 0: both libraries healthy
    fillWeek(400, DAY1);
    await sync(0, "sfpl", { count: 40 });
    await sync(0, "ssf", { count: 12 });
    await check(0);
    assert.strictEqual(emails.length, 0);
    assert.strictEqual(db.docs.get(`source_health/${UPCOMING_DOC_ID}`).baseline, 400);

    // Day 1: sfpl fails once. Not yet a problem.
    fillWeek(400, DAY1 + DAY);
    await sync(1, "sfpl", { error: "HTTP 403" });
    await sync(1, "ssf", { count: 12 });
    await check(1);
    assert.strictEqual(emails.length, 0);

    // Day 2: sfpl fails again. One email.
    fillWeek(400, DAY1 + 2 * DAY);
    await sync(2, "sfpl", { error: "HTTP 403" });
    await sync(2, "ssf", { count: 12 });
    await check(2);
    assert.strictEqual(emails.length, 1);
    assert.strictEqual(emails[0].subject, "[ToddleGo][Pipeline] 1 new problem");
    assert.match(emails[0].text, /libcal \/ sfpl: failed 2 runs in a row: HTTP 403/);
    assert.strictEqual(db.docs.get("source_health/libcal__sfpl").alertedProblem, "failing");

    // Day 3: still failing. No repeat.
    fillWeek(400, DAY1 + 3 * DAY);
    await sync(3, "sfpl", { error: "HTTP 403" });
    await sync(3, "ssf", { count: 12 });
    await check(3);
    assert.strictEqual(emails.length, 1);
    // recordRun keeps what the check wrote
    assert.strictEqual(db.docs.get("source_health/libcal__sfpl").alertedProblem, "failing");

    // Day 4: sfpl is back; ssf stopped running after day 3, and the count has dropped.
    fillWeek(150, DAY1 + 4 * DAY);
    await sync(4, "sfpl", { count: 40 });
    await check(4);
    assert.strictEqual(emails.length, 2);
    assert.strictEqual(emails[1].subject, "[ToddleGo][Pipeline] 1 new problem");
    assert.match(emails[1].text, /All sources: only 150 activities in the next 7 days, down from 400/);
    assert.match(emails[1].text, /Recovered \(1\):\n- libcal \/ sfpl/);
    assert.doesNotMatch(emails[1].text, /ssf/); // one missed run is within the 36 hours

    // Day 5: ssf has now missed two runs.
    fillWeek(150, DAY1 + 5 * DAY);
    await sync(5, "sfpl", { count: 40 });
    await check(5);
    assert.strictEqual(emails.length, 3);
    assert.match(emails[2].text, /New problems \(1\):\n- libcal \/ ssf: has not run since 2026-12-04/);
    assert.match(emails[2].text, /Still broken \(1\):\n- All sources: only 150/);

    // Day 6: everything is back.
    fillWeek(390, DAY1 + 6 * DAY);
    await sync(6, "sfpl", { count: 40 });
    await sync(6, "ssf", { count: 12 });
    await check(6);
    assert.strictEqual(emails.length, 4);
    assert.strictEqual(emails[3].subject, "[ToddleGo][Pipeline] Recovered");
    assert.match(emails[3].text, /Recovered \(2\):\n- libcal \/ ssf\n- All sources/);
    assert.strictEqual(db.docs.get(`source_health/${UPCOMING_DOC_ID}`).baseline, 390);
    assert.strictEqual(db.docs.get("source_health/libcal__ssf").alertedProblem, null);
});

test("a failed email is retried by the next check", async () => {
    const db = fakeDb([DAY1 + 5 * 3600]);
    await recordRun("tec", "fairyland", { error: "HTTP 500" }, { db, nowSec: DAY1 - DAY });
    await recordRun("tec", "fairyland", { error: "HTTP 500" }, { db, nowSec: DAY1 });

    await assert.rejects(
        runHealthCheck({ db, nowSec: DAY1 + 3600, sendEmail: async () => { throw new Error("SMTP down"); } }),
        /SMTP down/,
    );
    assert.strictEqual(db.docs.get("source_health/tec__fairyland").alertedProblem, undefined);

    const emails = [];
    await runHealthCheck({ db, nowSec: DAY1 + 2 * 3600, sendEmail: async (m) => emails.push(m) });
    assert.strictEqual(emails.length, 1);
});
