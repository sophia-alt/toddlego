// Per-source health for the structured sync jobs: each run records how one tenant did in
// `source_health`, and the daily sourceHealthCheck job emails the team when a source stops
// running, keeps failing, or stops returning events.
//
// The rules (nextHealth, problemOf, buildReport, the email text) are pure functions, so
// they can be tested without Firestore or SMTP.

const { db: defaultDb } = require("./helpers");
const { pacificDate } = require("./pacificTime");

const HEALTH_COLLECTION = "source_health";
/** Doc in HEALTH_COLLECTION for the count of upcoming activities across all sources. */
const UPCOMING_DOC_ID = "_upcoming";

/** One bad run can be a blip (a site restarting); two in a row is worth a look. */
const FAILED_RUNS_BEFORE_ALERT = 2;
const EMPTY_RUNS_BEFORE_ALERT = 2;
/** Syncs run daily, so a source with no run for a day and a half has stopped running. */
const STALE_AFTER_SEC = 36 * 60 * 60;
const UPCOMING_WINDOW_SEC = 7 * 24 * 60 * 60;
/** The upcoming-activity count alerts when it falls below this share of its usual level. */
const UPCOMING_DROP_RATIO = 0.5;

const ERROR_MAX_CHARS = 300;

function healthDocId(source, tenant) {
    return `${source}__${String(tenant).replace(/\//g, "_")}`;
}

/**
 * A source's health after one more run.
 * @param {Object|null} prev - Its health doc before the run, or null on the first run.
 * @param {{count: number}|{error: string}} run - Events kept by a successful run, or the
 *   error of a failed one.
 */
function nextHealth(prev, run, nowSec) {
    const p = prev || {};
    const base = {
        lastRunAt: nowSec,
        lastSuccessAt: p.lastSuccessAt ?? null,
        lastNonEmptyAt: p.lastNonEmptyAt ?? null,
        lastCount: p.lastCount ?? null,
    };
    if (run.error !== undefined) {
        return {
            ...base,
            lastStatus: "error",
            lastError: String(run.error).slice(0, ERROR_MAX_CHARS),
            consecutiveFailures: (p.consecutiveFailures || 0) + 1,
            // A failed run says nothing about whether the source has events
            consecutiveEmpty: p.consecutiveEmpty || 0,
        };
    }
    const empty = run.count === 0;
    return {
        ...base,
        lastStatus: empty ? "empty" : "ok",
        lastError: null,
        lastSuccessAt: nowSec,
        lastNonEmptyAt: empty ? base.lastNonEmptyAt : nowSec,
        lastCount: run.count,
        consecutiveFailures: 0,
        consecutiveEmpty: empty ? (p.consecutiveEmpty || 0) + 1 : 0,
    };
}

/**
 * What is wrong with a source, or null when it is healthy.
 * @returns {null|{kind: "stale"|"failing"|"empty", detail: string}}
 */
function problemOf(health, nowSec) {
    if (nowSec - health.lastRunAt > STALE_AFTER_SEC) {
        return { kind: "stale", detail: `has not run since ${pacificDate(health.lastRunAt)}` };
    }
    if (health.consecutiveFailures >= FAILED_RUNS_BEFORE_ALERT) {
        return {
            kind: "failing",
            detail: `failed ${health.consecutiveFailures} runs in a row: ${health.lastError}`,
        };
    }
    if (health.consecutiveEmpty >= EMPTY_RUNS_BEFORE_ALERT) {
        const since = health.lastNonEmptyAt
            ? `last had events on ${pacificDate(health.lastNonEmptyAt)}`
            : "has never had events";
        return { kind: "empty", detail: `no events for ${health.consecutiveEmpty} runs in a row (${since})` };
    }
    return null;
}

/**
 * What is wrong with the number of activities starting in the next 7 days, or null.
 * @param {number|null} baseline - The count at the last healthy check.
 */
function upcomingProblem(count, baseline) {
    if (count === 0) return { kind: "none", detail: "no activities in the next 7 days" };
    if (baseline && count < baseline * UPCOMING_DROP_RATIO) {
        return { kind: "dropped", detail: `only ${count} activities in the next 7 days, down from ${baseline}` };
    }
    return null;
}

/**
 * Compares every source's current problem with the one the team was last emailed about.
 * An email is due only when something changed, so a source that stays broken alerts once.
 * @param {Array<{id: string, data: Object}>} sources - Health docs.
 * @param {{count: number, baseline: number|null, alertedProblem: string|null}} upcoming
 * @returns {{started: string[], ongoing: string[], recovered: string[], changed: boolean,
 *   alerted: Map<string, string|null>, upcomingCount: number, upcomingBaseline: number|null}}
 *   `alerted` has the new alertedProblem of each doc whose state changed.
 */
function buildReport(sources, upcoming, nowSec) {
    const started = [];
    const ongoing = [];
    const recovered = [];
    const alerted = new Map();

    const judge = (id, label, problem, previousKind) => {
        const kind = problem ? problem.kind : null;
        if (kind === (previousKind || null)) {
            if (problem) ongoing.push(`${label}: ${problem.detail}`);
            return;
        }
        alerted.set(id, kind);
        if (problem) started.push(`${label}: ${problem.detail}`);
        else recovered.push(label);
    };

    for (const { id, data } of sources) {
        judge(id, `${data.source} / ${data.tenant}`, problemOf(data, nowSec), data.alertedProblem);
    }
    const problem = upcomingProblem(upcoming.count, upcoming.baseline);
    judge(UPCOMING_DOC_ID, "All sources", problem, upcoming.alertedProblem);

    return {
        started,
        ongoing,
        recovered,
        changed: alerted.size > 0,
        alerted,
        upcomingCount: upcoming.count,
        // The usual level only moves while the count is healthy, so a drop is still
        // measured against it on the following days
        upcomingBaseline: problem ? upcoming.baseline ?? null : upcoming.count,
    };
}

/** e.g. "[ToddleGo][Pipeline] 2 new problems". Gmail can filter on the tag. */
function alertSubject(report) {
    const n = report.started.length;
    if (n > 0) return `[ToddleGo][Pipeline] ${n} new problem${n === 1 ? "" : "s"}`;
    return "[ToddleGo][Pipeline] Recovered";
}

function alertBody(report) {
    const lines = [];
    const section = (title, items) => {
        if (items.length === 0) return;
        lines.push(`${title} (${items.length}):`);
        for (const item of items) lines.push(`- ${item}`);
        lines.push("");
    };
    section("New problems", report.started);
    section("Still broken", report.ongoing);
    section("Recovered", report.recovered);
    lines.push(`Activities starting in the next 7 days: ${report.upcomingCount}`);
    lines.push("", "Source health is in the Firestore collection `source_health`.");
    return lines.join("\n");
}

/**
 * Records one run of one tenant. Never throws: a health write that fails must not fail
 * the sync it describes.
 */
async function recordRun(source, tenant, run, { db = defaultDb, nowSec = Math.floor(Date.now() / 1000) } = {}) {
    try {
        const ref = db.collection(HEALTH_COLLECTION).doc(healthDocId(source, tenant));
        const snap = await ref.get();
        const health = nextHealth(snap.exists ? snap.data() : null, run, nowSec);
        await ref.set({ source, tenant, ...health }, { merge: true });
    } catch (e) {
        console.error(`⚠️ Could not record health for ${source}/${tenant}: ${e.message}`);
    }
}

/**
 * Runs one tenant's sync and records how it went.
 * @param {() => Promise<{summary: {mapped: number}}>} sync
 * @returns The sync's result; a sync error is recorded and thrown again.
 */
async function tracked(source, tenant, sync, options) {
    let result;
    try {
        result = await sync();
    } catch (e) {
        await recordRun(source, tenant, { error: e.message || String(e) }, options);
        throw e;
    }
    await recordRun(source, tenant, { count: result.summary.mapped }, options);
    return result;
}

/**
 * Checks every source and emails the team when a problem starts or ends.
 * @param {Object} p
 * @param {(message: {subject: string, text: string}) => Promise<void>} p.sendEmail
 * @returns The report from buildReport(). What was alerted is only saved after the email
 *   is sent, so a failed send is retried by the next check.
 */
async function runHealthCheck({ sendEmail, db = defaultDb, nowSec = Math.floor(Date.now() / 1000) }) {
    const collection = db.collection(HEALTH_COLLECTION);
    const snap = await collection.get();
    const sources = snap.docs.filter((d) => d.id !== UPCOMING_DOC_ID).map((d) => ({ id: d.id, data: d.data() }));
    const upcomingDoc = snap.docs.find((d) => d.id === UPCOMING_DOC_ID);
    const previous = upcomingDoc ? upcomingDoc.data() : {};

    const counted = await db.collection("activities")
        .where("startTime", ">=", nowSec)
        .where("startTime", "<", nowSec + UPCOMING_WINDOW_SEC)
        .count()
        .get();

    const report = buildReport(sources, {
        count: counted.data().count,
        baseline: previous.baseline ?? null,
        alertedProblem: previous.alertedProblem ?? null,
    }, nowSec);

    if (report.changed) {
        await sendEmail({ subject: alertSubject(report), text: alertBody(report) });
    }

    const batch = db.batch();
    for (const [id, kind] of report.alerted) {
        if (id !== UPCOMING_DOC_ID) batch.set(collection.doc(id), { alertedProblem: kind }, { merge: true });
    }
    batch.set(collection.doc(UPCOMING_DOC_ID), {
        count: report.upcomingCount,
        baseline: report.upcomingBaseline,
        alertedProblem: report.alerted.has(UPCOMING_DOC_ID)
            ? report.alerted.get(UPCOMING_DOC_ID)
            : previous.alertedProblem ?? null,
        checkedAt: nowSec,
    }, { merge: true });
    await batch.commit();
    return report;
}

module.exports = {
    HEALTH_COLLECTION,
    UPCOMING_DOC_ID,
    STALE_AFTER_SEC,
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
};
