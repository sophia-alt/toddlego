// Offline tests for how a sync treats stored activities (utils/sourceSync.js): stamping
// the ones it confirmed, marking cancelled ones, and removing unlisted ones.
process.env.TZ = "America/Los_Angeles"; // same as index.js, before any Date is created
process.env.GCLOUD_PROJECT = process.env.GCLOUD_PROJECT || "offline-test";

const test = require("node:test");
const assert = require("node:assert");
const { verifiedFields, markCancelled, removeUnlisted } = require("../utils/sourceSync");

const NOW = 1797273000;
const DAY = 24 * 60 * 60;

/** A stored activity doc, as a Firestore query returns it. */
const stored = (id, data) => ({ id, ref: `ref:${id}`, data: () => data });

/** Records the writes a sync queues. */
function recordingQueue() {
    const sets = [];
    const deletes = [];
    return {
        sets,
        deletes,
        set: (ref, data, options) => sets.push({ ref, data, options }),
        delete: (ref) => deletes.push(ref),
    };
}

test("a listed activity is stamped as checked and not cancelled", () => {
    assert.deepStrictEqual(verifiedFields(NOW), { lastVerifiedAt: NOW, cancelled: false, cancelledAt: null });
});

test("a stored activity the source cancels is marked, not deleted", () => {
    const queue = recordingQueue();
    const previous = [stored("a", { startTime: NOW + DAY }), stored("b", { startTime: NOW + DAY })];
    const marked = markCancelled(queue, previous, ["a"], NOW);

    assert.strictEqual(marked, 1);
    assert.deepStrictEqual(queue.deletes, []);
    assert.deepStrictEqual(queue.sets, [{
        ref: "ref:a",
        data: { cancelled: true, cancelledAt: NOW, lastVerifiedAt: NOW },
        options: { merge: true }, // title, time and venue stay as they were
    }]);
});

test("a cancelled event that was never stored is not created", () => {
    const queue = recordingQueue();
    assert.strictEqual(markCancelled(queue, [], ["never-shown"], NOW), 0);
    assert.deepStrictEqual(queue.sets, []);
});

test("an activity cancelled on an earlier run keeps its first cancelled time", () => {
    const queue = recordingQueue();
    const previous = [stored("a", { startTime: NOW + DAY, cancelled: true, cancelledAt: NOW - DAY })];
    markCancelled(queue, previous, ["a"], NOW);
    assert.deepStrictEqual(queue.sets[0].data, { cancelled: true, cancelledAt: NOW - DAY, lastVerifiedAt: NOW });
});

test("upcoming activities the source no longer lists are removed; cancelled and past ones stay", () => {
    const queue = recordingQueue();
    const previous = [
        stored("listed", { startTime: NOW + DAY }),
        stored("cancelled", { startTime: NOW + DAY }),
        stored("gone", { startTime: NOW + DAY }),
        stored("past", { startTime: NOW - 3600 }), // expires on its own after it ends
    ];
    const removed = removeUnlisted(queue, previous, ["listed"], ["cancelled"], NOW);
    assert.strictEqual(removed, 1);
    assert.deepStrictEqual(queue.deletes, ["ref:gone"]);
});
