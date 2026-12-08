const { onSchedule } = require("firebase-functions/v2/scheduler");
const { FEEDBACK_GMAIL_APP_PASSWORD } = require("../utils/secrets");
const { sendTeamEmail } = require("../utils/mailer");
const { runHealthCheck } = require("../utils/sourceHealth");

/**
 * Source Health Check (Daily)
 * Emails the team inbox when a structured source stops running, fails or returns no events
 * twice in a row, or when the number of activities in the next 7 days drops by half; and
 * again when it recovers. A source that stays broken is not emailed about every day.
 */
exports.sourceHealthCheck = onSchedule(
    {
        schedule: "0 13 * * *", // Every day at 13:00 UTC, after the last sync (CivicPlus, 11:00)
        secrets: [FEEDBACK_GMAIL_APP_PASSWORD],
        timeoutSeconds: 120,
        memory: "256MiB",
    },
    async (event) => {
        const report = await runHealthCheck({
            sendEmail: (message) => sendTeamEmail(FEEDBACK_GMAIL_APP_PASSWORD.value(), {
                fromName: "ToddleGo Pipeline",
                ...message,
            }),
        });
        console.log(`🩺 Source health: ${report.started.length} new problems, ` +
            `${report.ongoing.length} still broken, ${report.recovered.length} recovered, ` +
            `${report.upcomingCount} activities in the next 7 days`);
    },
);
