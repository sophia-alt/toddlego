const nodemailer = require("nodemailer");
const { FEEDBACK_INBOX } = require("./feedbackEmail");

/**
 * Emails the team inbox from itself, through Gmail.
 * @param {string} appPassword - Value of the FEEDBACK_GMAIL_APP_PASSWORD secret.
 * @param {{fromName: string, subject: string, text: string, replyTo?: string}} message
 */
async function sendTeamEmail(appPassword, { fromName, subject, text, replyTo }) {
    const transport = nodemailer.createTransport({
        service: "gmail",
        auth: { user: FEEDBACK_INBOX, pass: appPassword },
    });
    await transport.sendMail({
        from: `${fromName} <${FEEDBACK_INBOX}>`,
        to: FEEDBACK_INBOX,
        replyTo,
        subject,
        text,
    });
}

module.exports = { sendTeamEmail };
