# Remote Neon acceptance (manual, synthetic only)

Use the dedicated acceptance-lab branch and nasdaq_lab database. Add three repository Actions secrets, each a direct (not pooled) connection string for its exact restricted role:
- XRAY_NEON_A: xray_lab_a
- XRAY_NEON_B: xray_lab_b
- XRAY_NEON_OBSERVER: xray_lab_observer

Never use the owner role, commit connection strings, share credentials in chat, or run this against production. Review the exact workflow and code before adding secrets. The admission epoch must be created by the authorized lab owner separately and must have at least 180 seconds remaining at preflight. Do not reuse an epoch. Run only from main, once per admission. This job has no scheduler and no access to Sheets or trading APIs.

Acceptance: 16 distinct direct TLS PostgreSQL sessions, positive common overlap, observed lock wait, exactly one winner, 15 BUSY, successful terminal commit and independent observer with matching SHA-256 before expiry. The actual database record must be read independently after the run. Real remote CI remains untested until those records exist. Local ephemeral CI success is not remote acceptance.

Secrets should be removed from the repository after the one-shot experiment; rotate the dedicated lab credentials if exposure is suspected. No production recovery authority.
