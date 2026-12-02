# XRAY isolated PostgreSQL race — one-shot CI

Synthetic laboratory only. No production data, external database credentials, broker, Sheets, production dispatch or cron. Workflow is manual only. PostgreSQL trust authentication is confined to the disposable runner service; never use it for a real server. No paid runner. The mutable postgres:17 image tag and installed driver are recorded or pinned as applicable.

Actions → XRAY isolated PostgreSQL acceptance → Run workflow (main). A passing result requires 16 distinct PostgreSQL backends, common positive time overlap, observed actual lock wait, 1 claim, 15 BUSY and independently read matching stored state. Missing evidence fails closed. The scope is ephemeral PostgreSQL acceptance only, not remote Neon concurrency or production recovery. Deferred-trigger limitations remain; independent observer and external publication are out of scope.

Local offline validation: python -m unittest -v. Real CI remains untested until a completed run and logs are independently verified. To stop future use, do not dispatch the workflow. No changes to any other repository.
