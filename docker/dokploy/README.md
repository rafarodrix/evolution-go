# Dokploy deployment

The existing production stack is Docker Raw. Its full configuration has not been captured in Git; do not replace it with the example stacks. The override in this directory only forwards queue environment settings. Apply the mapping to the existing evolution-go service, or combine it with a reviewed Git-backed base Compose. Preserve service name, container name, networks, ports, database and volumes.

Use the same persistent encryption key across redeploys; keep secrets exclusively in Dokploy. Queue activation remains opt-in after disposable PostgreSQL qualification and backup.

For a reproducible build, pin the full Git commit in build.context and supply that same SHA as build.args.REVISION. VERSION defaults to the repository VERSION file. The OCI revision label and startup log expose the supplied revision, not an independently verified Git provenance. If no revision is supplied, it is unknown. Use a unique image tag for each qualified revision and preserve the preceding image for rollback.

Healthcheck uses /server/ok; this is HTTP liveness, not proof of database, queue or WhatsApp readiness. Verify those separately. Confirm that the configured SERVER_PORT matches the actual service.

Before a rollout, back up the existing databases and session storage, preserve the queue key and capture the current image ID and Compose configuration securely. Do not print expanded Compose or environment secrets. Use docker compose config --quiet for syntax validation.

Rollback: restore the previous reviewed Compose and image reference without deleting volumes or databases. Never switch to an older build that cannot read pending encrypted records without first draining or planning their recovery. Database schema rollback requires separate compatibility assessment. Do not use down -v.

Queue diagnostics: see docs/durable-queue-operations.md. Successful deliveries delete their pending row; refused/expired rows retain limited metadata temporarily. Invalid explicit configuration or failure to initialize an enabled durable queue aborts startup. Runtime storage failure uses bounded, non-durable memory fallback. Monitor explicit storage and capacity errors.

## NATS and /natsws

The checked-in Manager bundle contains no literal /natsws and the Go HTTP router does not provide that endpoint. Do not add a dummy route or expose a broker without authentication. Inspect the browser Network initiator and reverse-proxy access logs (redact secrets), identify the client and verify whether NATS is intentionally enabled. With no NATS URL the producer no longer attempts a default localhost connection. Requested publication while disconnected returns an error. Core NATS publish is not a delivery acknowledgement. No claim is made that the external 404 source is fixed.
