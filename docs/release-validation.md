# Release qualification — PR #2

Run on the exact candidate commit, using Linux Docker (CGO dependencies required). Do not use production credentials or production database.

```powershell
git status --short
git diff --check origin/main...HEAD
docker build --target build -t evolution-go:release-test .
docker run --rm --entrypoint sh evolution-go:release-test -c "go mod verify && CGO_ENABLED=1 go test -race -count=1 ./... && CGO_ENABLED=1 go vet ./..."
docker build -t evolution-go:release-candidate .
```

Run the webhook PostgreSQL integration test against a disposable PostgreSQL 18 database using WEBHOOK_TEST_POSTGRES_DSN; confirm it is not skipped. Verify encrypted storage, lease fencing, restart recovery, key rotation, fallback limits and startup rejection of invalid configuration.

Operational acceptance: parallel reconnect, QR timeout, logout, proxy failure, temporary network interruption, SIGTERM and startup restoration; send text, documents, stickers, polls, buttons and lists in test accounts and verify Portal Syspro and Athlete Hub consumption. Validate /server/connections authentication. Record /natsws requests and whether NATS is enabled; do not expose a new unauthenticated endpoint merely to suppress 404.

Before deployment, inspect the actual Dokploy Compose (redact secrets), pass the queue variables, configure stop_grace_period: 50s, pin the tested commit and image revision, back up database and authentication volumes, preserve rollback image. Docker Raw is not updated by repository Compose changes automatically. Do not merge/deploy until required tests pass.

For NATS disabled, confirm no implicit connection attempts on startup. For an enabled but unavailable broker, confirm requested publication returns an error. For the Manager 404, capture the Network initiator and reverse-proxy request source. Do not change the production reverse proxy without evidence.

Community reconciliation: upstream #195 (also #125/#159/#177) Archive panic and #187 disconnect subscription preservation applied; #137 mention helper and tests adapted to the current session-aware sender. #143/#244 empty NATS already covered. Do not bulk merge overlapping lifecycle PRs. #251/#246 transport changes require device qualification; defer unrelated features. #254 startup auth-store retry and Brazil number policy #208 need separate regression evidence; no broad behavior change in this release without qualification.
