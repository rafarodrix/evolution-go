# Durable queue operations

The queue is opt-in and uses the PostgreSQL users database. SQLite is only an authentication-store option in the current upstream architecture.

Set WEBHOOK_QUEUE_KEY to a securely generated standard Base64 encoding of 32 random bytes (for example, generate locally using openssl rand -base64 32). Keep the same secret across restarts and replicas. Do not commit it or paste it into logs. Keep the feature disabled until qualification. Drain the old queue before migrating plaintext records or changing keys. Existing pending plaintext rows cause initialization to fail; they are not silently transmitted or deleted. Existing terminal rows are scrubbed during initialization. Historical backups need their own retention policy.

The current key is required to read pending events. Online key rotation is not implemented. Drain all pending rows before changing the key and retain the old key securely for relevant backups. Initialization failures still fall back to legacy in-memory delivery; monitor the startup log. A database write failure also falls back to the legacy path, so durable delivery is not guaranteed under storage failure.

Run the PostgreSQL integration test with WEBHOOK_TEST_POSTGRES_DSN pointing to a disposable test database, never production. The test creates and drops a randomly named schema. Run go test ./pkg/events/webhook/ -run TestDurableQueuePostgres -count=1. No database test is implied by a skipped result.

Diagnostics (read-only, restricted operator access):

```sql
SELECT status, count(*) AS events,
       min(created_at) AS oldest_created_at,
       min(next_at) FILTER (WHERE status = 'pending') AS next_attempt
FROM webhook_pending
GROUP BY status;
```

No URL, payload or credential should be included in diagnostics. Finished rows retain metadata for seven days. The provider may deliver duplicates; receiving applications must deduplicate.
