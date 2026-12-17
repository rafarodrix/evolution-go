# Durable queue operations

The queue is opt-in and uses the PostgreSQL users database. SQLite is only an authentication-store option in the current upstream architecture.

Set WEBHOOK_QUEUE_KEY to a securely generated standard Base64 encoding of 32 random bytes (for example, generate locally using openssl rand -base64 32). Keep the same secret across restarts and replicas. Do not commit it or paste it into logs. Keep the feature disabled until qualification. Drain the old queue before migrating plaintext records or changing keys. Existing pending plaintext rows cause initialization to fail; they are not silently transmitted or deleted. Existing terminal rows are scrubbed during initialization. Historical backups need their own retention policy.

The current key is required to read pending events. For staged rotation, first deploy the current key as active and the next key in WEBHOOK_QUEUE_PREVIOUS_KEYS on all replicas. Then deploy the next key as active and retain the former key in WEBHOOK_QUEUE_PREVIOUS_KEYS on all replicas. New writes use only the active key. Keep former keys until every pending row written with them is delivered or expired, and for relevant backups. Do not remove a key based solely on elapsed time if a replica still writes with it. Existing ciphertext is not rewritten in place. At most four previous keys are accepted. Initialization failures still fall back to legacy in-memory delivery; monitor the startup log. A database write failure also falls back to the legacy path, so durable delivery is not guaranteed under storage failure.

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

## Compose and Dokploy

The Compose examples forward all six queue settings from the deployment environment, with the queue disabled by default. For a custom Compose deployment, add the following entries to the existing service environment mapping (do not replace its other settings):

```yaml
      # Fila persistente de webhooks (opcional, PostgreSQL)
      WEBHOOK_DURABLE_QUEUE: "${WEBHOOK_DURABLE_QUEUE:-false}"
      WEBHOOK_QUEUE_KEY: "${WEBHOOK_QUEUE_KEY:-}"
      WEBHOOK_QUEUE_PREVIOUS_KEYS: "${WEBHOOK_QUEUE_PREVIOUS_KEYS:-}"
      WEBHOOK_RETRY_DELAYS: "${WEBHOOK_RETRY_DELAYS:-5s,15s,1m,5m,15m,1h}"
      WEBHOOK_TIMEOUT_SECONDS: "${WEBHOOK_TIMEOUT_SECONDS:-10}"
      WEBHOOK_RETENTION: "${WEBHOOK_RETENTION:-72h}"
```

Set the key in the deployment secret/environment store, not Git. Enable the queue only after PostgreSQL qualification and backup. A Dokploy Docker Raw deployment stores its Compose independently: merging this repository does not update that raw Compose. Apply the mapping there once, or migrate to a reviewed Git-backed Compose preserving the existing service, network, database and volumes. The example stacks are not replacements for a running production stack.

Successful HTTP 2xx delivery deletes the pending row immediately (subject to successful database deletion); refused and expired rows retain scrubbed metadata for seven days. The retry delay repeats at its final value until retention expires. A non-retryable HTTP response can terminate delivery earlier.

Explicit invalid queue settings are rejected before initialization (boolean, positive retention and retry delays, timeout 1–600 seconds). An invalid configuration is logged without values and the current fallback remains in-memory delivery. Queue SQL logging is disabled to avoid leaking parameters or driver diagnostics. Monitor the generic storage_error messages. For capacity monitoring, run the following read-only query on the users database; it reports logical encrypted payload bytes, not physical disk use:

```sql
SELECT count(*) AS pending_events,
       COALESCE(sum(octet_length(body)), 0) AS pending_ciphertext_bytes,
       min(created_at) AS oldest_pending
FROM webhook_pending WHERE status = 'pending';
```

There is no hard capacity quota yet. Do not delete pending events automatically to reclaim space; investigate receiver failures, retention and disk capacity first.

Legacy and storage-failure fallback now admits at most 128 simultaneous destination deliveries and 128 MiB of retained payload copies per process. An excess event returns a producer error; this is overload protection, not reliable persistence. Existing callers may log and discard this failure; operators must monitor capacity errors. Identical global and instance destination strings are dispatched once. Persistent PostgreSQL storage has no hard quota yet.

Release policy: invalid explicit webhook configuration and failure to initialize an explicitly enabled durable queue now abort startup. This supersedes the earlier startup fallback policy. Runtime storage failures still use bounded memory fallback, which is not durable; monitor errors and capacity. No automatic deletion of pending rows is introduced.
