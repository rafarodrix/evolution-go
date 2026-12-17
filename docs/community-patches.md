# Community distribution

Base: official Evolution GO tag `0.7.3`, commit `80d7c72c0727e091425d10f5654b7ccf07e01abe`.
Upstream: https://github.com/evolution-foundation/evolution-go

## Patch inventory

| Source | Reviewed revision | State |
| --- | --- | --- |
| [PR 250](https://github.com/evolution-foundation/evolution-go/pull/250) | 213ceb8a593193055e5e456ecd1ed0964671b0d0 | Applied, disabled by default, not qualified |
| Local queue hardening | a2f1cc28e06b46aae72680d44fec7440d0eb875c | Applied, tests pending |
| Local lease fencing and due index | 361d7647caef229b988a9c616ccc6a63d796c14b | Applied, tests pending |
| [PR 251](https://github.com/evolution-foundation/evolution-go/pull/251) | 9dd0a6052b04483374e3ea8f9e97cd8efdc748b1 | Candidate; inspect diff and interactive interoperability |
| [PR 246](https://github.com/evolution-foundation/evolution-go/pull/246) | 9e44ebd54c90d1ef878bfcb914be0ca391392179 | Blocked on whatsmeow dependency qualification |
| [PR 244](https://github.com/evolution-foundation/evolution-go/pull/244) | 4495964fd7541e127469d60a87ea07165cdc4e0f | Candidate; split and review broad connection changes |

## Update process

Fetch official tags from the upstream remote. Resolve the selected annotated tag to a commit, review the official changes, and create a new candidate branch from that commit. Compare each recorded patch against the new base using git diff and patch identity (including semantic review). Reapply only changes still needed, with original author attribution and cherry-pick provenance. Never force-push the deployment branch or automatically deploy a pull request. Retain previous image digests and verify database migration compatibility before rollback. Preserve upstream license and notices.

## Qualification

Use Go version required by the selected upstream go.mod. Initialize required submodules at pinned revisions. Run go mod verify, go test ./..., go test -race ./pkg/events/webhook/ where supported, go vet ./..., and the official Docker build. Review dependency and image vulnerabilities. Test queue storage on real PostgreSQL and the supported SQLite configuration, restart recovery, lease fencing, bounded concurrency, duplicate webhooks, credential handling, retention and consumer idempotency. Verify Android, iOS and WhatsApp Web rendering and actual interaction events in a separate authorized instance. HTTP acceptance is not delivery evidence.

Keep WEBHOOK_DURABLE_QUEUE=false until qualified. Pending payloads and destination URLs may contain personal data and secrets: encryption/key lifecycle, database logging, backup retention and existing terminal row cleanup require review before activation. Retrying an ambiguous delivery may produce duplicates. The consumer must deduplicate within the authenticated provider scope.

Publish a distinct immutable image tag and digest only after all gates pass. Athlete Hub and Portal Syspro keep their domain rules outside this provider. No automatic production changes.
