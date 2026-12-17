# Poll dispatch operation API

Authenticated instance token required.

GET /polls/operations?idempotencyKey=event-1

- 200: persisted provider acceptance (not delivery or response).
- 202: reservation exists; outcome not confirmed. Never automatically resend.
- 404: no reservation visible in the authenticated instance.
- 400: invalid key.
- 503: storage unavailable. Do not infer absence.

POST /send/poll with the same idempotencyKey and unchanged request returns the existing operation. A different request with that key returns 409. The key is scoped to the authenticated instance. Consumers should retain the original key and request. A 503 does not establish that no message was sent.

Legacy sends without keys do not receive the same cross-request protection. Automatic evidence-based reconciliation is not yet implemented. The operation lookup does not contact the provider. No production deployment has been performed.

An authenticated inbound vote can reconcile a dispatching poll only when the original creation key is marked from-me, the vote decrypts, its nonempty selections resolve against the exact instance/chat/message catalog, and storage succeeds. This does not resend the poll or prove delivery to all recipients. Missing or ambiguous evidence leaves the operation pending. Consumer timestamp ordering remains necessary.

Exact outgoing delivered/read receipts may reconcile a dispatching catalog row to accepted. Ordinary messages and mismatched instance/chat/message identifiers are no-ops; no resend is performed. Results use a repeatable-read PostgreSQL snapshot across vote and catalog queries. Receipt semantics and LID aliases must be qualified on real clients; no cross-chat guessing.
