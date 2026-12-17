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
