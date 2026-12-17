# Connection lifecycle (process-local)

All API service constructors now share one synchronized registry. A session owns its client, metadata, stop broadcast, completion signal and tracked workers. A reservation is made before asynchronous startup. Only its owner finishes it after disconnect, event-handler removal, tracked worker completion and database status update. Stop timeouts preserve ownership and reject replacement until cleanup completes.

Explicit reconnect, forced reconnect, disconnect, logout and delete serialize lifecycle operations per instance. Explicit stop no longer recursively starts another client. Reconnect does not require an already connected client. QR rotation and presence workers observe session cancellation. Message dispatch uses a stable client reference and checks it before reserving poll intent; an in-flight provider call can still become uncertain.

Limitations: this is process-local, not a distributed lease; use one Evolution replica for a given instance. Provider calls and repository operations may still delay cleanup. Existing mutable MyClient settings and asynchronous webhook/message persistence require separate race and ordering review. Automatic re-pairing after logout is no longer implicit; consumers must request connection/pairing explicitly. The full provider behavior is not established by registry unit tests.

Qualification: run Go race tests and exercise parallel connect/reconnect, disconnect while starting, failed proxy/auth startup, QR timeout, logout, force reconnect, delete, presence jobs and dispatch during reconnect on isolated WhatsApp instances. Confirm sessions remain stable across Dokploy restart and status/webhooks are compatible with consumers.
