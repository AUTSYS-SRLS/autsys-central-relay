# Durable Relay messages (pre-deployment checklist)

The Relay retains its existing REST endpoints, protocol 2, Manager auth, event and command JSON, HTTP 202 acceptance, duplicate HTTP 200, and explicit ACK requests. Redis is the transport authority; no in-memory fallback is permitted.

## Configuration
- Set `AUTSYS_RELAY_MESSAGES_REDIS_URL` to a persistent Redis/Render Key Value instance. For existing installations, `AUTSYS_MANAGER_BINDINGS_REDIS_URL` is a fallback.
- Configure Redis persistence and backup appropriate for desired message durability. Redis memory-only persistence settings can still lose data after Redis process restarts.
- Confirm staging Redis access from the deployment and that its credentials are not exposed to Android/Windows Managers.
- Set AUTSYS_RELAY_MESSAGES_PREFIX only for isolated tests or dedicated staging; production uses the default namespace. Mixing old and new namespaces on the same environment makes messages invisible.
- Do not deploy a version with a missing Redis URL: startup intentionally fails rather than accepting lossy messages.

## Delivery semantics
- POST commits payload + pending index + dedup index atomically before responding 202. Redis outages yield 503; sender should retry the same ID.
- GET does not consume. Central or Manager can fetch repeatedly; ACK removes pending records atomically.
- ACKed **events** retain their dedup history until their declared expiry, protecting against late sender retries. ACKed **commands** intentionally release the ID so Centrale can regenerate an update assignment after a completed delivery; this matches the legacy protocol.
- Messages expire after the protocol's existing capped TTL; expiry can remove an undelivered message by design. Guarantee beyond TTL requires raising the protocol limit or changing the retention policy in a separate change.
- Expired-message cleanup is invoked during enqueue. Acknowledge confirmation is not the same as consumer business-level application.

## Validation
- GitHub Actions uses Redis 7 and runs integration tests for process-independent access, duplicate retries, FIFO ordering, expiry, capacity, concurrent enqueues, and Redis outage.
- A second HTTP integration test runs the actual Relay across a real process restart, verifies that both mailboxes survive, checks ACK, and validates command regeneration.
- Before production rollout, verify Windows and Android Manager retries after 503 and after timeouts, and verify AUTSYS Centrale event ingestion / command ACK ordering against staging.
- Run a staged rolling upgrade during a verified empty queue. In-memory messages accepted by the *old* Relay **cannot be migrated retroactively** by this patch. Drain existing queues with Centrale before replacing old instances.
- After upgrading confirm `/diag`, event ingestion, Central ACK, command delivery to both Manager platforms, and Central command ACK.
- This PR must **not** be merged/deployed until integration CI passes and staging compatibility is confirmed.

## Known limits
- Redis durability depends on Redis persistence configuration; this is not a guarantee of disk-fsynced writes.
- The Relay remains a transport component, not the authoritative source of licenses or releases.
- Sender recovery capabilities are not proven by this repository alone; inspect the two Manager applications and AUTSYS Centrale implementations before claiming automatic recovery.

## Redis connection recovery (0.3.2)
- Initial Redis connection failure still prevents startup. After a successful connection, unexpected socket loss triggers indefinite reconnect attempts with capped exponential backoff and jitter (at most about 10.2 seconds between attempts, plus connection time).
- The Redis offline queue remains disabled. Reads, writes and ACKs fail with HTTP 503 while the mailbox connection is unavailable; senders retain their existing retry responsibility. No successful acceptance is returned until Redis confirms the write.
- /health returns HTTP 503 while the mailbox client is not ready and returns 200 after recovery. MAILBOX_REDIS_READY and MAILBOX_REDIS_RECONNECTING identify recovery in logs.
- The HTTP regression test isolates a TCP proxy to test repeated real Redis socket outages in the same Relay process, without changing production Redis, stopping the test Redis server or touching other namespaces. It checks rejection of uncommitted operations, preservation of accepted messages, retry deduplication and ACK recovery.
- Manager binding and licensing protocols, Redis keys, mailbox semantics and message TTL are unchanged.
