# Slot takeover

Slot takeover fences old ACK validation, persists the accepted ACK, and closes the old socket before publishing its replacement claim.
The replaced watch receives best-effort `KILLED reason=slot_takeover`; partial or pinned TLS output closes without an injected error.
Once a WATCH SLOT success reply arrives, an authorized TAKEOVER can target that watch immediately, including before its first push.
A request overlapping a pending takeover reservation receives `SLOT_BUSY reason=takeover_pending`.
TAKEOVER can also receive that reason while the holder is still preparing its WATCH success reply or returning its connection after UNWATCH.

An ambiguous durable-slot metadata publication reports `OUTCOME_UNKNOWN stage=slot_records` and fences table writes until recovery.
Takeover propagates this outcome to the replacement instead of installing a new watch after failed ACK publication.
