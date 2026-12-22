# Slot takeover

Takeover closes the old watcher with best-effort `KILLED reason=slot_takeover`.
It preserves only received, validated ACKs; delivered but unacknowledged events replay for the replacement.
An authorized TAKEOVER can replace a watch as soon as its WATCH success reply arrives, even before its first push.
A WATCH that overlaps a pending takeover reservation receives `SLOT_BUSY reason=takeover_pending`.
TAKEOVER can also return that reason while the holder is preparing its WATCH success reply or returning its connection after UNWATCH.
A partial frame or pinned TLS retry closes without injecting an error inside the frame.

A failure after slot metadata replacement returns `OUTCOME_UNKNOWN stage=slot_records`.
Recover the table or restart the writer before retrying; its ACK or slot change may already be published.

[Feed reference index](../FEED.md)
