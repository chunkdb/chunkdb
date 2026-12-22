# WAL barrier and repair errors

FLUSH WAL waits for all serving tables' barriers and reports an unknown outcome if any occurred, otherwise it reports the first definite error.
A table fenced by an overlapping rollback-boundary sync failure cannot complete a FLUSH WAL barrier or advance its slot frontier.
SWAP TABLES stops at its first failed barrier. A failed barrier reports `OUTCOME_UNKNOWN stage=barrier_sync` with the affected `table`.
SHOW STATUS and DESCRIBE expose the fence, and RECOVER TABLE or a writer restart runs recovery before another barrier can succeed.

If WAL repair or a required sync for earlier acknowledgements fails while establishing a rollback boundary, the pending conditional write or COMMIT reports INTERNAL and applies nothing. The table requires recovery.
A conditional or ordinary write whose own WAL append repair fails reports `OUTCOME_UNKNOWN stage=wal_append_repair`. Recovery decides whether it is applied.
APPLY answers INTERNAL while the follower is fenced, including after a snapshot generation publication fails and the push's revision is already visible.
