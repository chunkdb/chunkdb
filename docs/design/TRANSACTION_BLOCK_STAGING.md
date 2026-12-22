# Prepared physical block staging

COMMIT uses this stage for every sparse block edit of a transaction. The stage turns [rebased rows](TRANSACTION_BLOCK_DELTAS.md) into byte edits and buffers, so that nothing after the durable decision can allocate or fail.
The [commit path](TRANSACTIONS_DESIGN.md) supplies the revision, writes the WAL and applies the stage after the decision.

## Allocation-aware storage

A transaction must reserve the memory of its replacement buffers before it asks for them. A vector can request more than its size, so an estimate is not enough.

- `ChunkVars` keeps its encoded data and entry offsets in vectors with a scoped allocator. The allocator charges each actual request before it forwards it.
- An ordinary buffer has no transaction account. It pays only a small prefix that records its extent, alignment and upstream resource.
- A staged buffer names an accounting policy. The prefix keeps that policy alive until the buffer is freed, and the charge returns after the memory does.
- Allocators travel with their buffers on swap and move. A plain copy selects the ordinary allocator.
- `ChunkVars::Encode()` returns `const ChunkVars::EncodedStorage&`, the vector with this allocator. Code that needs a `std::vector<std::uint8_t>` copies the range.

Allocation and policy changes never enter storage and never take a storage lock.

## Prepared stage

`PreparedTxnBlockStage` can be moved, and cannot be copied or assigned. The caller holds the locks of all its chunks, in canonical order, until the stage is destroyed.

Preparation checks every chunk binding first. It then builds:

- replacement fixed and presence bytes, with the original byte of each touched position;
- one complete replacement variable section for each chunk whose text or bytes change;
- the new written flag, present-block count and, for a first write, the default chunk columns;
- a history node with the state before the commit, when an open snapshot can need it.

The original variable section also gets a reservation, because it can become history. A failure during preparation releases every reservation and leaves the live chunks unchanged.

Applying the stage swaps buffers and writes bytes. It does not allocate, call back, load or validate. `Undo()` restores the chunks in reverse order. A stage that was applied and not committed undoes itself when it is destroyed.

## Snapshots that open during a commit

COMMIT reserves its revision and then reads the count of open snapshots.

- With no open snapshot, the stage keeps no state from before the commit. A snapshot that opens later has a revision at or above the reserved one, and waits until the commit is published.
- With an open snapshot, the stage prepares a complete charged before-state and its history node while all chunk locks are held. If that does not fit the budgets, COMMIT is refused before any edit.

Reading the count before the revision is reserved would miss a snapshot that opens in between.

## Who pays after publication

- A replacement variable section becomes ordinary chunk storage. It stops counting against the transaction. Its policy stays with it, so a later write that grows the section updates the policy's byte count. The [variable growth benchmark](../../bench/README.md#variable-growth-after-a-transaction) measures that write.
- A history node moves to the table's history budget under the history mutex. Its full size is admitted once, before the transaction's charge is released. Pruning returns the bytes as the buffers are freed.
- The history budget lives in a separate shared object, so retained buffers never point to a closed session or engine.

Existing history nodes that a plain write created keep their estimated cost in the same budget.

## Tests

`txn_block_stage` tests check exact quota limits, upstream allocation failure, multi-chunk undo, growth past both original capacities, and that apply and undo make no allocation requests.
They also open a snapshot before and after the revision is reserved, and destroy the session before history is pruned.
