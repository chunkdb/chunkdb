# Checks

```text
CREATE TABLE units (hp i16 CHECK (hp >= 0), max_hp i16 NULL) CHECK hp_max (hp <= max_hp)
ALTER TABLE units ADD CHECK (hp < 10000)
ALTER TABLE units DROP CHECK hp_max
```

A check refuses a block only when its condition is false: NULL (unknown) passes, as in SQL, unlike WHERE; write `hp IS NOT NULL` or use DROP NULL to refuse NULL.
It reads the block's columns and its position (`pos_x`, `pos_y`, `pos_z`); parameters, chunk columns, NOW() and EXISTS are refused.
An unnamed check is named `column_check` after its column, or after the first column it reads (`check` when it reads none), with `_2`, `_3` and so on when that name is taken.

Checks apply to the resulting block, including defaults and any values a write keeps. They cover SET BLOCK, SET CHUNK, SET CHUNKS and SET over AREA or BLOCKS, including conditional writes, projected forms and BLOCKS edits.

In a transaction, checks that read a DEFAULT COMMIT_TIME column wait for the stamp at COMMIT. Every write statement enforces the other checks immediately. COMMIT checks every changed block. See [Commit time](commit-time.md).

DELETE always passes; a check that cannot be evaluated, such as one dividing by zero, refuses the write with INVALID_ARGUMENT or OUT_OF_RANGE naming the check and the block.
A table without checks evaluates nothing when it is written.
A DEFAULT that fails a check is accepted by the schema change and refused only at the first write that gives a new block that DEFAULT.

ADD CHECK evaluates every stored block as DROP NULL checks values, and refuses with CHECK_FAILED for the first block that fails it or cannot evaluate it.
While it runs, writes must pass the new check too; a restart or RECOVER TABLE drops an interrupted ADD CHECK.
ADD CHECK and DROP CHECK each publish a schema version, and every version keeps the checks it had.
RENAME COLUMN renames the column in the checks too.
DROP COLUMN and ALTER COLUMN TYPE ... USING refuse a column a check reads; a type change without USING keeps the checks when they still type-check.
ADD COLUMN takes no CHECK: add the column, then ADD CHECK.

[Table reference index](../TABLES.md)
