# Explain a read

```text
EXPLAIN GET BLOCKS FROM table WHERE condition ...
EXPLAIN GET BLOCKS x0 y0 [z0] TO x1 y1 [z1] FROM table ...
EXPLAIN GET AREA ...
EXPLAIN SCAN CHUNKS ...
EXPLAIN AGGREGATE ...
```

EXPLAIN reports how a read will find its blocks, without reading a chunk. Put it in front of the complete statement, with the same options and parameters. Check HELLO for `explain` before sending it.

The report comes from the code that runs the read. EXPLAIN needs the same rights and returns the same error for an unknown table or column, a wrong option or a wrong cursor. It works on read-only servers and in transactions wherever the read does.

## Example

The table `forest` has a ready index `by_height` on the column `height`.

```text
EXPLAIN GET BLOCKS FROM forest WHERE height >= 10 AND kind = 3
```

```json
{
  "statement": "GET BLOCKS",
  "table": "forest",
  "access": "index",
  "index": {
    "name": "by_height",
    "column": "height",
    "prefix": null,
    "ranges": [{"low": 10, "include_low": true, "high": null, "include_high": true}]
  },
  "residual": "kind = 3",
  "reason": null,
  "detail": null,
  "allow_scan": "not_needed",
  "refused": false
}
```

## Fields

- `statement` and `table`: the read.
- `access`: `index`, or `scan` for a read that walks chunk coordinates.
- `index`: the index that fits WHERE, or null. A scan also names it when the read cannot use it. For `statement_scans`, `no_condition`, `small_selection` and `end_of_area` it is null because no index is looked up.
- `ranges`: the key bounds in the index, as values of the column. A null bound is open. An empty list means that no value can match. A bound that the column cannot hold appears as the nearest value it can hold. Bounds of a prefix index are cut to its length, so text can end inside a character.
- `residual`: the part of WHERE that the bounds do not decide, as you wrote it, or null. For a scan and for a prefix index it is the whole condition. The read still checks the whole condition on every block it returns.
- `reason`: why the read is a scan, or null.
- `detail`: the reason in words. The text can change between versions.
- `allow_scan`: `needed` if the read runs only with ALLOW SCAN, `not_needed` if it runs without it, or `on_index_limit` if it needs ALLOW SCAN only when the index has too many candidates.
- `refused`: true if the statement as written fails with INVALID_ARGUMENT and this `reason`.

EXPLAIN does not visit the index, because that is the work the read would do. A rectangle or a page in a transaction can therefore still return `reason=index_candidate_limit`, which `on_index_limit` announces. Damage in an index file shows only after a read has met it.

EXPLAIN reports a refusal instead of returning it as an error, so the reply always shows the plan. The report describes the moment of the statement. An index can appear, disappear or lag behind before you send the read.

## Reasons for a scan

| `reason` | Why the read walks coordinates |
| --- | --- |
| `no_index` | WHERE cannot use an index, or AFTER continues a scan. |
| `index_unavailable` | The index cannot be read now, or AFTER continues a page of an index that this read cannot use. ALLOW SCAN then helps only from the first page. |
| `index_candidate_limit` | One page covers more than 16,384 chunks. Set a smaller LIMIT. |
| `small_selection` | The rectangle covers at most 16 chunks. |
| `option_off` | The connection leaves `block_value_lookup` off and the read has no ALLOW SCAN. `index` and `detail` tell whether an index fits, or whether the read would need ALLOW SCAN with the option on. |
| `no_condition` | The rectangle has no WHERE. |
| `statement_scans` | GET AREA, SCAN CHUNKS and AGGREGATE never use an index. |
| `end_of_area` | AFTER names the last chunk of the rectangle, so the page is empty. |

[Find blocks by value](block-value-lookups.md) describes which conditions select an index.

In a transaction, EXPLAIN as the first statement takes the snapshot. It adds nothing to what COMMIT checks and does not count toward the read limit.

[Block reference index](../BLOCKS.md)
