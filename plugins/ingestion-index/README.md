
# Index-to-Index Pull-Based Ingestion (`ingestion-index` plugin)

## Summary

A new plugin, `ingestion-index`, adds an ingestion source of type `INDEX` to pull-based ingestion. A **source index**
keeps  documents permanently without indexing any field. A **target index** pulls from it and indexes the documents
with a real mapping so they are searchable. A search response processor, `source_from_index`, returns the original
document as `_source`, so the target does not need to store its own copy.

The plugin is **append-only**: deletes are not supported and there is no retention. Only a pointer into the source is
tracked.

## Motivation

- Keep the original data forever in a cheap, write-optimised form (no field indexing, no mapping conflicts) for faster ingestion.
- Build searchable projections of that data with a chosen mapping, and rebuild them (new mapping, new analyzers) by
  creating a new target that ingests from `earliest`. The source index is the system of record.
- Avoid storing the document twice: the target keeps an empty `_source` and the processor restores the original.
- Reuse the existing pull-based ingestion framework (pointer persistence, pause/resume, error strategies, lag stats)
  as `ingestion-kafka` does, without needing an external stream.
- The source index can be used to replay in future in current cluster or a remote cluster.

## Scope

| In scope | Out of scope |
|---|---|
| `INDEX` ingestion source (consumer, factory, pointer, config) | Propagating deletes from the source |
| `source_from_index` search response processor | Retention, rollover, TTL of the source |
| Unit, single-node and multi-node tests; README | Dynamic mapping propagation (core ingestion engine limitation) |
| | Reset by timestamp |
| | Any change to `server` |

## Design

```
writers -> source index --(pull per shard, ordered by _seq_no)--> target index -> search
           mapping: enabled=false                                  mapped fields,        |
           _source stored, kept forever                            empty stored _source  v
                                                      source_from_index: multi-get by _id from source
```

Components (package `org.opensearch.plugin.ingestion.index`)

### Read algorithm

1. Read the sequence-number stats of the shard's *active* primary (never a relocation target that is still
   initializing) and take the global checkpoint as the bound.
2. If the bound is below the position to read from, return nothing, and do not contact the source again for
   `idle_poll_interval`.
3. Refresh the source. The refresh starts after the bound was read, so every operation up to the bound is visible and an
   in-flight lower `_seq_no` cannot appear after a higher one was read and be skipped. If the refresh failed on a copy of
   the shard, nothing is read.
4. Search `_seq_no` in `[from, bound]`, sorted ascending, size capped at 10,000 and at the source's
   `index.max_result_window`, on `_shards:N|_primary`, with partial
   results disallowed. A timed-out or partially failed search returns nothing and does not advance.
5. Advance the position past the last document returned or, when the page was not full, past the bound: the rest of
   the range holds only overwritten or deleted documents and no-ops. A read that returns nothing still records its
   position.

Failures that can clear by themselves are retried and do not pause the shard: timeouts, rejections, circuit breakers,
unavailable shards and other `5xx`/`429` failures of the cluster, and a source primary that is relocating or
unassigned. After a timed-out search the next page is halved, and it grows back once searches succeed. A missing
source index, a missing `_source`, a request the source rejects (`4xx`), or a source index that was deleted and
recreated under the same name (its `_seq_no` values restart) is fatal and pauses the shard.

`latest` is the position after the global checkpoint, like a stream's high watermark: operations above it can be
rolled back on a primary failover and their `_seq_no` values reused.

Resuming after a restart is at-least-once: the boundary message of a shard can be applied again, which is harmless
because the same `_id` is indexed again.

## Configuration

### Ingestion source parameters (`ingestion_source.param.*`)

| Parameter | Default | Description |
|---|---|---|
| `source_index` | required | Concrete index to read (no alias, wildcard or data stream). Must not be the target, must have the same number of shards, and must not be hidden or a system index. |
| `idle_poll_interval` | `1s` | How long to leave the source alone after a read found it fully consumed. `0` reads on every poll. |

### Source index setting

| Setting | Default | Description |
|---|---|---|
| `index.ingestion_index.allow_as_source` | `false` | Set on the **source** index: whether an `INDEX` ingestion may read it. **`false` by default: an index cannot be read until its owner sets this to `true`.** Dynamic. |

The poller runs without the identity of the user who created the target, so this setting is what stops a user from
copying an index they cannot read. Setting it back to `false` pauses the ingestions that already read the index. If the source is not allowed yet or its primary is not available, initialization is
retried every 10 seconds. If it does not exist, is not a concrete index, has a different shard count or does not store
`_source`, the shard pauses; updating the ingestion source params reinitializes it.

Standard pull-based settings apply (`pointer.init.reset` as `earliest`, `latest` or `reset_by_offset`,
`poll.max_batch_size`, `error_strategy`, and others). Offsets are source shard `_seq_no` values.

### Processor: `source_from_index`

| Parameter | Default | Description |
|---|---|---|
| `source_index` | required | Where to fetch the original documents. |
| `ignore_missing` | `true` | Keep the stored `_source` when a document is missing; when `false`, fail the search. |
| `target_index` | none | Fill only the hits of this index. Set it when the pipeline is the target's `index.search.default_pipeline`, so that a search over the target and other indices leaves the other hits alone. |

`source_index` must be a single concrete index name. Requests that do not return `_source` (`_source: false`,
`stored_fields` that do not name `_source`, only `script_fields`) and hits of remote clusters are left untouched.


## Example

```json
PUT /events-raw
{ "settings": { "number_of_shards": 3 }, "mappings": { "enabled": false } }

PUT /_search/pipeline/events-source
{ "response_processors": [ { "source_from_index": { "source_index": "events-raw" } } ] }

PUT /events
{
  "settings": {
    "number_of_shards": 3,
    "index.replication.type": "SEGMENT",
    "ingestion_source.type": "INDEX",
    "ingestion_source.pointer.init.reset": "earliest",
    "ingestion_source.param.source_index": "events-raw",
    "index.search.default_pipeline": "events-source"
  },
  "mappings": {
    "_source": { "excludes": ["*"] },
    "properties": { "user": { "type": "keyword" }, "amount": { "type": "double" } }
  }
}
```

## Behaviour and limitations

- **Append-only. Deletes are not supported.** A document deleted from the source stays in the target and its `_source`
  can no longer be resolved. No tombstones are emitted. Overwriting a source `_id` is applied to the target as an upsert,
  and an intermediate version overwritten before it is read is never seen.
- **No retention.** Do not attach delete policies to the source or delete it while a target depends on it.
- Source and target must have the **same shard count**. Custom routing is kept: the target document gets the routing
  of the source document, and the processor uses it to fetch the source.
- **Dynamic mapping is not propagated** by the core engine: unmapped fields are not searchable in the target, but are
  still returned in `_source`.
- Use `"_source": {"excludes": ["*"]}` on the target rather than `enabled: false`; otherwise a request that filters
  `_source` fails on the target before the processor runs.
- Reset by timestamp is unsupported. Lag is approximate (gaps in `_seq_no` count as unread).
- The processor is asynchronous only, and its caller needs read access to the source index when security is enabled.
  Highlighting and similar features see the empty stored `_source`.

## Testing

Tests cover following areas:
- Core pieces: Offset/pointer and config parsing (IndexOffsetTests, IndexSourceConfigTests, IndexMessageTests), plus consumer-factory validation of the source index ( e.g. missing, hidden, alias, wrong shard count, no _source).
- Partition consumer : Paging and ordering, deletes and overwrites, idle polling, lag and pointers, source revocation and recreation, and retry or non-advance behaviour for timeouts, rejections, and failed refreshes.
- Search response processor and end-to-end:  Processor tests cover multi-get enrichment, missing docs, routing, cross-cluster hits, and factory validation.  Single-node tests check the full pipeline with a search pipeline, batching, and custom routing.
- Integration (IndexIngestionIT):  Multi-node tests cover replicas, never-refreshed sources, source revocation and resume, pointer survival across full restarts, node restarts, and overwrites. Few of them use timing-based waits and a tolerant replay check.



## Future work

- Propagate deletes (tombstones) if append-only is relaxed.
- A remote cluster can index from a source index.
- A writer will be included which can take envelop of ops_type and message so that delete can be propagated.


### Additional context

[Meta issue 16930](https://github.com/opensearch-project/OpenSearch/issues/16930)
