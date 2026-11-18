# eventstore

A collection of reusable database connectors, wrappers and schemas that store Nostr events and expose a simple Go interface:

```go
type Store interface {
	// Init is called at the very beginning by [Server.Start], after [Relay.Init],
	// allowing a storage to initialize its internal resources.
	Init(context.Context) error

	// Close must be called after you're done using the store, to free up resources and so on.
	Close() error

	// QueryEvents returns events that match the filter
	QueryEvents(ctx context.Context, filter nostr.Filter, maxLimit int) iter.Seq2[nostr.Event, error]

	// DeleteEvent deletes an event atomically by ID
	DeleteEvent(context.Context, nostr.ID) error

	// SaveEvent just saves an event, no side-effects.
	SaveEvent(context.Context, nostr.Event) error

	// ReplaceEvent atomically replaces a replaceable or addressable event.
	// Conceptually it is like a Query->Delete->Save, but streamlined.
	ReplaceEvent(context.Context, nostr.Event) (deleted []nostr.Event, err error)

	// CountEvents counts all events that match a given filter
	CountEvents(context.Context, nostr.Filter) (int64, error)
}
```

## Available Implementations

- **bleve**: Full-text search and indexing using the Bleve search library
- **boltdb**: Embedded key-value database using BoltDB
- **badgerdb**: Embedded key-value database using Badger
- **pebbledb** embeds Pebble for relay databases, with exact
  substring search, compressed inverted indexes, atomic replacement, rollup
  counters and NIP-45 HyperLogLog sketches.
- **lmdb**: High-performance embedded database using LMDB
- **mmm**: Custom memory-mapped storage with advanced indexing
- **nullstore**: No-op store for testing and development
- **slicestore**: Simple in-memory slice-based store

## Command-line Tool

The [`eventstore` command-line tool](cmd/eventstore) accepts JSON filters on
standard input. Select Pebble explicitly with `-t pebbledb`.

```sh
printf '%s\n' '{"kinds":[1],"limit":20}' | eventstore -t pebbledb -d /data/relay query
```

### pebbledb

Open a dedicated directory with `pebbledb.OpenDir(dir)`. This creates a
database or reopens format 4, including directories created under the former
`pebbledb3` package name. Older formats return `ErrIncompatibleFormat`.
To migrate them, export events with the matching historical implementation
and replay them into a fresh directory.
The default syncs each committed write group. `HighPerfOptions` selects interval
WAL syncs, with a default 20 ms interval. An OS crash can lose acknowledged
writes since the last successful sync in that mode.

A new save publishes the event, its structured indexes, counts and searchable
content in one Pebble batch. Saving an existing ID returns `eventstore.ErrDupEvent`.
Historical text is indexed in immutable UTC-month
segments. Postings share page headers and encode document ordinals as
singletons, gaps, Rice codes or bitmaps. Segment merges reuse those lists.
Long runs of a repeated byte have their own length postings, so a query for
nine identical bytes can skip documents containing only three.
Queries check the live event revision and the complete substring in the same
snapshot as the index. Deletes, replacements and late arrivals are immediately
visible to subsequent queries. Search folds ASCII case and matches literal byte
substrings in `Content`, including one- and two-byte queries. Results are ordered
by descending creation time and then descending event ID. Exact counts ignore
the requested result limit and return `ErrScanBudgetExceeded` when work exceeds
`MaxScanKeys`.

`Stats()` reports events read, scan work, pending document count and content
bytes, and background errors. `MaxPendingDocs` and `MaxPendingBytes` bound the
ordinary write backlog. Writers wait for capacity or cancellation when it fills.
`MaxContentBytes` defaults to 16 MiB and can be set up to 256 MiB. Bodies
over 65,535 bytes use 64 KiB chunks. Searches span chunk boundaries. An
event larger than the ordinary queue budget uses a separate admission slot
and finishes indexing before its save returns. Reading a matching event
returns its complete content; counting a match can stream the chunks.
`FlushIndex(ctx)` finishes indexing and eligible segment merges. `Compact()`
also compacts the Pebble key space. Writes use an 8 MiB Bloom filter to skip
lookups for new IDs. A possible match always checks the exact locator. On
restart the store reads a checkpoint and at most 524,287 subsequent ID hashes.
An incomplete checkpoint or journal falls back to exact lookups. A custom
`IndexedTags` configuration is stored on first open and reused by `OpenDir`.

#### Running the capacity benchmark

Run each ingestion in a fresh directory on the same volume. The generator streams
deterministic unique events, including delayed historical timestamps and
multilingual content. It checks the expected result count and order, measures
reads during ingestion and reports warm percentiles, reopen time, disk bytes
per event and Pebble write amplification. The report separates live SSTs, WALs
and retired SSTs. Add `-corpus testdata/events.jsonl` to replay repository
sample text alongside the deterministic workload markers. The corpus reader
retains at most 65,536 bodies and stops after reaching 64 MiB of text. Each
query series starts with a fresh Pebble block cache. The operating system can
still cache pages. The command accepts `-backend pebbledb` (the default) and
the historical alias `-backend v3`. Reports retain the backend label `v3`.

```sh
go run ./eventstore/pebbledb/cmd/capacity -dir /data/bench-1m -events 1000000 -sync interval
go run ./eventstore/pebbledb/cmd/capacity -dir /data/bench-100m -events 100000000 -sync commit
```

To replay complete events, first compute the expected counts and ordered
result IDs from a relay export, then reuse that manifest across runs.
`common` preserves the original comparison population by applying the
historical v2 encoding limits. Use `full` with a separate manifest and a
fresh directory to include every input event.

```sh
replay=./eventstore/pebbledb/cmd/capacity
go run "$replay" -real /data/events.jsonl -track common -phase oracle -oracle /data/common.json
go run "$replay" -real /data/events.jsonl -track common -phase all -oracle /data/common.json -dir /data/bench-common -sync interval -rounds 3 -samples 100
go run "$replay" -real /data/events.jsonl -track full -phase oracle -oracle /data/full.json
go run "$replay" -real /data/events.jsonl -track full -phase all -oracle /data/full.json -dir /data/bench-full -sync interval -rounds 3 -samples 100
```

Each run reports acknowledgement latency, throughput through `FlushIndex`,
compaction time, live SST space, WAL size, approximate space by key prefix,
and peak memory. The verification phase checks stored event fields against
the input. The query phase measures each filter against its ordered oracle
after reopening the database and after warming the Pebble block cache.

#### Historical Wellorder replay results

The input was `nostr-wellorder-early-1m-v1.jsonl` (SHA-256
`7e6004873e30c95ff994d0bb070c288664f8751187c061bc619ce5a9537e88cd`).
The comparison used the 995,709 events supported by all three formats, on
an Apple M5 Pro with Go 1.27.3, 32 concurrent writers and a 128 MiB Pebble
block cache. Sustained throughput includes acknowledgement and index drain.
Interval results for format 4 include two independent runs in fresh directories.
Format 4 is the current `pebbledb` implementation. Reproducing the two
earlier columns requires their respective historical snapshots.

| Common-track metric | Historical v2 | Previous v3 (format 2) | pebbledb (format 4) |
|---|---:|---:|---:|
| Sustained events/s, interval sync | 64,689 | 39,347 | 77,696 / 77,863 |
| Sustained events/s, default commit sync | 3,640 | 3,838 | 4,528 |
| Live SST bytes/event after compaction, interval | 934.86 | 1,211.17 | 950.03 / 966.62 |
| Explicit compaction, seconds, interval | 9.63 | 10.39 | 14.61 / 13.02 |
| Events/s including explicit compaction, interval | 39,786 | 27,895 | 36,312 / 38,587 |
| Peak process RSS, decimal MB, interval | 318 | 464 | 860 / 930 |

Pebble estimated that the inverted index pages and overflow postings
(`G` and `P` key ranges combined) occupied 365.6 MB in format 2 and
211.6 / 211.7 MB in format 4. These estimates cover part of the database.
The live SST row above measures the entire database.

Each of the 20 query workloads ran three rounds of 100 warm samples. All
60 round-level p95s stayed within the larger of 110% of the previous v3
p95 and that p95 plus 5 µs. The median of the three p95s for a top-20
`bitcoin` search went from 83.29 to 36.12 µs. Exact counting for
`aaaaaaaaa` returned all 356 matches and went from 158.00 to 1.59 ms.

Format 4 also stored and round-tripped all fields of the full 1,000,000
events, including the 4,291 outside the old encoding limits. Full-track
interval throughput was 35,582 events/s with 1,714.14 live SST bytes/event,
19.17 seconds of compaction and 1.16 GB peak process RSS.
