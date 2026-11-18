# eventstore

A collection of reusable database connectors, wrappers and schemas that store Nostr events and expose a simple Go interface:

```go
type Store interface {
	// Init is called at the very beginning by [Server.Start], after [Relay.Init],
	// allowing a storage to initialize its internal resources.
	Init() error

	// Close must be called after you're done using the store, to free up resources and so on.
	Close()

	// QueryEvents returns events that match the filter
	QueryEvents(filter nostr.Filter, maxLimit int) iter.Seq[nostr.Event]

	// DeleteEvent deletes an event atomically by ID
	DeleteEvent(nostr.ID) error

	// SaveEvent just saves an event, no side-effects.
	SaveEvent(nostr.Event) error

	// ReplaceEvent atomically replaces a replaceable or addressable event.
	// Conceptually it is like a Query->Delete->Save, but streamlined.
	ReplaceEvent(nostr.Event) error

	// CountEvents counts all events that match a given filter
	CountEvents(nostr.Filter) (uint32, error)
}
```

## Available Implementations

- **bleve**: Full-text search and indexing using the Bleve search library
- **boltdb**: Embedded key-value database using BoltDB
- **badgerdb**: Embedded key-value database using Badger
- **pebbledb2**: Embedded LSM database using Pebble, with rollup counters,
  NIP-45 HyperLogLog cardinality estimates (`CountEventsHLL`) and NIP-50
  content search accelerated by a bloom-signature index
- **lmdb**: High-performance embedded database using LMDB
- **mmm**: Custom memory-mapped storage with advanced indexing
- **nullstore**: No-op store for testing and development
- **slicestore**: Simple in-memory slice-based store

## Command-line Tool

There is an [`eventstore` command-line tool](cmd/eventstore) that can be used to query these databases directly.

### pebbledb2 write pipeline

`pebbledb2` spreads mutations across `WriterShards` group-commit writers, each
owning a disjoint slice of the mutation key space: regular events by id,
replaceable and addressable events by `(pubkey, kind, d)`. That keeps the
read-modify-write domains (dedup, delete, replace) serialized per key while
the per-write CPU work runs on several cores. Plain saves first check an
in-memory id filter (see `DedupFilterSize`), which skips the dedup point
lookup for ids that were never stored.

Durability is selected with `SyncMode`:

- `commit` — fsync every committed group; the default when `WALSync` is true.
  Throughput is `group-size / fsync-latency`, so the shard count matters:
  with expensive syncs one committer building large groups wins, with cheap
  syncs every core wins. `WriterShards: 0` probes the volume's sync cost at
  open and picks accordingly (measured 195k ev/s at 32 shards on tmpfs
  against 21.1k at one shard on a volume with 5.2ms syncs).
- `interval` — commit without fsync and fsync the WAL every `SyncInterval`
  (default 20ms). An OS crash can lose that window.
- `none` — never fsync explicitly; `WALBytesPerSync` still applies.

The batching window follows the measured commit cost, capped by
`WriteGroupInterval`: when commits are cheap a shard commits as soon as it
has a group, and when they are expensive (slow fsync) it waits to amortize
one commit over more events.

`DefaultOptions` stays synchronous: `SyncModeCommit` with a shard count
probed from the volume. `HighPerfOptions` is the maximum-throughput profile
— `SyncModeInterval` and every core as a writer — and therefore accepts a
loss window of up to one `SyncInterval` on an OS crash. That trade is worth
what it costs only where syncs are expensive: measured with 64 writers and
200k seeded events, `HighPerfOptions` reached 218k ev/s against 8.8k for the
synchronous profile on a volume with 5.2ms syncs, but 226k against 274k on
tmpfs, where syncs are already free.
