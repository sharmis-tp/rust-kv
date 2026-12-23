# 4. Rewrite the manifest instead of logging edits

**Context.** The set of live tables must change atomically when a flush or
compaction finishes.

**Decision.** Write the complete manifest to a temporary file, sync it, and
rename it over the old one. The directory is synced before the rename, so the
manifest cannot name a table whose directory entry was lost, and after it, so
that old files can safely be deleted.

**Alternative.** Append edits to a manifest log, as LevelDB and RocksDB do.
That writes less per change but needs its own replay, torn-tail handling and
periodic rewriting.

**Consequences.** Cost grows with the number of tables: 8 bytes each, so about
100 KB per change at 100 GB of data. This happens once per flush or
compaction, so it is small beside the megabytes those write. It should be
revisited for databases much larger than that.
