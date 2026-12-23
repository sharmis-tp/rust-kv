# 1. LSM-tree with levelled compaction

**Context.** The engine should absorb random writes quickly while supporting
range queries and consistent snapshots.

**Decision.** An LSM-tree. L0 overlaps; deeper levels are sorted runs of
disjoint tables, each ten times larger than the one above.

**Alternatives.**

- *B+-tree.* Faster, more predictable reads, but random writes update pages in
  place, which needs either full-page logging or copy-on-write.
- *Hash index over a log (Bitcask).* Simpler, but has no range queries and
  keeps every key in memory.
- *Size-tiered compaction.* Lower write amplification, but more tables to
  check per read and up to twice the space during a merge.

**Consequences.** Data is rewritten several times as it moves down. Reads may
consult several tables, which Bloom filters mostly avoid for point lookups but
cannot help with for range queries.

Compaction uses one thread and does not limit how much of the next level a
single table can overlap. Both would need work for very large databases.
