# 5. Recovery commits the manifest before creating a log

**Context.** A log is always synced before its successor is created. So if a
log ends mid-record and a newer log exists, the damage cannot be an
interrupted write, and strict recovery refuses to open.

**The bug.** Recovery itself broke that rule. It created the new log and then
stored the manifest that retired the old ones. Power loss between the two
steps left a legitimately torn log *with* a successor, and the database would
not open again. The crash tests found this by cutting power a second time
during recovery.

**Decision.** Replayed writes go to a table, then the manifest is stored, and
only then is the new log created. The manifest may briefly name a log that
does not exist, which is harmless: nothing can be written until it does.

**Consequences.** The manifest is now the first file ever made durable. Any
table or log without a manifest therefore proves the manifest was lost, and
opening reports that instead of starting an empty database.

**Alternative.** Treat a torn log as acceptable even when newer logs exist.
That would hide real corruption.
