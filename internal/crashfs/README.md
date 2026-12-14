# Crash filesystem

On Linux, set `topology.crash_fs: true` to mount a separate crash filesystem
for each node. Fuss uses `/dev/fuse` and the installed `fusermount3` or
`fusermount` helper as the current user. Each node receives its own
`${data_dir}` mount point. A custom `topology.data_dir` must expand to a
fresh, distinct subdirectory of the trial directory for each node. After
teardown, retained trials report the backing directories in
`evidence.topology[].backing_dir`.

A regular file's writes and truncations update a shared, in-memory view.
Reads see dirty ranges overlaid on backing bytes. Appends use the current
logical size. `fsync`, `fdatasync`, and writes on `O_SYNC` or `O_DSYNC`
opens persist the file's ranges and size, then sync the backing file.
Closing a file leaves its dirty data in the simulated cache. A power cut
discards that cache and fences mutations from pre-cut descriptors.

Creating a file, directory, symlink or hard link, removing an entry, and
renaming an entry update the visible namespace immediately. A power cut
undoes unsynced operations in reverse order. Sync the file to persist its
contents and sync the containing directory to persist its name. For atomic
replacement, sync the temporary file, rename it, then sync the parent.
Directory fsync commits only after the backing directory fsync succeeds.

The undo journal pins affected parents by inode. A private sibling of the
backing directory holds hard links to removed files and displaced empty
directories. The backing parent must be writable and on the same filesystem.
Hard links preserve file identity and later file syncs through other names.
When moving files between parents, sync both: syncing just the destination
can leave both names after a cut. Directory moves and exchange renames
remain atomic in this model and require syncing both parents before they
commit; syncing only one parent still rolls the move back on a cut. Removing
an empty directory requires read permission (`0400`) on that directory to
verify emptiness before stashing it. Clean unmount releases backups and
leaves the current namespace visible for trial inspection.

`dropped_dir_ops` counts undone namespace operations, including steps in
chains that cancel out. File and byte counters still describe volatile
file contents. The model excludes permission rollback, writeback ordering
and backing-device failures.

`power_cut` drops every unsynced regular-file mutation unless the action
sets `torn_writes: true`. That mode keeps a deterministic prefix of dirty
sectors (`sector_size`, default 4096) and drops the tail. The prefix length
comes from a generator seeded by the trial seed and the fault index.
`fsync`, `fdatasync`, and `O_SYNC` / `O_DSYNC` data is never torn. A file
whose create is still unsynced is not partially flushed; directory rollback
removes it. When a tear happens, the event reports `torn_files` and
`torn_bytes` along with `dropped_files`, `dropped_bytes`, and
`dropped_dir_ops`. `torn_bytes` is the prefix that was persisted.
`dropped_bytes` is the discarded tail and any fully dropped files.

Crashfs defaults to Linux FUSE cached write-through I/O (`topology.crash_fs_io_mode: write_through`).
Shared mappings use the kernel page cache. Ordinary writes reach the FUSE server synchronously
(`CAP_WRITEBACK_CACHE` is disabled), where the existing volatile extent model applies.
`FOPEN_KEEP_CACHE` and `FOPEN_CACHE_DIR` are never set, and entry, attribute, and negative
lookup timeouts are zero. The kernel handles local POSIX and flock locks.
This supports bbolt and SQLite WAL on the same mount as their other files.
Set `topology.crash_fs_io_mode: direct` to opt back into v1.0.0 `FOPEN_DIRECT_IO` uncached I/O
(for targets that require uncached read interception and do not use `MAP_SHARED`).

Each power cut has five phases across the target set:

1. Freeze the target mounts in node order. New mutating requests receive `EIO` and increment
   `fenced_ops_dropped` (teardown and read-only handlers such as `Flush`, `Release`, `Lookup`,
   and `Getattr` never fail with `EIO` or block on the cache lock while frozen).
2. Kill and drain the target process groups, releasing descriptors and mappings.
3. Unmount the old FUSE sessions to discard their kernel cache and dentries.
4. Roll back file extents and directory operations offline. Apply the recorded
   per-node torn-write seed when enabled.
5. Mount fresh sessions (preserving `io_mode`) at the original paths before restarting eligible nodes.

A busy mount is retried briefly. Failure to drain, unmount, roll back or
remount leaves the affected node stopped and marks the cut incomplete.
Teardown retains ownership of the current mount throughout.

Dirty CPU stores that never reached FUSE disappear with the old kernel
mapping and do not increment file or byte counters. Linux may submit mapped
pages before an explicit sync, for example under memory pressure. Such
writes enter the same volatile extent model as pwrite. Ordinary writes to
bbolt and SQLite database and WAL files are accounted for there. The event
fields are `dropped_files`, `dropped_bytes`, `dropped_dir_ops`, and `removed_inodes`;
`fenced_ops_dropped` is included when mutating requests hit the freeze fence, and
`torn_files` and `torn_bytes` report any persisted prefix.

Mounts are torn down after node process groups stop, including on trial
errors, readiness timeouts, and handled interrupts. An uncatchable kill of
Fuss itself requires the operating system or caller to clean up the mount.
