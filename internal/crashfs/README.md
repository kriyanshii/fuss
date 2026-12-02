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

Directory and other metadata operations take effect immediately in the
backing directory and survive a simulated cut. Create leaves a directory
entry pointing to an empty file until data is synced. Rename preserves the
source inode's pending writes and replaces the destination immediately.
Unlink removes the name immediately. A pending buffer follows the inode
through renames and hard links, so it cannot be replayed into a different
file at a reused path. Directory syncs go to the backing directory and do
not sync individual files. The model covers file contents and length.
Use separate tests for directory-entry loss, torn writes, writeback ordering,
and backing-device failures.

The FUSE mount opens files with `FOPEN_DIRECT_IO` and disables
`CAP_DIRECT_IO_ALLOW_MMAP` so the kernel cannot serve stale page-cache data
after a simulated cut. Use ordinary read/write I/O on the mount: `MAP_SHARED`
`mmap` (used by `bbolt`, LMDB, and similar memory-mapped engines) fails with
`ENODEV` (`no such device`), and in-kernel file copies and file allocation
operations are unsupported. For engines with a separate WAL flag, place the
WAL on the `crashfs` mount and keep the `mmap`-backed database directory
outside it — for example, on `etcd`:

```yaml
--data-dir "${dir}/etcd-data-${i}"
--wal-dir "${data_dir}/wal"
```

Mounts are torn down after node process groups stop, including on trial
errors, readiness timeouts, and handled interrupts. An uncatchable kill of
Fuss itself requires the operating system or caller to clean up the mount.
