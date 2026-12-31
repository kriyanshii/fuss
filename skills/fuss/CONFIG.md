# YAML target config

Field reference for a Fuss target file. It is taken from `yaml_target.go` and
`yaml_target_test.go`. `LoadYAMLTarget` decodes the file into those structs.
A key that is not listed here is ignored. Durations use Go's
`time.ParseDuration` (`5s`, `100ms`). An empty or unparseable duration uses
the default named on that field.

Two accepted fields are never read. They are listed so they are not given a
purpose they do not have: `workload.until` and `kill.signal`.

## Template variables

`expandTemplates` replaces these names, once, in this order: `run_id`,
`binary`, `home`, `addr`, `seed`, `dir`, `key`, `n`, `i`, `id`, `role`, `port`,
`data_dir`, `peers`, `peers_via_proxy`, `name`, `client_port`, `client_proxy`,
`client_addrs`, `object_store_addr`, `object_store_url`, `FUSS_HISTORY_PATH`. Then any
`${peer_addr_<j>}`, `${peer_proxy_to_<id>}`, `${node_proxy_addr_<k>}`,
`${client_addr_<j>}`, `${port_<name>}`, `${addr_<name>}`, `${addr_<id>}`,
`${object_store_addr_<j>}`, or `${object_store_url_<j>}` present in `vars`.
Text inserted for an earlier
name is still scanned for a later name. Any other `${...}` is left as written.

| Variable | Value in `vars` | When it is set |
|---|---|---|
| `${home}` | `t.Home()` | Every expansion after `Init`. `Init` creates this directory. |
| `${dir}` | `t.Dir()` | Every expansion after `Init`. The trial temp directory. |
| `${seed}` | the seed, in decimal | Every expansion after `Init`. |
| `${run_id}` | `t.RunID()` | Every expansion after `Init`. `Init` passes the prefix `fuss-` plus `name` to `NewBaseTrial`. |
| `${addr}` | `127.0.0.1:<port>` | Every expansion after `Init`. Port is `port_base + seed % port_mod`. |
| `${binary}` | `t.BinaryPath()` | Every expansion after `Init`. The resolved binary path. |
| `${n}` | the string passed into `vars` | The workload request index (`0`, `1`, `2`, ...) while expanding `workload.http` url and body, `workload.ack.key`, and `workload.ack.record`. Empty on every other expansion. |
| `${key}` | see below | During the workload, the expanded `workload.ack.key`, or `<seed>-<n>` when that field is empty and `${n}` is non-empty. During an ack check, each key parsed from an `ack ` line. Otherwise empty. |
| `${i}` | node index as decimal | While expanding topology fields for one node (`0` .. `nodes-1`). Empty on every other expansion. |
| `${id}` | node ID (`node_0`, `server`, `worker_0`) | Topology expansion. `node_<i>` for `topology.nodes`, `<role>` (`count: 1`) or `<role>_<k>` (`count > 1`) for `topology.roles`. |
| `${role}` | role name (`server`, `agent`, `forge`) | Topology expansion when `topology.roles` is used. Empty for `topology.nodes`. |
| `${addr_<id>}` | `127.0.0.1:<port>` for node `<id>` | Topology and workload/invariants expansion (includes sidecars). |
| `${client_addr_<id>}` | client address (`host:port`) for node `<id>` | Topology and workload/invariants expansion when `topology.roles` is used. |
| `${peer_proxy_to_<id>}` | peer proxy listen addr to node `<id>` | Topology expansion for non-sidecar nodes when peer proxies are active (empty for self or sidecars). |
| `${port}` | that node's listen port | Same topology expansion. From `topology.ports.base`, or a free port when that base is `0`. |
| `${client_port}` | that node's client listen port | Topology expansion when `topology.ports.client_base` is set (including `0`) or `topology.client_via_proxy` is true. Distinct from `${port}`. |
| `${client_addr_<j>}` | node `j`'s client address (`host:port`) | Same expansion (and workload templates). Points to node `j`'s client proxy when `client_via_proxy` is true, or `127.0.0.1:${client_port}` directly when `client_base` is set without `client_via_proxy`. |
| `${client_addrs}` | comma-joined client addresses | Same; every `${client_addr_<j>}` for `j = 0 .. nodes-1`. |
| `${client_proxy}` | that node's client proxy listen addr | Topology expansion when `topology.client_via_proxy` is true. Empty when `client_via_proxy` is false. |
| `${port_<name>}` | named listen port | Set when `topology.ports.names` lists `<name>`. `${port}` is still set. |
| `${addr_<name>}` | `127.0.0.1:${port_<name>}` | Same expansion. The direct address for that listener. |
| `${data_dir}` | that node's data directory | Same topology expansion. The expanded `topology.data_dir`. |
| `${peer_addr_<j>}` | proxy listen addr to node `j` | Topology expansion when `topology.peers.via_proxy` is true. Empty for `j == i`. In `per_node` mode every peer uses the same inbound proxy for `j`. |
| `${peers}` | comma-joined peer proxy addrs | Same; every `${peer_addr_<j>}` for `j != i`. |
| `${node_proxy_addr_<k>}` | inbound proxy listen for node `k` | Topology expansion when `topology.proxy_mode` is `per_node`. |
| `${peers_via_proxy}` | same as `${peers}` | Set with `per_node` (and `via_proxy`); convenient when the start line should name the shared inbound fronts. |
| `${name}` | `yamlTarget.Name` | Every expansion after `Init`. The YAML `name` field. |
| `${object_store_addr}` | that node's object-store proxy, `host:port` | Topology expansion when `topology.object_store.upstream` is set. |
| `${object_store_url}` | `http://` plus `${object_store_addr}` | Same expansion. |
| `${object_store_addr_<j>}` | node `j`'s object-store proxy | Same expansion. |
| `${object_store_url_<j>}` | `http://` plus that proxy | Same expansion. |
| `${FUSS_HISTORY_PATH}` | temporary NDJSON path of `StatusOK` and `StatusInfo` ops | Set for `check.convergence` probes. Empty on every other expansion. The child also receives `FUSS_HISTORY_PATH` in `cmd.Env`. Fuss removes the file on every convergence exit path. |

These strings are expanded: `data_dir`, `args`, `restart.args`, `env` values,
`steps[].command`, `topology.data_dir`, `topology.start`,
`topology.ready.file`, `topology.ready.contains`, `topology.ready.command`,
`health.http.url`, `restart.health.http.url`,
`workload.http.url`, `workload.http.body`, `workload.ack.key`,
`workload.ack.record`, `kill.file.glob`, `kill.file.contains`, the same two
fields on a step's `kill.file`, `check.file_count.glob`,
`check.file_count.contains`, `check.file_count.equals`,
`check.record_count.contains`, `check.command.command`,
`check.command.contains`, and `check.http.url`.

These are not expanded: `plant_record`, `plant_dir`, `binary.default`,
`binary.extra`, `env` keys, verdict strings, and `rules[].if` values.

## Top level

**`name`** (string, no default). Required. An empty name makes
`LoadYAMLTarget` return an error. Used as the target name, and as
`binary.default` when that is empty. Example: `name: toykv`

**`binary`** (object). Where to find the program when `-target` is empty.
Example: `binary: { default: toykv, extra: ["./toykv"] }`

**`binary.default`** (string, default: `name`). `LookPath` name used after
`binary.extra`. Example: `default: toykv`

**`binary.extra`** (list of strings, default: empty). Tried in order before
`PATH`. Each entry is made absolute and kept when it is a regular file.
Example: `extra: ["./toykv"]`

`-target` wins over both. The flag is resolved with `LookPath` and the source
is reported as `-target`.

**`args`** (list of strings, default: empty). Arguments to the binary on a
normal start. Also used on restart when `restart.args` is empty
(`TestStartArgsReuseOnEmptyRestart`). Example: `args: ["-data-dir", "${home}", "-addr", "${addr}"]`

**`env`** (map of string to string, default: empty). Appended to the current
environment for the start process, each step, and `check.command`. Values are
expanded. Keys are not. Example: `env: { DATA_DIR: "${home}" }`

**`data_dir`** (string, default: `${home}`). Expanded, created in `Init`, and
stored on the trial as `data_dir`. The process sees it only if `args` or
`env` passes it. Example: `data_dir: "${home}"`

**`port_base`** (int, default: `18700` when `<= 0`). Added to `seed % port_mod`
to form `${addr}`. Example: `port_base: 18700`

**`port_mod`** (int, default: `500` when `<= 0`). Modulus for the port.
Example: `port_mod: 500`

**`known_bugs`** (list, default: empty). Optional failures that already have an
upstream issue. See [`known_bugs`](#known_bugs) below.

## `start`

Used when `steps` is empty. The process is `binary` plus `args`.

**`start.wait_exit`** (bool, default: `false`). `true` runs the process to
completion inside `start.timeout` and does not probe health or start the
workload. `false` starts it in the background, then health, then the workload.
Example: `wait_exit: false`

**`start.timeout`** (duration, default: empty, which uses `stepTimeout`).
Read only when `wait_exit` is true. Example: `timeout: 5s`

## `health`

**`health.http`** (object). After a background start, `waitYAMLHTTP` polls
this URL until it succeeds or `timeout` elapses. An empty `url` skips the
wait. `Status` also calls this URL: an empty `url` is state `unknown`, a
failed GET is `down`, and any HTTP response is `running`. `Status` always
uses GET and does not read `method`, `body`, or `want_status`.
Example: `health: { http: { method: GET, url: "http://${addr}/k/ready", timeout: 5s } }`

`restart.health.http` is the same object. `Start` waits on it when the
workload flag is false and `restart.health.http.url` is non-empty. Otherwise
`Start` waits on `health.http`. `Status` always reads `health.http.url`, not
the restart URL.

### `http` object

The same six fields are accepted wherever `yamlHTTP` is embedded. Only some
are read in each place.

| Field | Type | `health.http` and `restart.health.http` | `workload.http` | `check.http` |
|---|---|---|---|---|
| `method` | string | read, default `GET` | read, default `PUT` | read, default `GET` |
| `url` | string | read, default empty (skip the wait) | read, default empty (no workload loop) | read, default empty (ack check fails) |
| `body` | string | not read | read, sent as the body, default empty | not read |
| `timeout` | duration | read, default `5s` | read, per-request client timeout, default `100ms` | read, default `200ms` |
| `ack_status` | int | not read | read, default `200`. Only this status appends an ack line | not read |
| `want_status` | int | read, default `0`, and `0` means any status | not read | read, default `0`, and `0` means `200` |

Health probes use a 100ms client timeout and retry every 20ms until
`health.http.timeout`. Example: `method: GET`

## `workload`

Started only when `steps` is empty, `start.wait_exit` is false, the trial's
workload flag is true, and `workload.http.url` is non-empty. A goroutine
sends one request after another, with `${n}` equal to `0`, `1`, `2`, ... A
transport error ends the loop. Any other status is ignored and the loop
continues.

**`workload.max_in_flight_per_key`** (int, default: `0`). Caps concurrent
in-flight operations on one key. `0` leaves the cap off. A negative value is
rejected at load. When the drawn key is at the cap, the worker spills to the
next free key in `k0`…`k{keyspace-1}` order. If every key is saturated, the
worker waits on the original key until a slot opens or the trial ends.
Example: `max_in_flight_per_key: 1`

**`workload.until`** (string, no default). Accepted and never read. The loop
stops on a failed request, not on this value. Example: `until: kill`

**`workload.wait_first_ack`** (bool, default: `false`). When true, `Start`
waits until the trial record contains `ack `, or 5s, whichever comes first.
The 5s limit is fixed in `Start`. On timeout, `Start` kills the process and
returns `no PUT returned 200`. Example: `wait_first_ack: true`

**`workload.http`** (object). See the `http` table. Example: `http: { method: PUT, url: "http://${addr}/k/${seed}-${n}", body: "v", timeout: 100ms, ack_status: 200 }`

**`workload.ack.key`** (string, default: empty). Template for `${key}` during
the workload. When empty and `${n}` is non-empty, `${key}` is `<seed>-<n>`.
Example: `key: "${seed}-${n}"`

**`workload.ack.record`** (string, default: `ack ${key}\n`). Appended to the
trial record after a response whose status is `ack_status`. The ack check
only parses lines with the prefix `ack `, and `wait_first_ack` only looks
for `ack `. Example: `record: "ack ${key}\n"`

### `driver: http_kv`

Used with `nemesis` and the porcupine / set / eventually_available checks.
`${key}`, `${value}`, and `${old}` are the op fields. `${key_b64}`,
`${value_b64}`, and `${old_b64}` are those strings in standard base64.
A 301, 302, 307, or 308 is followed with the same method and body.

**`put` / `get` / `cas` / `vcas`** (objects). `method`, `url`, `body`. `headers` is a
string map, expanded the same way as `body`. `value_from` and `error_from`
are expanded the same way, then read as a dotted JSON path (`kvs.0.value`
indexes an array, `${key}` is that op's key). On a 2xx get, a missing path
is an absent value, not a failed call. `value_encoding: base64` decodes the
string at that path and requires `value_from`. `error_from` is one path
or a list of paths. A present value at any of them is a refusal (`fail`)
even when the status is 2xx: a non-empty string, any finite number, true,
a non-empty array, or a non-empty object. A missing path, null, `""`, or
false is not an error. `info_on_error_contains` is an optional list of
substrings. When one matches that error text, the call is `info` instead
of `fail`. A 5xx on `put`, `cas`, or `vcas` is `info`: the server failed after
receiving the request and the write may have committed. A 4xx on a write
is `fail`. A 4xx or 5xx on `get` is `fail`, except that 404 records absence.

For `vcas`, use `${expected_version}` in the URL or body. Each worker
starts with version `0` per key and updates it from its own successful
responses. An absent read without a version resets that key to `0`.
Use `get` and `vcas` to mix reads and conditional writes. Include `put`
to also exercise unconditional writes.

`version_from` on `get`, `put`, or `vcas` extracts a signed 64-bit integer
from a dotted JSON path such as `data.metadata.version` or `ModifyIndex`.
The response can encode the version as an integer or a decimal string.
A missing or invalid configured version records `info`, except that an
absent read can omit the version. When a write has no recorded response
version, the versioned checker treats the committed version as strictly
greater than the previous version or the CAS expectation. A versioned read
of that value fixes the exact version for subsequent operations. Supply
`version_from` to check observed revisions.

Example:

```yaml
get:
  method: POST
  url: "http://${target}/v3/kv/range"
  headers:
    Content-Type: application/json
  body: '{"key":"${key_b64}","serializable":true}'
  value_from: kvs.0.value
  value_encoding: base64
```

### `driver: resp_kv`

Native Redis RESP2 driver used with `nemesis` and the `porcupine`, `set`, and
`eventually_available` checks. Reuses `workers`, `rate`, `keyspace`, `timeout`,
`targets`, and optional `info_on_error_contains`.

Each operation dials the chosen `host:port` target and sends `SET <key> <value>`
or `GET <key>` as a RESP2 array with `timeout` as the connection deadline:

- `+...` (simple string, e.g. `+OK`) records `ok`.
- `$-1` on `GET` records an absent `ok` read (`value: ""`).
- `$<len>\r\n<bytes>\r\n` on `GET` records `ok` with `<bytes>`.
- `-<msg>` (RESP error such as `-TRY`, `-MOVED`, `-READONLY`, `-ERR`) records
  `info` when the op is `put` and `<msg>` matches a substring in
  `info_on_error_contains`, otherwise `fail`.
- Dial, write, or read timeouts, `EOF`, or connection resets record `info`.

Example:

```yaml
workload:
  driver: resp_kv
  workers: 3
  rate: 15
  keyspace: 3
  timeout: 2000ms
  targets: "${client_addrs}"
```

### `driver: exec_op`

One process per operation. Fuss records one of three statuses: `ok`, `fail`,
or `info`. There is no fourth status. `exec.put`, `exec.get`, and `exec.cas`
are the argv for that operation. An empty list uses `exec.command`.

Each argument is expanded. The call sets `${target}`, `${key}`, `${value}`,
`${old}`, `${op}`, `${process}`, `${key_b64}`, `${value_b64}`, and
`${old_b64}`. `${expected_version}` is set for `vcas`. The process inherits
fuss's environment. Fuss does not set extra variables and does not add
`FUSS_*` variables. Stderr is discarded. The working directory is the
directory fuss was launched from.

**Exit 0, plus stdout.** Status `ok` (`StatusOK`). On `get`, fuss keeps
stdout and strips only trailing CR and LF. Empty stdout is a successful read
of an absent key. On `put` and `cas`, stdout is ignored.

**Non-zero exit before the deadline.** Status `fail` (`StatusFail`). The
operation definitely did not apply, and stdout is discarded. `fail` is
excluded from the Porcupine history.

**Timeout, or no exit code.** Status `info` (`StatusInfo`). The process runs
inside `workload.timeout`, which is `200ms` when `timeout` is omitted. When
that deadline fires, or the run is cancelled, fuss SIGKILLs the process
group and records `info`, whatever the process would have exited with. No
exit code is an indeterminate outcome, so it stays `info`.

**A non-zero exit on an ambiguous write is a false `NONLINEARIZABLE`.**
`fail` means the operation did not happen. If the leader committed the write
and the response was then lost, and the wrapper exits non-zero, a later read
of that value has no successful write in the history. Porcupine reports
`NONLINEARIZABLE`. That report is about the wrapper. Leave the process
running until fuss records `info`.

### `driver: pipe_kv` / `pipe_op`

Persistent NDJSON workers. Protocol frames are in [docs/cli-and-faults.md](../../docs/cli-and-faults.md). `pipe_kv` issues `put` / `get` / `cas`. `pipe_op` issues `txn` for `check.list_append`.

```yaml
workload:
  driver: pipe_kv          # or pipe_op
  cmd: ["./adapter.py"]
  env: { ADAPTER_MODE: "kv" }
  workers: 4
  rate: 50
  timeout: 2s              # default 2s for pipe drivers; HTTP/RESP default 200ms
  start_timeout: 5s        # default 5s
  stop_grace: 500ms        # default 500ms
  max_line_bytes: 4194304  # default 4194304; minimum 64
  targets: "${client_addrs}"
```

**`workload.cmd`** (list, required). Worker argv. **`workload.env`** (map). Extra environment; Fuss also sets `FUSS_WORKER_ID`, `FUSS_CLIENT_ADDRS`, and `FUSS_NODE_COUNT`. **`workload.workers`**, **`workload.rate`**, **`workload.timeout`**, **`workload.targets`**. Same roles as the other drivers. Omitted `workload.targets` defaults to `${client_addrs}`, so `topology.client_via_proxy: true` sends `req.target` through the client proxies.

`start_timeout`, `stop_grace`, `max_line_bytes`, `cmd`, and `env` are rejected on non-pipe drivers. `check.list_append.endpoint` is optional when `workload.driver` is `pipe_op`. Combining `pipe_op` with `check.list_append` rejects `check.porcupine` and `check.set`. An explicit `check.list_append.concurrency` that differs from `workload.workers` is rejected; set `workload.workers` instead. When `txn_timeout` is omitted, `pipe_op` uses `workload.timeout`.

### `driver: s3_kv`

Native single-part S3 driver. Fuss signs path-style requests with SigV4 and
does not retry. Used with `nemesis` and `check.porcupine`. `check.set` and
`check.verify_acks` are rejected: durability is a post-heal GET and
ListObjectsV2 sweep recorded in the same history. Default `workload.timeout`
is `3s`.

```yaml
workload:
  driver: s3_kv
  workers: 4
  rate: 8
  timeout: 3s
  targets: "${client_addrs}"
  s3:
    bucket: fuss
    region: us-east-1          # default us-east-1
    access_key: fuss
    secret_key: fuss-secret
    key_prefix: k
    key_count: 6               # default 6 unless workload.keyspace is set
    payload_bytes: 256
    enable_conditional: true   # PutIfAbsent / PutIfMatch
    enable_list_check: true    # ListObjectsV2
    strict_etag_match: true    # default true
    stale_etag_percent: 15
    weights:
      get: 30
      put: 25
      put_if_absent: 15
      put_if_match: 15
      delete: 10
      list_v2: 5
```

`workload.s3.bucket`, `access_key`, and `secret_key` are required.
`workload.targets` is the endpoint list. Each completed call writes one
`history.jsonl` line with optional `s3` metadata. GET misses set `found: false`
and `value: ""`. Outcomes map onto `ok` / `fail` / `info`. A `412` is `fail`.
A timeout, reset, or `5xx` is `info`.

The checker is per-key S3 linearizability plus ListObjectsV2 consistency.
`s3_linearizability_violation` is `NONLINEARIZABLE`. List, corrupt-body, and
protocol failures are `FAIL` with the matching `s3_*` reason. Indeterminate
overflow and Porcupine timeout are `UNKNOWN`. Safety still outranks
`UNAVAILABLE`. Replay and shrink re-run the live trial and enforce the saved
`(verdict, check_reason, label)` triple.

## `kill`

`LoadYAMLTarget` accepts `kill.at` of empty, `delay`, or `file`. Anything
else is an error. `kill.signal` is not read. `kill.at` and `kill.file` decide
whether `WaitBeforeKill` waits on a file. `kill.delay` is the window
`KillWindow` returns for a delay kill.

**`kill.signal`** (string, no default). Accepted and never read.
Example: `signal: SIGKILL`

**`kill.at`** (string, default: empty). `delay` and empty: `WaitBeforeKill`
does not handle the wait, and the run uses `kill.delay`. `file`: wait until
`kill.file` matches, then kill. A step can override the file spec; see
`steps`. Example: `at: delay`

**`kill.delay.min_ms`** (int, default: `0`). Low end of the delay window, in
milliseconds. Example: `min_ms: 0`

**`kill.delay.max_ms`** (int, default: `0`). High end of the window.
`KillWindow` returns `min_ms, max_ms` when `max_ms > min_ms`. Otherwise it
returns `0, 3000`. Example: `max_ms: 3000`

**`kill.file.glob`** (string, default: empty). Expanded and passed to
`filepath.Glob`. Example: `glob: "${home}/flag.txt"`

**`kill.file.contains`** (string, default: empty). Expanded. A matched file
must contain this substring. Example: `contains: READY`

**`kill.file.poll`** (duration, default: `1ms`). How often the glob is
checked. Example: `poll: 5ms`

**`kill.file.offset_ms`** (int, default: `0`). After a match, if this is `> 0`,
sleep a seed-chosen `0` to `offset_ms` milliseconds, inclusive
(`Intn(offset_ms + 1)`). Example: `offset_ms: 20`

**`kill.file.timeout`** (duration, default: `30s`). Give up if no file matches
in time. `WaitBeforeKill` returns that error. Example: `timeout: 5s`

## `restart`

Used when a check starts the target again. `checkAcks` sets the workload flag
false before calling `Start`, so the workload loop does not run.

**`restart.args`** (list of strings, default: empty). When non-empty and the
workload flag is false, these replace `args`. When empty, `args` is used.
Example: `args: ["-data-dir", "${home}", "-addr", "${addr}"]`

**`restart.health`** (object, same fields as `health`). When
`restart.health.http.url` is non-empty and the workload flag is false, that
HTTP spec is what `Start` waits on. Otherwise `health.http` is used.
Example: `health: { http: { method: GET, url: "http://${addr}/k/ready", timeout: 5s } }`

There is no separate restart `wait_exit`. Restart uses `start.wait_exit` and
`start.timeout`.

## `steps`

When `steps` has one or more entries, `Start` runs steps and does not launch
`binary` with `args`, and it does not probe `health` or start `workload`.
The binary is still resolved so the run can name it.
Each `command` is its own program: the first element is the executable.

Walk order for each step: sleep `delay` if set, then `run_for` if set,
otherwise `wait_exit`, otherwise this step is the live process. Steps before
the live one run during `Start`. The first live step is the process that gets
killed. Steps after it are stored and run at the beginning of `Check`, logged
to `after.log` in the trial directory. If every step exits, `Start` runs
`/bin/true` as the live process.

After-steps ignore `wait_exit`. A step with `run_for` sleeps then signals.
Any other after-step runs to completion inside `timeout`.

**`steps[].name`** (string, default: empty). Used in error text.
Example: `name: hold`

**`steps[].command`** (list of strings, default: empty). Empty is an error
unless `delay` is set (a pure wait). Example:
`command: ["/bin/sh", "-c", "echo A >> ${dir}/seq.txt"]`

**`steps[].delay`** (duration, default: empty). Sleep this long before the
step's command (or alone, when `command` is empty). `LoadYAMLTarget` rejects
an unparseable value. Example: `delay: 35s`

**`steps[].wait_exit`** (bool, default: `false`). On the way to the live
step, `true` waits for the command to finish. Example: `wait_exit: true`

**`steps[].timeout`** (duration, default: empty, which uses `stepTimeout`).
Used for a `wait_exit` step during `Start`, and for every after-step that has
no `run_for`. Example: `timeout: 2s`

**`steps[].run_for`** (duration, default: empty). Non-empty: start the
command, sleep this long (an unparseable value uses `1s`), then send `stop`.
Example: `run_for: 50ms`

**`steps[].stop`** (string, default: empty, which sends `SIGTERM`). Read after
`run_for`. `SIGTERM` and `TERM` send `SIGTERM`. `SIGKILL` and `KILL` send
`SIGKILL`. Comparison is case-insensitive. Any other value is an error on
the start path (the process is then killed). On an after-step the signal
error is ignored. Example: `stop: SIGTERM`

**`steps[].kill`** (object, same fields as `kill`). On the live step, `at:
file` saves `kill.file` and `WaitBeforeKill` uses that spec instead of the
top-level `kill.file`. `kill.signal` and `kill.delay` on a step are accepted
and not read. A step `at` other than `file` is not read. The top-level
`kill.at` is still the one `LoadYAMLTarget` checks, and it is the fallback
when no step stored a file spec. Example:
`kill: { at: file, file: { glob: "${dir}/seq.txt", contains: B, poll: 5ms, timeout: 5s } }`

## `topology`

When `topology.nodes` is greater than zero, `Start` launches that many peer
processes at the same time instead of `binary` plus `args`, and instead of
`steps`. Each node is its own process with its own data directory and port.
They stay up for the trial. `Start` also returns a `sleep` holder process so
the usual kill path still has one command to wait on. Configs with
`topology.nodes` unset or `0` behave as before.

If any node is not ready within `topology.ready.timeout`, the check verdict
is `UNKNOWN` (never `PASS`). At the end of `CheckNamed`, every node gets
`SIGTERM`, then `SIGKILL` after `topology.stop_grace`. Trial JSON evidence
includes `topology`: each node's `i`, `pid`, `port`, `data_dir`,
`start_time`, `ready`, `stop`, and `exit_status` (plus `backing_dir` when
`topology.crash_fs` is true).

**`topology.nodes`** (int, default: `0`). Count of homogeneous peer processes. `0` or
absent disables homogeneous topology. Mutually exclusive with `topology.roles`. Example: `nodes: 3`

**`topology.roles`** (list of role objects, default: empty). Defines a heterogeneous multi-role cluster (for example a `sidecar` mock forge, a `server`, and an `agent`) without shell `case "${NODE_IDX}"` wrappers. Mutually exclusive with `topology.nodes`, top-level `topology.start`, and top-level `topology.ports`. At least one non-sidecar role is required.

Each entry in `topology.roles` accepts:

- `name` (string, required): lowercase identifier matching `^[a-z][a-z0-9_-]*$` (unique, non-reserved). Node IDs are `<name>` when `count == 1`, or `<name>_0`, `<name>_1`, ... when `count > 1`.
- `count` (int, default: `1`): number of instances for this role (must be `>= 1`).
- `sidecar` (bool, default: `false`): marks a helper service (such as a mock API/forge). Sidecars start and must pass their `ready` probe before any non-sidecar role starts, and stop after non-sidecar roles during teardown. Sidecars receive zero peer/client/object-store proxies and no `crash_fs` mounts, and are excluded from `target: random`, `majority`/`all` scopes, `partition_halves`, `${client_addrs}`, and `FUSS_NODE_URLS`.
- `binary` (string, optional): per-role binary path or command name (supports `$VAR`/`${VAR}` environment expansion). Inherits the top-level resolved binary when omitted. Per-role SHA-256 checksums are stored in `bundle.json` under `role_binaries`.
- `data_dir` (string, default: `${dir}/${id}`): per-node data directory template.
- `ports` (object): per-role `{ base, client_base, names }`, validated for non-overlapping static ranges across all roles.
- `client_via_proxy` (bool, default: `false`): fronts this role's client port with a client `proxy.Link` (rejected on `sidecar: true`).
- `start` (list of strings, required): command argv for each instance.
- `ready` (mapping or argv list): supports either `{ file, contains, command, timeout }` or a shorthand argv list `["./ready.sh", "127.0.0.1:${port}"]` where exit `0` passes even with empty stdout.
- `env` (map of strings): role-specific environment variables merged over top-level `env`.
- `stop_grace` (duration, default: `topology.stop_grace` or `2s`): per-role shutdown grace period.

When `topology.roles` has two or more non-sidecar nodes, peer proxies are enabled automatically between non-sidecar nodes (default `per_pair`), exposing `${peer_proxy_to_<id>}` and enabling `cut_link`, `isolate_node`, and `partition_halves` by role name or node ID (e.g. `target: server`, `from: agent`, `to: server`, or `target: worker` to deterministically pick an instance of a multi-instance role). Per-node logs are written to `<id>.log` (`server.log`, `agent.log`, `forge.log`). `check.kind: invariants` also receives `FUSS_ROLE_ADDRS` (`<id>=<addr>,...` in declaration order, including sidecars). Example:

```yaml
topology:
  roles:
    - name: forge
      sidecar: true
      ports: { base: 0 }
      start: ["./mockforge/run.sh", "127.0.0.1:${port}"]
      ready: ["./scripts/ready-forge.sh", "127.0.0.1:${port}"]
    - name: server
      binary: "${SERVER_BIN}"
      ports: { base: 0, client_base: 0 }
      start: ["${binary}", "--grpc", "127.0.0.1:${port}", "--http", "127.0.0.1:${client_port}", "--forge", "http://${addr_forge}"]
      ready: ["./scripts/ready-server.sh", "127.0.0.1:${client_port}"]
    - name: agent
      binary: "${AGENT_BIN}"
      ports: { base: 0 }
      start: ["${binary}", "--server", "${peer_proxy_to_server}"]
```

**`topology.data_dir`** (string, default: `${dir}/node${i}`). Expanded per
node and created before start. When `topology.crash_fs` is true, each node's
`data_dir` must be a fresh subdirectory inside `${dir}` and serves as that
node's FUSE mount point. Example: `data_dir: "${dir}/node${i}"`

**`topology.crash_fs`** (bool, default: `false`). Mounts a rootless per-node
FUSE crash filesystem at each node's `${data_dir}`, backed by a private
directory under `${dir}/.crashfs-*` (reported per node as
`evidence.topology[].backing_dir`). Unsynced writes and truncations stay in
memory until `fsync`/`fdatasync` or `O_SYNC`/`O_DSYNC`, and are discarded by
the `power_cut` nemesis action. Requires Linux, accessible `/dev/fuse`, and
`fusermount3` or `fusermount`. Rejected when `topology.nodes` is `0`.
Cached write-through mounts support shared mmap and kernel-local locking.
After a power cut a fresh mount at the same path exposes the recovered data.
See [crashfs](../../internal/crashfs/README.md) for durability and accounting.
Example: `crash_fs: true`

**`topology.crash_fs_io_mode`** (string, default: `"write_through"` when `crash_fs: true`).
Selects the FUSE I/O mode for `crash_fs`: `"write_through"` (default; cached reads and
`MAP_SHARED` `mmap` with synchronous write-through `FUSE_WRITE` and `CAP_WRITEBACK_CACHE`
disabled) or `"direct"` (opt-in v1.0.0 `FOPEN_DIRECT_IO` mode; uncached reads/writes,
incompatible with `MAP_SHARED`). Rejected if set when `topology.crash_fs` is `false` or
given any other value. Example: `crash_fs_io_mode: direct`.
`disk_error.ops` or `slow_disk.ops` that include `read` require
`crash_fs_io_mode: direct`, because `write_through` serves hot reads from
the kernel page cache and bypasses FUSE `Read`. `corrupt_read` also
requires `crash_fs_io_mode: direct`.

**`topology.ports.base`** (int, default: `0`). When `0`, each node gets a
free `127.0.0.1` port. When greater than zero, node `i` uses `base + i`.
Negative values or ranges exceeding `65535` are rejected at load.
Example: `ports: { base: 0 }`

**`topology.ports.client_base`** (optional int, default: omitted). When
explicitly set (including `0`) or when `topology.client_via_proxy` is true,
each node gets a distinct client listen port (`${client_port}`, `ClientAddr`),
non-colliding with `${port}` and named ports: `0` allocates a free ephemeral
port per node, and a positive value assigns `client_base + i`. Setting
`client_base` with `client_via_proxy: false` exposes `${client_port}`,
`${client_addr_<j>}`, and `${client_addrs}` directly on `127.0.0.1:<client_port>`
without spinning up client TCP proxies. Omitting `client_base` with
`client_via_proxy: false` preserves single-port behavior (`ClientAddr` aliases
`${port}`). Negative values, ranges exceeding `65535`, or static ranges
overlapping `ports.base` (including `ports.names` slots) are rejected at load.
Example: `ports: { base: 0, client_base: 0 }`

**`topology.client_via_proxy`** (bool, default: `false`). When true, Fuss
allocates a distinct client port per node (using `ports.client_base`, or
ephemeral ports when omitted or `0`) and fronts each one with a client
`proxy.Link` (`${client_proxy}`, `ClientProxyAddr`, `${client_addrs}`).
Required by `isolate_client`. Example: `client_via_proxy: true`

**`topology.ports.names`** (list of strings, default: empty). Extra listen
ports for each node, beside `${port}`. A name is a lowercase letter followed
by lowercase letters, digits, or underscores, and it is not `port`. Node `i`
receives `${port_<name>}` and `${addr_<name>}` (`127.0.0.1` and that port).
Use `${port_<name>_<j>}` for the same named port on node `j`. An explicit
port name such as `serf_0` takes precedence over a generated alias of that name.
With `base: 0` each of those ports is a free port, and one process will not
hand the same free port to two nodes or two trials. With a fixed base, name
slot `s` (starting at 1) for node `i` is `base + nodes*s + i`, so it stays
off `${port}`. Example: `names: [raft, http]`

`peers.port_name` chooses the port the proxies front. When that name is in
`ports.names`, the proxy upstream is `${addr_<name>}`. Otherwise the upstream
is `127.0.0.1:${port}`, which is what a scenario with no `names` already uses.
`examples/rqlite` names `raft` and `http`. Raft is the proxy upstream. The
HTTP listener is `${addr_http}` and is not proxied.

**`topology.start`** (list of strings, required when `nodes > 0`). Command
for each node. The first element is the executable. Expanded with `${i}`,
`${data_dir}`, `${port}`, and the usual variables. Example:
`start: ["${binary}", "${data_dir}"]`

**`topology.ready.file`** (string, default: empty). Expanded path that must
exist (and match `contains` when that is set) for the node to be ready.
Example: `file: "${data_dir}/ready"`

**`topology.ready.contains`** (string, default: empty). Substring required
in the ready file, or in ready-command stdout when `file` is empty.
Example: `contains: READY`

**`topology.ready.command`** (list of strings, default: empty). Used when
`file` is empty. Combined output must be non-empty, or contain `contains`
when that is set. Example: `command: ["/bin/cat", "${data_dir}/ready"]`

**`topology.ready.timeout`** (duration, default: `5s`). Per-node ready wait.
Example: `timeout: 2s`

**`topology.stop_grace`** (duration, default: `2s`). After `SIGTERM`, wait
this long before `SIGKILL`. Example: `stop_grace: 500ms`

**`topology.peers.port_name`** (string, default: empty). Names which per-node
port is the peer port. If `ports.names` includes that name, the proxies
front it. Otherwise they front `${port}`. Client ports stay direct.
Example: `port_name: raft`

**`topology.peers.via_proxy`** (bool, default: `false`). When true, Fuss starts
`proxy.Link`s for peer traffic (see `proxy_mode`). Node start templates get
`${peer_addr_j}` and `${peers}` pointing at those proxies. Example:
`via_proxy: true`

**`topology.proxy_mode`** (string, default: `per_pair`). How peer proxies are
shaped when `via_proxy` is true:

- `per_pair`: one `proxy.Link` per ordered pair `(i, j)`. Node `i` dials a
  distinct listen addr to reach `j`. This is the historical default.
- `per_node`: one inbound `proxy.Link` per node. Every peer dials the same
  listen addr to reach that node. Exposes `${node_proxy_addr_k}` and
  `${peers_via_proxy}`. Requires `via_proxy: true`.
- `per_node_owned`: one inbound proxy per node, same addresses as `per_node`.
  On accept, Fuss calls `OwnerPID` and tags the connection with the source
  node. A connection whose owner is not one of the topology PIDs is kept and
  recorded as an unknown owner. Requires `via_proxy: true`.

Example: `proxy_mode: per_node`

**`topology.object_store.upstream`** (string, default: empty). Literal
`host:port` of one shared object store. Not template-expanded. When set,
Fuss starts one `proxy.Link` per node whose upstream is that address.
Node start lines get `${object_store_addr}` and `${object_store_url}`
for the proxy that node dials. Peer and client links are separate.
Example: `object_store: { upstream: "127.0.0.1:19090" }`

## `fault`

Live fault while topology nodes keep running. Empty `isolate` disables it.

**`fault.isolate`** (string or object, default: empty). Cuts proxy links for
one node and leaves the process running.

- String form: `isolate: node_0` (direction defaults to `both`).
- Object form: `isolate: { node: node_0, direction: inbound }`.
- Runtime target: `isolate: { node_file: ${dir}/leader_node, direction: both }`.
  When the trigger fires, Fuss reads the first line of that file and cuts
  that node. The scenario writes `node_0`, `node_1`, or `node_2` after it
  has seen which member is leader, then writes the trigger file. `node` and
  `node_file` cannot both be set. A missing, empty, or unreadable file cuts
  nothing, and the trial is `UNKNOWN`. Replay of a `node_file` scenario
  accepts a different node index when that index was the leader before a
  two-way cut and another member read the same key. A scenario that sets
  `node` still requires that same index. If the leader changes before the
  cut and the applied target is not that leader, the trial is `UNKNOWN`.

**`fault.isolate.direction`** (string, default: `both`). Which links to cut:

- `both`: every link into or out of the node. Allowed for `per_pair` and
  `per_node_owned`.
- `inbound`: only links whose destination is the node.

With `topology.proxy_mode: per_node`, only `inbound` is allowed. Load rejects
`direction: both` because a shared inbound proxy cannot separate one node's
outbound flows from another's. Example:
`isolate: { node: node_0, direction: inbound }`

With `per_node_owned`, `both` cuts and refuses every connection whose source
or destination is the isolated node and keeps every other connection. Evidence
counts directed pairs (`links_cut` out of `links_total`, 6 for three nodes),
and `accepted`, `refused_while_cut`, and `closed_by_cut` are counted per source
node. An unknown owner on a cut link makes the trial `UNKNOWN`, not `PASS`.
The process Fuss starts must own the peer sockets (`exec` the node binary); a shell wrapper's child is an unknown owner, and that correctly gives `UNKNOWN`.

**`fault.pause`** (string or object, default: empty). Sends `SIGSTOP` to one
topology node's process after the same `fault.after` trigger as isolate.
Allowed alongside `fault.isolate`.

- String form: `pause: node_0` (resume defaults to `end`).
- Object form: `pause: { node: node_0, resume: never }`.

**`fault.pause.resume`** (string, default: `end`):

- `end`: send `SIGCONT` before topology teardown.
- `never`: leave the process stopped; teardown still `SIGKILL`s it.

Trial JSON `evidence.pause` records `pause_time`, `target`, `resume`,
`trigger_fired`, and `paused`. When the trigger never pauses a node, the
check verdict is `UNKNOWN` (never `PASS`).

**`fault.after.file`** (object, same fields as `kill.file`). Trigger for the
isolate and/or pause. When the trigger never fires, or after `Cut` no link
reports `closed_by_cut` or `refused_while_cut` growth, the check verdict is
`UNKNOWN` (never `PASS`). Trial JSON `evidence.isolate` records
`proxy_mode`, `direction`, `links_cut`, `links_total`, `trigger_fired`,
`cut_time`, and per-link `stats_before` / `stats_after`.
When the cut has been applied, Fuss also writes `${dir}/isolate_applied.json`
(`target`, `direction`, `links_cut`, `links_total`, `trigger_fired`, `cut_time`).
A scenario that reads after the cut waits for that file and treats a missing
file, `trigger_fired` false, or `links_cut` of 0 as `UNKNOWN`. The read is
not a verdict until that evidence is there.
Example: `after: { file: { glob: "${dir}/cut_now", contains: NOW, poll: 10ms, timeout: 5s } }`

## `nemesis`

Seeded schedule of weighted actions while the topology stays up. `duration` and
`interval` are required. Draws use the trial `*rand.Rand` (`-seed`). After the
window, Fuss runs `heal_all`, restarts dead nodes, waits `quiet_period`, and
re-checks ready. `heal_all` restores every peer, client, and object-store
proxy link to healthy, including sockets that discarded bytes under `blackhole`.

Actions: `isolate_node`, `isolate_client`, `isolate_object_store`,
`partition_halves`, `cut_link`, `kill_node`, `graceful_stop`, `power_cut`,
`pause_node`, `disk_error`, `slow_disk`, `corrupt_read`, `heal_all`.
`weight` defaults to 1.

**`kill_node`** sends `SIGKILL` to one node and restarts it after
`restart_delay`. `target` is `random`, `leader` (needs `node_file`), or a
node index. Optional `corrupt` mutates one regular file under that node's
`data_dir` after the process exits and before restart:

```yaml
- type: kill_node
  target: "0"
  restart_delay: 2s
  corrupt:
    mode: bitflip
    glob: "*.db"
```

`corrupt.mode` is required (`bitflip` or `truncate`). `corrupt.glob` is
required, relative to `data_dir`, must not contain whitespace or `..`, and
matches regular files only. `corrupt` is valid only on `kill_node` and only
when the cluster has at least 3 replicas. `disk_error` and `corrupt_read`
use a storage-fault budget of `max(1, (N-1)/2)` distinct replicas, so a
2-node schedule cannot fault both replicas. On clusters of 3 or more
replicas, `disk_error`, `corrupt_read`, and `kill_node` `corrupt` share
that budget.

**`graceful_stop`** sends `SIGTERM` to one node's process group, waits up to
`grace_timeout` (default `2s`) for the leader and remaining group members to
exit, escalates to `SIGKILL` if either is still alive, then restarts after
`restart_delay`. Crashfs state is kept. `target` matches `kill_node`:
`random`, `leader` (needs `node_file`), or a node index. `grace_timeout`
must be `>= 0`. The event records `signal=SIGTERM`, `exit_ms`,
`exit_status`, and `escalated_to_sigkill`.

```yaml
- type: graceful_stop
  target: "0"
  grace_timeout: 2s
  restart_delay: 1s
```

**`disk_error`** requires `topology.crash_fs: true`, Linux, and accessible
`/dev/fuse`. A 1-node or 2-node cluster may use it. The budget is
`max(1, (N-1)/2)` distinct replicas, so a 2-node schedule cannot fault both
replicas. It returns `ENOSPC` or `EIO` from matching `write` and `fsync`
calls, or `EIO` from matching `read` calls, on one replica for `duration`.
Default `ops` stay `[write, fsync]`. `ops` that include `read` require
`topology.crash_fs_io_mode: direct`.

```yaml
- type: disk_error
  target: random
  error: enospc
  ops: [write, fsync]
  duration: 4s
```

- `target`: required (`random`, `leader` with `node_file`, or a node index).
- `error`: required, `enospc` or `eio`.
- `ops`: default `[write, fsync]`; non-empty subset of `read`, `write`, and
  `fsync`, no duplicates. `read` requires `error: eio` and
  `topology.crash_fs_io_mode: direct`.
- `duration`: required, greater than 0.
- `glob`: optional, relative to the node data directory, must not contain `..`.
  Empty `glob` faults every file.

**`slow_disk`** requires `topology.crash_fs: true`, Linux, and accessible
`/dev/fuse`. It delays matching `write` and `fsync` calls on one replica for
`duration`. Default `ops` are `[write, fsync]`. `ops` that include `read`
require `topology.crash_fs_io_mode: direct`. Sleeps hold no crashfs lock and
cancel on clear. Unmount wakes in-flight sleeps and keeps the rule active
across a `power_cut` remount.

```yaml
- type: slow_disk
  target: random
  ops: [write, fsync]
  latency: 50ms
  jitter: 10ms
  duration: 4s
```

- `target`: required (`random`, `leader` with `node_file`, or a node index).
- `latency`: required, greater than 0.
- `jitter`: optional, `>= 0`; adds a seeded extra delay in `[0, jitter]`.
- `ops`: default `[write, fsync]`; non-empty subset of `read`, `write`, and
  `fsync`. `read` requires `topology.crash_fs_io_mode: direct`.
- `duration`: required, greater than 0.
- `glob`: optional, same rules as `disk_error`.

**`corrupt_read`** requires `topology.crash_fs: true`,
`topology.crash_fs_io_mode: direct`, Linux, and accessible `/dev/fuse`.
It flips bits or zeros bytes in FUSE `Read` responses on one replica for
`duration` without writing the backing file. `write_through` serves hot
reads from the kernel page cache and bypasses FUSE `Read`. The replica
budget is `max(1, (N-1)/2)`, so a 2-node schedule cannot fault both
replicas. Unmount keeps the controller active across a `power_cut` remount.

```yaml
- type: corrupt_read
  target: random
  duration: 4s
  glob: "**/*.wal"
  bits: 1
  probability: 1.0
  mode: flip
```

- `target`: required (`random`, `leader` with `node_file`, or a node index).
- `duration`: required, greater than 0.
- `glob`: optional, same rules as `disk_error`. Empty matches every file.
- `bits`: default 1, valid `1..64`. `flip` selects distinct bits; `zero`
  selects distinct bytes.
- `probability`: default 1.0, valid `(0, 1]`.
- `mode`: default `flip`; `flip` XORs bits, `zero` writes `0x00` or `0xFF`.

**`isolate_object_store`** blackholes, resets, or degrades one node's proxy
in front of `topology.object_store.upstream`. Peer links and client links
stay as they are. `target` is `leader`, `random`, or a node index. `leader`
requires `node_file` on the action or on `nemesis`. `mode` is `reset`,
`blackhole`, or `degraded`. A trial with no object-store proxy records
`no object store link` and does not satisfy `fault_action_fired`.
Example: `{ type: isolate_object_store, target: leader, mode: blackhole }`

**`power_cut`** requires `topology.crash_fs: true`, Linux, accessible
`/dev/fuse`, and `fusermount3` or `fusermount`. It freezes the targeted
mount(s), kills each targeted node's process group and drains it, discards
unsynced file writes and truncations, unfreezes, and restarts the node(s) at
the same `${data_dir}` after `restart_delay`.

- `scope`: `single` (default), `majority` (`floor(N/2)+1` running nodes,
  seeded random subset), or `all` (all running nodes simultaneously, for
  cluster/rack outages). Unknown values are rejected at load.
- `target`: required when `scope` is `single` (same values as `kill_node`:
  `random`, `leader`, or a node index); rejected when `scope` is `majority`
  or `all`.

- `torn_writes` (default `false`): when `true`, unsynced regular-file data
  that spans at least two sectors keeps a deterministic prefix of those
  sectors and drops the tail. `false` drops every unsynced write, the same
  as v0.8.0. Synced data is never torn. A create that directory rollback
  will remove is not partially flushed.
- `sector_size` (default `4096` when `torn_writes` is true): power of two
  from 512 to 65536. Rejected when `torn_writes` is false, or when the
  value is not in that set.

The event's `details` includes `scope`, `restart_delay`, and aggregated
`dropped_files`, `dropped_bytes`, and `dropped_dir_ops`. A completed cut
also includes `nodes_cut` (how many targeted nodes finished kill, unmount,
rollback, remount, and restart). With `torn_writes` enabled it also includes
`torn_seed` and `sector_size`, plus `torn_files` and `torn_bytes` when they
are non-zero. `torn_bytes` is the persisted prefix. `dropped_bytes` remains
the discarded remainder.

`fault_action_fired` and `fault_during_inflight` count a `power_cut` when
it dropped or tore data (`dropped_files`, `dropped_dir_ops`, or `torn_files`
greater than zero), or when `nodes_cut` is at least 1 and the detail has no
`error=` and is not `cut_incomplete=true`. A zero-drop cut still counts in
that second case. `cut_incomplete=true` excludes the cut even when it also
dropped data. An `error=` with no drops or tears, a missing or zero
`nodes_cut`, and `fenced_ops_dropped` alone do not count. The same predicate
is what post-fault recovery classification uses, so an unexercised cut cannot
turn an `eventually_available` miss into a correctness failure. `torn_files`
is read from the text before `error=`.
Replay, `-shrink-bundle`, and
`fuss shrink` re-run the exact recorded `targets` list, `scope`, `restart_delay`,
`torn_seed`, `sector_size`, and `pause_duration`.

`fuss shrink <bundle-dir>` delta-debugs that bundle's `nemesis_events.json`
down to the smallest subset that still reproduces the saved failure verdict.
One replay decides each candidate. `-out` sets the destination (default
`<bundle-dir>-shrunk`) and refuses to replace the input directory. `-max-steps`
caps candidate replays (`0`, the default, means no cap). If the cap is hit,
Fuss writes the smallest reproducing subset found so far. The written bundle
uses the same files as `-shrink-bundle`, including `summary.txt`,
`nemesis_events.json`, and `triage.json` whose `replay_command` is
`fuss -replay-bundle .`. `-shrink-bundle` remains the flag form of the same
shrinker, with `-shrink-attempts` (default 3) for a flaky verdict.

Examples:
- `{ type: power_cut, target: random, restart_delay: 250ms }`
- `{ type: power_cut, scope: majority, restart_delay: 1s }`
- `{ type: power_cut, scope: all, restart_delay: 1s }`
- `{ type: power_cut, target: "0", torn_writes: true, sector_size: 4096 }`

See [crash filesystem semantics](../../internal/crashfs/README.md) for
the file and directory behavior.

**`pause_node`** freezes targeted node process groups (`SIGSTOP` to `-pgid`) to
simulate GC pauses, VM stalls, or lease-expiry windows without requiring proxies
or FUSE, then resumes them (`SIGCONT` to `-pgid`) after `pause_duration`.
`heal_all`, end-of-schedule recovery, and topology teardown resume any currently
paused nodes immediately and cancel pending resume timers.

- `pause_duration`: positive Go duration (default `2s`). Zero, negative, and
  unparseable values are rejected at load.
- `scope`: `single` (default), `majority` (`floor(N/2)+1` running, non-paused
  nodes), or `all` (all running, non-paused nodes). Unknown values are rejected
  at load.
- `target`: required when `scope` is `single` (`random`, `leader`, or a node
  index); rejected when `scope` is `majority` or `all`.

Attempting to pause a dead, restarting, or already-paused node records an
`error=` detail without modifying pause state; `summary.txt` and
`fault_action_fired_pause_node` exclude failed or skipped pauses while retaining
partial multi-node pauses that paused at least one node.

Examples:
- `{ type: pause_node, target: random, pause_duration: 2s }`
- `{ type: pause_node, scope: majority, pause_duration: 3s }`

**`cut_link`** faults one peer pair and leaves every other peer link and every
client link up. With three nodes, `direction: both` is a bridge: `from` and
`to` cannot reach each other, and both can still reach the third node.

- `from` / `to`: `random` (default), `leader` (needs `node_file` on the action
  or on `nemesis`), or a node index (`0`, `node_0`). The draw keeps `to != from`.
  Two explicit endpoints that name the same node are rejected at load.
- `mode`: `reset`, `blackhole`, or `degraded`. `degraded` takes optional
  `latency`, `jitter`, and `drop_rate`.
- `direction`: `both` (default, `from <-> to`), `outbound` (`from -> to` only),
  or `inbound` (`to -> from` only).
- `flow`: `both` (default), `a_to_b`, or `b_to_a`. Byte direction inside each cut link.

A cluster of one node records `skipped single node`. With peer proxies off
(`via_proxy` unset), or with a shared `per_node` proxy that has no source tag,
the event records `no peer links`. `fault_action_fired` ignores both.
`per_node_owned` faults only the tagged source on the destination's inbound proxy.

Example: `{ type: cut_link, from: "0", to: "1", mode: reset, direction: both }`

## `eventually_available`

Use this history check under `properties.eventually` or `check`. It
counts operations called during the post-recovery `quiet_period`.
Set `n` to require a consecutive `ok` streak, or `min_ok` to require
a total number of `ok` operations even when failures are interleaved.
At least one threshold must be positive. If both are positive, both
must pass. For example, `eventually_available: {min_ok: 5}` allows five
successes interleaved with follower rejections.

## `check`

Three modes. Setting `kind: invariants` runs an external invariant checker that
emits JSONL records. Otherwise, if `rules` is non-empty, or `file_count.glob` is
non-empty, or `record_count.contains` is non-empty, or `command.command` is
non-empty, `checkRules` runs and `for_each` is not used. Otherwise `checkAcks`
runs.

**`check.verify_acks`** (bool, default: `false`). After the primary checkers
and `check.convergence`, Fuss reads every key that has a `StatusOK` write.
A failed read-back is `LOST WRITE`. An indeterminate read-back is `UNKNOWN`.
Zero successful writes is `FAIL` with reason `no_acknowledged_writes`.
Requires a KV driver with get read-back: `http_kv` needs `workload.get`;
`exec_op` needs `workload.exec.get` or `workload.exec.command` and rejects
bank mode; `resp_kv` and `pipe_kv` are accepted. `pipe_op` is rejected
(`check.verify_acks is not supported for pipe_op; verify acks via FUSS_HISTORY_PATH in check.convergence`).
`s3_kv` is rejected (`check.verify_acks is not supported for s3_kv; durability is checked by the S3 sweep`).
`list_append` is rejected. Example: `verify_acks: true`

### Invariants check (`check.kind: invariants`)

Runs a command after recovery and parses newline-delimited JSON objects from
stdout. Each non-blank line must contain `name` (non-empty, unique per trial),
`kind` (`"always"` or `"sometimes"`), boolean `passed`, and optional `detail`.
Fuss flushes `nemesis_events.json` to the trial directory before starting the
command and passes `FUSS_TRIAL_DIR`, `FUSS_DATA_DIR`, `FUSS_FAULT_EVENTS_PATH`,
`FUSS_NODE_URLS`, `FUSS_SEED`, and `FUSS_IS_CONTROL`.

**`check.kind`** (string, optional). Set to `invariants` to enable this mode.

**`check.command`** (list of strings, required when `kind: invariants`). Argv
list expanded with trial templates (e.g. `["./scripts/check-invariants.sh"]`).

**`check.timeout`** (duration, default: `60s`). Maximum runtime for the
invariants command; timeout classifies the trial as `UNKNOWN` (`Inconclusive`).

**`check.env`** (map of string to string, optional). Extra environment
variables expanded with trial templates before `FUSS_*` metadata vars are set.

A non-zero exit, timeout, zero records, malformed JSONL, or duplicate `name`
classifies as `UNKNOWN` (`Inconclusive`). Any `always` with `passed: false`
classifies as `FAIL` (`CorrectnessFail`) with the first failed invariant's
`name` as the check reason (matchable by `known_bugs.property` and
`reason_regex`). `sometimes` records aggregate across live trials (`min_hits:
1`). Saved bundles include `invariants.json`.

### Replica convergence (`check.convergence`)

Presence of `check.convergence.cmd` enables a post-`heal_all` digest poll.
`check.kind` stays `""` or `invariants`. The poll runs beside the primary
checker. `REPLICA DIVERGENCE` replaces `PASS`, `UNAVAILABLE`, and `UNKNOWN`.
A primary `NONLINEARIZABLE`, `LOST WRITE`, or `FAIL` stays.

If `check.convergence` is present and `cmd` is empty, load fails with exit `2`.

**`check.convergence.cmd`** (argv, required to enable). Expanded with the same
`${id}`, `${addr}`, `${data_dir}`, and related topology placeholders as node
start. The child also receives `FUSS_TARGET_*` for that node. Fuss execs argv
directly. `${FUSS_HISTORY_PATH}` and the `FUSS_HISTORY_PATH` environment
variable name a temporary NDJSON file of every `StatusOK` and `StatusInfo` op
from the trial history. Fuss removes that file on every convergence exit path.
Use it when `check.verify_acks` cannot run, including `pipe_op`.

**`check.convergence.timeout`** (duration, required). Maximum wait after heal.

**`check.convergence.poll_interval`** (duration, default `500ms`).

**`check.convergence.settle_reads`** (int, default `2`). Consecutive identical
cluster-wide snapshots required.

**`check.convergence.normalize`** (`none`, `trim`, `sort_lines`, `sha256`;
default `trim`).

**`check.convergence.allow_empty`** (bool, default `false`). Empty stdout on
every node is a probe failure, not a match.

**`check.convergence.on_timeout`** (`inconclusive` default, or `fail`).
Unreachable replicas or a missed settle window yield `CONVERGENCE TIMEOUT`.

### List-append isolation (`check.list_append`)

Presence of `check.list_append.endpoint` enables a concurrent HTTP/JSON
list-append workload and an Elle isolation check. `check.kind` stays `""` or
`invariants`. The workers start after nodes pass readiness and run with
nemesis during the fault window, or until `txns` complete when `nemesis` is
omitted. In-flight requests drain, bounded by `txn_timeout`, before
`heal_all` finishes and `check.convergence` starts.

When `porcupine` and `set` are unset, list-append is the sole workload.
Each `200 OK` response with `"status": "ok"` increments `evidence.acks`.
When those checkers are also set, both worker pools run and both increment
`acks`. `ISOLATION VIOLATION` replaces `PASS` and inconclusive verdicts.
A primary `NONLINEARIZABLE`, `LOST WRITE`, or `FAIL` stays.
`ISOLATION UNKNOWN` never overwrites a primary correctness failure and is
not upgraded to `PASS` by a passing convergence poll.

If `check.list_append` is present and `endpoint` is empty, load fails with
exit `2`, unless `workload.driver` is `pipe_op`.

**`check.list_append.endpoint`** (string, required to enable except with
`pipe_op`). `POST` URL for `{"ops":[{"op":"r","k":"..."},{"op":"append","k":"...","v":1}]}`.
Expanded with `${addr}`, `${addr_*}`, `${id}`, and the other topology
placeholders used by `check.convergence`. With `pipe_op`, omit `endpoint`
and let each worker run the transaction.

**`check.list_append.models`** (list, default `[strict-serializable]`).
Elle models: `read-uncommitted`, `read-committed`, `repeatable-read`,
`snapshot-isolation`, `strong-session-snapshot-isolation`,
`strong-snapshot-isolation`, `serializable`, `strict-serializable`.

**`check.list_append.concurrency`** (int, default `8`). Concurrent HTTP workers.
With `pipe_op`, concurrency comes from `workload.workers`. An explicit value
that differs from `workload.workers` is a load error.

**`check.list_append.ops_per_txn`** (int, default `4`). Micro-ops per transaction.

**`check.list_append.key_count`** (int, default `8`). Active keys.

**`check.list_append.max_writes_per_key`** (int, default `32`). Writes before a key rotates.

**`check.list_append.txns`** (int, default `200`). Stop dispatching after this many transactions.

**`check.list_append.txn_timeout`** (duration, default `2s`). Per-request HTTP timeout and drain bound.
With `pipe_op`, an omitted value uses `workload.timeout` (pipe default `2s`).

**`check.list_append.cycle_search_timeout`** (duration, default `1s`). Elle per-SCC search budget.

**`check.list_append.min_ok_txns`** (int, default `10`). Fewer successful
transactions yield `ISOLATION UNKNOWN` with reason `min_ok_txns`.

### Ack check

**`check.for_each`** (string, default: empty). Empty and `ack` walk each ack
key. Any other value returns verdict `FAIL` with `check.for_each ... not
supported`. Example: `for_each: ack`

Keys come from record lines with the prefix `ack ` (`parseAckKeys`). The
text after `ack ` is the key. No such lines returns verdict `UNKNOWN` and
evidence `0`, and the target is not restarted.

**`check.http`** (object). Required in this mode: an empty `url` returns
`FAIL` with `check.http.url is required for for_each ack`. The check sets the
workload flag false, starts the target again (see `restart`), and requests
`url` once per key with `${key}` set to that key. Example: `http: { method: GET, url: "http://${addr}/k/${key}", want_status: 200, timeout: 200ms }`

**`check.miss_verdict`** (string, default: `FAIL`). Verdict when a key's
request fails or the status is not `want_status`. A failure to open the
check log or to restart is `FAIL`, not this value. A clean pass of every key
is `PASS`. Example: `miss_verdict: "LOST WRITE"`

### Counts, command, and rules

**`check.file_count.glob`** (string, default: empty). Expanded. The value is
how many paths `filepath.Glob` returns, unless `contains` or `json_field` is
set (see below). A non-empty glob selects rules mode.
Example: `glob: "${home}/flag.txt"`

**`check.file_count.as`** (string, default: `files`). Name of that count for
`rules`. Example: `as: flags`

**`check.file_count.contains`** (string, default: empty). Expanded. When
non-empty, only files whose contents contain this substring are counted.
Directories and unreadable paths are skipped. Example: `contains: "READY"`

**`check.file_count.json_field`** (string, default: empty). When non-empty,
each globbed file is parsed as JSON. A dotted path (`dagRun.id`) walks object
keys in order. A bare key (no dots) matches that key at any depth; prefer a
dotted path when the document may contain the same key nested elsewhere. The
file counts if the matched value equals `equals`. The filename is not
consulted. Invalid JSON does not count. Example: `json_field: dagRun.id`

**`check.file_count.equals`** (string, default: empty). Expanded. The value
`json_field` is compared to, using `fmt.Sprint` of the JSON value.
Example: `equals: "${run_id}"`

When both `contains` and `json_field` are set, a file must pass both. When
both are empty, the count is `len` of the glob result, including directories.

**`check.record_count.contains`** (string, default: empty). Expanded. The
value is `strings.Count` of this needle in the trial record. A non-empty
needle selects rules mode. Example: `contains: "start after"`

**`check.record_count.as`** (string, default: `matches`). Name of that count.
Example: `as: starts`

**`check.command.command`** (list of strings, default: empty). Non-empty
selects rules mode. The command is run and its combined output is stored.
Example: `command: ["/bin/cat", "${dir}/seq.txt"]`

**`check.command.as`** (string, default: `stdout`). Name of the output string.
The same prefix plus `_hits` holds the needle count when `contains` is set.
The same prefix plus `_err` holds `err.Error()` when the command returns an
error. The error does not by itself choose a verdict. Example: `as: seq`

**`check.command.contains`** (string, default: empty). Expanded needle. When
set, `<as>_hits` is how many times it occurs in the output. When empty, any
non-empty output counts as one piece of evidence. Example: `contains: C`

**`check.rules`** (list, default: empty). First match wins. If none match,
the verdict is `FAIL` and the problem text is `no rule matched` plus the
collected values. Evidence is the file count plus the record count, plus one
when the command needle hits (or the output is non-empty and `contains` is
empty). Evidence `0` is reported as `1`.

**`check.rules[].if`** (map, default: empty). Every entry must match. The key
suffix selects the comparison, and the prefix is the value name:

- `<name>_eq` numeric equal
- `<name>_gte` numeric `>=`
- `<name>_gt` numeric `>`
- `<name>_lte` numeric `<=`
- `<name>_lt` numeric `<`
- `<name>_contains` string contains. The string is `<name>`, or `<name>_out` when `<name>` is absent (`TestMatchYAMLRule`)

Any other suffix makes the whole `if` miss. An empty `if` does not match
unless `else` is set. Example: `if: { flags_eq: 1 }`

**`check.rules[].verdict`** (string, default: `FAIL` when the `if` matches).
Returned when `if` matches. Example: `verdict: PASS`

**`check.rules[].else`** (string, default: empty). When this is non-empty and
`if` is empty, that verdict is returned immediately, so put this rule last.
`else` is not paired with an `if` on the same rule. Example: `else: FAIL`

## `controls`

Map of name to a planted case. Names run in sorted order before seeds. Each
control calls `Init`, forces the workload flag false, plants, then runs the
check. It does not send the workload.

**`plant_record`** (string, default: empty). Appended to the trial record
exactly as written, with no template expansion. For an ack check the line
has to start with `ack `. Example: `plant_record: "ack planted\n"`

**`plant_dir`** (string, default: empty). A directory copied over the trial
home after that home is replaced. The trial home is `${home}`, the
directory `${dir}/home`. Resolved as the given path, then as that path
next to the config file. It must be a directory. Not expanded.
Example: `plant_dir: testdata/yaml/plant/fixture`

A live result and a control have to use that same path. The driver writes
`${home}/result.txt`. The check reads `${home}/result.txt`. A fixture file
`result.txt` therefore lands on the path the checker reads. `examples/rqlite`
plants a LOST WRITE line that way, and a second control plants nothing. The
check prints `UNKNOWN reason=result_absent` when the file is missing. A
missing file is not a lost write. Both paths are in `skills/fuss/AUTHORING.md`.

**`expect_verdict`** (string, default: `FAIL`). The check verdict must equal
this. Any other verdict makes `RunControl` return `control BROKEN: ...`.
Example: `expect_verdict: "LOST WRITE"`

## `known_bugs`

Optional list of failures that already have an issue. Fuss matches a trial
only after it has classified that trial as a correctness failure. A `PASS`
or an inconclusive trial is left alone. The first entry whose every
non-empty constraint matches is the one recorded. `-no-known-bugs` disables
matching for a live sweep. An entry that sets only `verdict` or `property`
is rejected at load: at least one of `reason_regex` and `log_regex` is
required, so one row cannot swallow a new `NONLINEARIZABLE` or crash-recovery
bug. A bad entry exits `2` before any node starts.

**`name`** (string, required). Unique in the list. A token of letters,
digits, `_`, `.`, and `-`. Example: `name: liftbridge-empty-state-panic`

**`issue`** (string, required). A URL or an issue reference with no
whitespace. Example: `issue: https://github.com/liftbridge-io/liftbridge/issues/569`

**`verdict`** (string, optional). Exact trial verdict: `NONLINEARIZABLE`,
`LOST WRITE`, `FAIL`, `UNAVAILABLE`, or a custom non-`PASS`/non-`UNKNOWN`
verdict declared by the scenario's check or `properties.always` rules. `PASS`,
`UNKNOWN`, `porcupine_timeout`, and undeclared values fail at load with exit
`2`. Example: `verdict: FAIL`

**`property`** (string, optional). Exact built-in check reason or property name
(`nonlinearizable`, `lost_write`, `eventually_available`, `all_nodes_ready`,
`bank_conservation`, `bank_negative`, `bank_agreement`, `porcupine`, `set`,
`bank`, `rules`, `s3_linearizability_violation`, `s3_corrupt_body`,
`s3_protocol_error`, `s3_indeterminate_branch_limit`, `s3_list_missing_key`,
`s3_list_ghost_deleted_key`, `s3_list_phantom_key`, `s3_list_duplicate_key`,
`s3_list_prefix_mismatch`, `s3_durability_sweep`), or a `properties.always`/`properties.eventually` name
declared in the scenario. Undeclared values fail at load with exit `2`.
Example: `property: all_nodes_ready`

**`reason_regex`** (string, optional). Compiled at load. Matched against the
checker summary, the check reason, problem text, captured check values, and
failed property names. Example: `reason_regex: "all_nodes_ready"`

**`log_regex`** (string, optional). Compiled at load. Matched against each
line of `node_<id>.log`, `coordinator.log`, and `coordinator/coordinator.log`.
A line longer than 1 MiB is skipped. `target.log` is not read.
Example: `log_regex: "panic: failed to start Raft node: nats: invalid subject"`

A match still saves a failure bundle. `bundle.json` and the `-json` trial
line record `known_bug` and `known_bug_issue`. The summary adds `known_fail`
and `known_bug_hits` only when matching is on. Exit codes and the JUnit
`<skipped>` element are in `STABILITY.md`.

## Failure bundle `triage.json`

A non-PASS bundle from `-save-failed-bundle`, a failing `-save-bundle`, or shrink includes `triage.json` beside `summary.txt` and `nemesis_events.json`. Those two files keep their existing text. A PASS bundle does not include `triage.json`. Replaying an older bundle does not require it.

`format` is `1`. The written file is at most 64 KiB.

| Field | Meaning |
|---|---|
| `verdict` | Trial verdict (`NONLINEARIZABLE`, `UNAVAILABLE`, `LOST WRITE`, and the other non-PASS verdicts). |
| `seed` | Seed of this trial. |
| `target` | Target name. |
| `config_path` | Scenario path as it was passed in. It is not rewritten to an absolute path. |
| `replay_command` | `fuss -replay-bundle .` Run it with the bundle directory as the working directory, so a downloaded artifact does not depend on the machine that produced it. |
| `failed_checks` | Checks that failed this trial. Each object has `name`, `kind` (`always`, `eventually`, or `verdict`), and `reason`. A `sometimes` miss is not a trial failure and is not listed here. |
| `unobserved_sometimes` | `sometimes` checks this seed did not observe. Each object has `name` and `reason`. A miss here did not fail the trial. |
| `fault_window` | Nemesis events from the whole schedule. When the file would pass 64 KiB, the oldest events are dropped and `fault_window_truncated` is true. The kept events are the newest ones. |
| `op_excerpt` | Client operations from the whole history, with the same cap. The oldest operations are dropped and `op_excerpt_truncated` is true. The kept operations are the newest ones. |
| `log_tails` | Log tails. Each object has `source`, `truncated`, and `lines`. A topology trial has one entry per node, `source` `node_<id>.log`, sorted by id. Each file is that node's stdout and stderr, appended across restarts. A trial with no node logs uses `target.log`. `lines` is the trailing text, at most 200 lines and 4 KiB. `truncated` is true when earlier bytes were dropped. |

`fault_window` events use the same object as `nemesis_events.json`. `dropped_files`, `dropped_bytes`, `dropped_dir_ops`, and `paused` stay inside `details` when the action recorded them. Check reasons are shortened to 1024 bytes. Empty lists are written as `[]`.

## Annotated example

This is `examples/toykv/toykv.yaml`. Comments are the fields above applied to
that file. `workload.until` and `kill.signal` are in the file and are not
read.

```yaml
# Required target name. binary.default falls back to this.
name: toykv

# PATH name, then a binary built at ./toykv. -target overrides both.
binary:
  default: toykv
  extra: ["./toykv"]

# Workload start, and the restart start, because restart.args is empty.
# ${home} is the fresh trial home. ${addr} is 127.0.0.1:(port_base + seed % port_mod).
args: ["-data-dir", "${home}", "-addr", "${addr}"]

port_base: 18700   # default; with port_mod, seed 1 listens on 127.0.0.1:18701
port_mod: 500      # default
data_dir: "${home}" # default; created in Init. The process sees it via args.

start:
  wait_exit: false  # background the server, then health, then the workload

health:
  http:
    method: GET
    url: "http://${addr}/k/ready"  # polled up to timeout; empty url would skip this
    timeout: 5s                    # default for health

workload:
  until: kill          # accepted, never read
  wait_first_ack: true # Start blocks until the record contains "ack " (5s limit)
  http:
    method: PUT                          # default method for the workload
    url: "http://${addr}/k/${seed}-${n}" # ${n} is 0, 1, 2, ... in this loop only
    body: "v"
    timeout: 100ms                       # per-request client timeout; default
    ack_status: 200                      # only 200 appends an ack line; default
  ack:
    key: "${seed}-${n}"   # ${key} during the workload. This matches the default shape.
    record: "ack ${key}\n" # default text. The check only parses lines starting "ack ".

kill:
  signal: SIGKILL                 # accepted, never read
  at: delay                       # seeded sleep from delay, then the trial is killed
  delay: { min_ms: 0, max_ms: 3000 } # max > min, so the window is 0 and 3000

restart:
  # args omitted: the check's restart uses args above.
  health:
    http:
      method: GET
      url: "http://${addr}/k/ready" # used because the check starts with workload false
      timeout: 5s

check:
  for_each: ack # one GET per "ack <key>" line. No rules, so ack mode is used.
  http:
    method: GET
    url: "http://${addr}/k/${key}" # ${key} is the key from that record line
    want_status: 200               # 0 would also mean 200 in the ack check
    timeout: 200ms                 # default for check.http
  miss_verdict: "LOST WRITE"       # a missing key. Restart failure would be FAIL.

controls:
  lost-write:
    plant_record: "ack planted\n"      # not expanded. Plants one ack the store does not have.
    expect_verdict: "LOST WRITE"       # the check must return miss_verdict, or this control is broken
```
