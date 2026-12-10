# kproxy-logs-ingest

A small, single-purpose collector that tails one `kproxy` access log, parses each JSON line, and delivers it to the VictoriaLogs tenant named by that line's `logs_account_id`.

**angelcloud** is a self-hosted PaaS that runs each service in its own FreeBSD jail. `kproxy` is its edge proxy. This collector is the bridge between the edge's append-only access log and per-namespace observability; it also durably admits direct-S3 mutation events before the edge acknowledges them. It is not a general log shipper, and it does not read cell logs — the runner pushes those itself.

```text
kproxy-access.log ──► tail ──► parse/validate ──► local WAL ──► VictoriaLogs
                                                        │
kproxy (direct S3) ──► activity socket ──► WAL ─────────┴──► backend activity
```

## Guarantees

- **One tenant per request.** The `AccountID` header is the integer in the top-level `logs_account_id` string. `ProjectID` comes from the config and defaults to `0`.
- **Tenant 0 is real.** `"0"` is the edge's own traffic (console, unknown hosts). It is not a fallback for malformed records.
- **No silent drops.** A line is delivered only after it is written to the local queue and `fsync`ed; the source checkpoint moves only after that. Lines are synced in groups of at most 1,000 lines or 200 ms.
- **At least once.** A timeout after VictoriaLogs already stored a batch causes a retry, so a line can appear twice.
- **Backpressure, not loss.** When the queue is full, reading pauses. Records are not discarded.
- **Quarantine.** A record with a missing, empty, numeric, fractional, or non-canonical `logs_account_id` is not sent. It is appended to `quarantine.log` and the source checkpoint moves past it. If the quarantine file exceeds its limit, the collector stops moving forward.
- **Crash safety.** A torn frame at the end of the queue is truncated on startup; the source still has that line and it is read again. A checksum failure in the middle of the queue stops the process rather than losing the rest of the segment.

## Build

```sh
go test ./...
GOOS=freebsd GOARCH=amd64 CGO_ENABLED=0 go build -o kproxy-logs-ingest ./cmd/kproxy-logs-ingest
```

Use `GOARCH=arm64` for an arm64 host. Linux:

```sh
GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -o kproxy-logs-ingest ./cmd/kproxy-logs-ingest
```

The tests run on the build machine. A FreeBSD cross-compile is not a FreeBSD runtime test.

## Run

```sh
kproxy-logs-ingest -config /usr/local/etc/kproxy-logs-ingest.yaml
```

Flags:

| Flag | Default | Meaning |
|---|---|---|
| `-config` | `/usr/local/etc/kproxy-logs-ingest.yaml` | YAML configuration file |
| `-log-level` | `info` | `debug`, `info`, `warn` or `error` |

An unknown YAML key, or an invalid value, prevents startup. `SIGTERM` and `SIGINT` stop the tail, flush open batches, and wait `shutdown_timeout` (default 10s) for VictoriaLogs. Anything unacknowledged stays in the queue and is sent on the next start.

## Configure

See [`config.example.yaml`](config.example.yaml). Defaults match that file when a key is omitted. `source.path`, `victorialogs.url` and `storage.path` have no default.

| Section | Key | Meaning |
|---|---|---|
| `source` | `path` | Access log to tail, for example `/data/log/angelcloud/kproxy-access.log` |
| | `start_at` | `end` or `beginning`; applies only when there is no checkpoint, after which the checkpoint wins |
| | `max_line_size` | Largest line delivered; longer lines are skipped with a rate-limited warning |
| | `poll_interval` | File check interval, default 200 ms; no inotify/kqueue watcher |
| `victorialogs` | `url` | Base URL, for example `http://127.0.0.1:9428`; must not contain credentials |
| | `project_id` | `ProjectID` header, default `0` |
| | `compression` | `gzip` or `none` |
| | `auth_headers` | Optional extra request headers |
| | `ca_file` | Optional PEM CA bundle |
| | `timeout` | Request timeout |
| | `msg_field`, `stream_fields` | JSON-line fields sent to VictoriaLogs |
| `batch` | `max_records`, `max_bytes`, `flush_interval` | Batch size and latency |
| | `workers` | Concurrent HTTP requests; one slow tenant occupies one worker |
| `storage` | `path` | Local durable queue directory; keep it private (`0700`) |
| | `max_size`, `quarantine_max` | Queue and quarantine limits |
| | `shutdown_timeout` | Grace period on stop |
| `logging` | `level`, `format` | Collector log, JSON or text |
| `metrics` | `listen` | Optional plain-text counter page, for example `127.0.0.1:9198` |
| `activity` | `enabled` | Enable direct-S3 admission (see below) |
| | `socket` | Unix socket path |
| | `backend_url` | Backend HTTP origin, no path |
| | `edge_id`, `token_env` | Edge identity and the environment variable holding its token |
| | `max_bytes` | Local activity queue limit |

## Record format

Nested fields other than the header maps are copied through as JSON. The top-level `msg` becomes an Apache combined line with the duration appended:

```text
127.0.0.1 - - "GET /path HTTP/1.1" 200 2326 "https://example/" "Mozilla/5.0" 14ms
```

`_time` is added from `ts` as RFC3339Nano UTC without turning the timestamp into a float; the original `ts` stays. The host is not included. The path is Caddy's `uri`, including the query string. Missing user, referrer, user agent or response size becomes `-`. Each name in `request.headers` and `resp_headers` is stored as one string; repeated values of the same name are joined with a newline.

## VictoriaLogs request

```http
POST /insert/jsonline?_time_field=_time&_msg_field=msg&_stream_fields=service_name,service_id,namespace_id,source
AccountID: <logs_account_id>
ProjectID: 0
Content-Type: application/stream+json
```

A 2xx response is success. `408`, `429` and `5xx` are retried with jittered exponential backoff capped at 30 seconds. Other 4xx responses are quarantined and acknowledged, so one bad batch cannot block every other tenant.

## Direct-S3 activity admission

With `activity.enabled`, the collector opens a root-only Unix socket that `kproxy` calls before acknowledging direct-S3 mutations. Each accepted record is appended to a separate WAL and `fsync`ed before the edge replies, then delivered to the backend's namespace activity API in batches. The collector never stores object data.

- Requires `KPROXY_EDGE_ID` and a token of at least 32 characters in the variable named by `token_env` (default `KPROXY_TOKEN`). Without protected edge credentials, startup fails.
- `socket` must be an absolute path; the path must not be a live socket or a non-socket file.
- `max_bytes` must be at least 8 KiB; delivery is at least once, so the backend must tolerate repeats.

## Install on FreeBSD

On a host that keeps services under `/data/srv/apps`, use [`deploy/kproxy-logs-ingest.service/ansible.yaml`](deploy/kproxy-logs-ingest.service/ansible.yaml). Copy it to `/data/srv/apps/kproxy-logs-ingest.service/ansible.yaml`, install the binary as `bin/kproxy-logs-ingest`, and run the playbook there. It writes the config, installs `kproxy_logs_ingest`, and restarts when the binary or config changes. See [`deploy.md`](../docs/deploy.md).

Without that layout, install the binary at `/usr/local/bin/kproxy-logs-ingest` and the config at `/usr/local/etc/kproxy-logs-ingest.yaml`. Create the queue directory and keep it private:

```sh
install -d -m 0700 /var/db/kproxy-logs-ingest
```

The process needs to read the access log (for example `/data/log/angelcloud/kproxy-access.log`). Running it as root matches the other angelcloud services. The standalone rc script is `rc.d/kproxy_logs_ingest`:

```sh
sysrc kproxy_logs_ingest_enable=YES
sysrc kproxy_logs_ingest_config=/usr/local/etc/kproxy-logs-ingest.yaml
service kproxy_logs_ingest start
```

## Install on Linux

The same binary and configuration file. There is no systemd unit; run it under your existing supervisor. The follower uses portable reads and polling, not inotify.

## Failure behavior

| Event | What happens |
|---|---|
| Bad JSON, bad account, bad timestamp | One quarantine line; the source moves on |
| Quarantine over `quarantine_max` | The collector returns an error and stops; the checkpoint stays put |
| Queue over `max_size` | Reading pauses; nothing is dropped |
| VictoriaLogs down, or HTTP 429/5xx | The batch stays queued and is retried; other workers continue |
| HTTP 4xx other than 408/429 | The batch is quarantined and removed from the queue |
| Process killed | The next start replays unacknowledged frames, then continues from the checkpoint |
| Rename/create rotation | The old descriptor is read to EOF, then the new file from the start |
| `copytruncate` | The same inode gets smaller, so the offset resets to 0; already-sent lines can repeat |
| File disappears | The follower waits and opens it again when it returns |

`kproxy` appends to stdout redirected by its launcher. Rotation is external and must reopen the writer (a supervised restart) after renaming the file. The collector drains the old descriptor before reading the new one.

## Tuning

- `batch.max_records`, `max_bytes`, `flush_interval` trade latency for request rate.
- `batch.workers` is the concurrency limit per VictoriaLogs endpoint.
- `source.poll_interval` controls how often the file is checked; the default is 200 ms.
- `source.max_line_size` protects the parser. `kproxy` keeps its lines under 256 KiB, so a longer line means another producer.
- `metrics.listen` serves a plain-text counter page (`records_read`, `records_delivered`, `records_invalid`, `retries`, `http_failed`, `buffered_records`, `buffered_bytes`, `source_offset`, delivery latency); leave it empty to disable.

The collector's own log does not include access-log lines, because those can contain cookies.

## Troubleshooting

- **No progress, with `local queue is full`:** VictoriaLogs is behind or one tenant is stuck. Check `http_failed` and the process log. Do not delete the queue directory if you still need those lines.
- **Startup exits with `local queue frame is corrupt`:** a checksum failed mid-segment. Copy the queue aside before deleting anything.
- **Lines in `quarantine.log`:** each object has `reason` and `line`. Fix the producer; the source line is not retried.
- **No logs for one namespace in Grafana:** check that the namespace's `logs_account_id` matches the `AccountID` that was sent. Tenant 0 is stored but is not shown in a namespace org.
- **Activity admission fails:** check that the socket is root-owned, the edge identity matches, and the token variable has at least 32 characters.

## Layout

```text
cmd/kproxy-logs-ingest/          executable
internal/tail/                   file follower and checkpointing
internal/parse/                  JSON validation and log line shaping
internal/wal/                    durable queue
internal/batch/                  batching and flush policy
internal/deliver/                VictoriaLogs HTTP delivery
internal/activity/               direct-S3 admission socket
internal/metrics/                counter page
deploy/                          Ansible playbook for the /data/srv/apps layout
rc.d/                            FreeBSD service script
config.example.yaml              complete example configuration
```

## Related repositories

| Repository | Role |
|---|---|
| `kproxy` | Produces the access log and calls the activity socket |
| `backend` | Receives activity events and serves namespace log queries |
| `runner` | Ships cell application logs separately |
| `docs` | [`log-ingest.md`](../docs/log-ingest.md), [`s3.md`](../docs/s3.md) |

## License

BSD-3-Clause. See [LICENSE](LICENSE).
