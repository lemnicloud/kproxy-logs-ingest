# kproxy-logs-ingest

[![License: BSD-3-Clause](https://img.shields.io/badge/license-BSD--3--Clause-blue.svg)](LICENSE)

A small collector that tails the [kproxy](https://github.com/lemnicloud/kproxy) access log and delivers each line to the VictoriaLogs tenant of the namespace it belongs to. It also durably admits direct S3 mutation events for kproxy before the edge acknowledges them.

> **Naming.** It is part of [angelbase](https://angelbase.ai.id). `angelcloud` is the project's internal code name and still appears in paths such as `/data/log/angelcloud`. These names are operational and are not going to change.

## Contents

- [How it fits into angelbase](#how-it-fits-into-angelbase)
- [Features](#features)
- [How it works](#how-it-works)
- [Requirements](#requirements)
- [Building](#building)
- [Configuration](#configuration)
- [Testing](#testing)
- [Deployment](#deployment)
- [Operations](#operations)
- [Project layout](#project-layout)
- [Contributing](#contributing)
- [Security](#security)
- [License](#license)

## How it fits into angelbase

angelbase is a Heroku- and Fly.io-style platform as a service built on FreeBSD jails. Its components live in separate repositories in the [lemnicloud](https://github.com/lemnicloud) organization:

| Repository | Role |
|---|---|
| [kproxy](https://github.com/lemnicloud/kproxy) | Edge proxy; writes the access log and calls the activity socket |
| **kproxy-logs-ingest** (this repository) | Ships the access log to VictoriaLogs and admits direct S3 activity |
| [backend](https://github.com/lemnicloud/backend) | Control plane; receives activity events and serves namespace log queries |
| [runner](https://github.com/lemnicloud/runner) | Per-host agent; ships application logs from service cells itself |
| [user-docs](https://github.com/lemnicloud/user-docs) | Source of the [user documentation](https://angelbase.ai.id/docs/) |

It is not a general-purpose log shipper and does not read application logs from cells.

## Features

- **One tenant per request.** The VictoriaLogs `AccountID` header is the integer in each line's top-level `logs_account_id`. `ProjectID` comes from the configuration. Tenant `0` is the edge's own traffic (console, unknown hosts), not a fallback for malformed records.
- **No silent drops.** A line is acknowledged at the source only after it is written to a local write-ahead queue and `fsync`ed, in groups of at most 1,000 lines or 200 ms.
- **At-least-once delivery.** A timeout after VictoriaLogs stored a batch causes a retry, so a line can appear twice.
- **Backpressure.** When the queue is full, reading pauses; records are not discarded.
- **Quarantine.** Records with a missing or non-canonical `logs_account_id`, bad JSON or a bad timestamp go to `quarantine.log`, and the source moves on. If quarantine exceeds its limit, the collector stops.
- **Crash safety.** A torn frame at the end of the queue is truncated on startup and re-read from the source. A checksum failure in the middle of the queue stops the process rather than losing data.
- **Rotation aware.** Follows rename-and-create rotation and detects `copytruncate`.
- **Direct S3 activity admission.** An optional Unix socket that kproxy calls before acknowledging a direct S3 mutation; records are `fsync`ed to a separate queue and delivered to the backend in batches.
- **Portable.** Polling file follower, no inotify or kqueue; one static binary for FreeBSD or Linux.

## How it works

```text
kproxy-access.log ──► tail ──► parse/validate ──► local WAL ──► VictoriaLogs
                                                        │
kproxy (direct S3) ──► activity socket ──► WAL ─────────┴──► backend activity API
```

Each line is a Caddy-shaped JSON access-log record. The collector keeps nested fields as JSON, turns each header map entry into one string (repeated values joined with a newline), adds `_time` from `ts` as RFC 3339 UTC without converting through a float, and replaces the top-level `msg` with an Apache combined line plus the duration:

```text
127.0.0.1 - - "GET /path HTTP/1.1" 200 2326 "https://example/" "Mozilla/5.0" 14ms
```

Batches go to VictoriaLogs as:

```http
POST /insert/jsonline?_time_field=_time&_msg_field=msg&_stream_fields=service_name,service_id,namespace_id,source
AccountID: <logs_account_id>
ProjectID: 0
Content-Type: application/stream+json
```

A 2xx is success. `408`, `429` and `5xx` are retried with jittered exponential backoff capped at 30 seconds. Other 4xx responses are quarantined and acknowledged, so one bad batch cannot block other tenants.

## Requirements

- Go 1.27.3 or newer to build.
- FreeBSD or Linux to run.
- Read access to the kproxy access log, and a private, writable directory for the queue.
- A VictoriaLogs instance with multi-tenancy (`AccountID` headers).
- For activity admission: kproxy's edge credentials in the environment (see [Configuration](#configuration)).

## Building

```sh
make                                   # FreeBSD amd64 binary: ./kproxy-logs-ingest
make GOARCH=arm64                      # FreeBSD arm64
make GOOS=linux GOARCH=amd64           # Linux
go build ./cmd/kproxy-logs-ingest      # native build
```

`make` runs `CGO_ENABLED=0 go build`, so the result is a static binary that can be cross-compiled from any platform.

## Configuration

```sh
kproxy-logs-ingest -config /usr/local/etc/kproxy-logs-ingest.yaml
```

| Flag | Default | Meaning |
|---|---|---|
| `-config` | `/usr/local/etc/kproxy-logs-ingest.yaml` | YAML configuration file |
| `-log-level` | from `logging.level` | Overrides `logging.level` (`debug`, `info`, `warn`, `error`) |

Start from [`config.example.yaml`](config.example.yaml). Unknown keys and invalid values prevent startup. Sizes accept integers or strings such as `256KiB`, `1MiB` and `1GiB`; durations use Go syntax such as `200ms` or `10s`.

| Key | Default | Meaning |
|---|---|---|
| `source.path` | required | Access log to tail, for example `/data/log/angelcloud/kproxy-access.log` |
| `source.start_at` | `end` | `end` or `beginning`; used only when there is no checkpoint yet |
| `source.max_line_size` | `1MiB` | Longest line delivered; longer lines are skipped with a rate-limited warning |
| `source.poll_interval` | `200ms` | How often the file is checked |
| `victorialogs.url` | required | Base URL, for example `http://127.0.0.1:9428`; must not contain credentials |
| `victorialogs.project_id` | `0` | `ProjectID` header for every tenant |
| `victorialogs.timeout` | `10s` | Request timeout |
| `victorialogs.compression` | `gzip` | `gzip` or `none` |
| `victorialogs.msg_field` | `msg` | Message field |
| `victorialogs.stream_fields` | `service_name`, `service_id`, `namespace_id`, `source` | Stream fields |
| `victorialogs.auth_headers` | none | Extra request headers, for example for authentication |
| `victorialogs.ca_file` | system pool | PEM CA bundle |
| `batch.max_records` | `500` | Records per request |
| `batch.max_bytes` | `256KiB` | Bytes per request |
| `batch.flush_interval` | `2s` | Longest wait before a partial batch is sent |
| `batch.workers` | `4` | Concurrent requests (1 to 64); one slow tenant occupies one worker |
| `storage.path` | required | Queue and checkpoint directory; keep it private (`0700`) |
| `storage.max_size` | `1GiB` | Queue limit (at least `1MiB`) |
| `storage.quarantine_max` | `64MiB` | Quarantine file limit |
| `storage.shutdown_timeout` | `10s` | Grace period for VictoriaLogs on `SIGTERM` or `SIGINT` |
| `logging.level` | `info` | Collector log level |
| `logging.format` | `json` | `json` or `text` |
| `metrics.listen` | off | Plain-text counter page address, for example `127.0.0.1:9198` |
| `activity.enabled` | `false` | Enable direct S3 activity admission |
| `activity.socket` | `/var/run/kproxy-activity.sock` | Absolute Unix socket path; must match kproxy's `KPROXY_ACTIVITY_SOCKET` |
| `activity.backend_url` | required when enabled | Backend HTTP origin, with no path |
| `activity.edge_id` | `$KPROXY_EDGE_ID` | Edge record ID |
| `activity.token_env` | `KPROXY_TOKEN` | Environment variable that holds the edge token (at least 32 characters) |
| `activity.max_bytes` | 64 MiB | Activity queue limit, in bytes (at least 8192) |

Activity credentials come from the environment, never from the YAML file. The rc script can load them from kproxy's root-only environment file (see below). Without them, startup fails when activity is enabled. Delivery to the backend is at least once.

## Testing

```sh
go vet ./...
go test ./...
```

The tests run on the build machine; a FreeBSD cross-compile is not a FreeBSD runtime test.

## Deployment

### FreeBSD with the rc script

Install the binary at `/usr/local/bin/kproxy-logs-ingest`, the configuration at `/usr/local/etc/kproxy-logs-ingest.yaml`, and [`rc.d/kproxy_logs_ingest`](rc.d/kproxy_logs_ingest) in `/usr/local/etc/rc.d/`. Then:

```sh
install -d -m 0700 /var/db/kproxy-logs-ingest
sysrc kproxy_logs_ingest_enable=YES
sysrc kproxy_logs_ingest_config=/usr/local/etc/kproxy-logs-ingest.yaml
sysrc kproxy_logs_ingest_env=/path/to/kproxy/env     # only with activity enabled
service kproxy_logs_ingest start
```

The rc script runs the collector as root under `daemon(8)`, logs to `/data/log/angelcloud/kproxy-logs-ingest.log`, and, when `kproxy_logs_ingest_env` is set, sources that file (which must be root-owned with mode `0600` or `0400`) and exports `KPROXY_EDGE_ID` and `KPROXY_TOKEN`.

### FreeBSD with Ansible

[`deploy/kproxy-logs-ingest.service/ansible.yaml`](deploy/kproxy-logs-ingest.service/ansible.yaml) runs locally on the host from a service directory, by default `/data/srv/apps/kproxy-logs-ingest.service`. Put the binary at `bin/kproxy-logs-ingest` in that directory and run the playbook there. It writes the configuration from its variables, installs the rc script, and restarts the service when the binary or configuration changes. Override the variables at the top of the playbook (`kli_root`, `kli_victorialogs_url`, `kli_activity_enabled`, `kli_backend_url`, `kli_edge_env` and others) in a `host.yaml` next to it.

`make deploy` builds the FreeBSD binary, copies it with the playbook to the host over SSH, backs up the installed files under `APP/data/backup-<timestamp>`, installs the new ones, runs the playbook, and prints the service status. It needs `sudo` on the host.

```sh
make deploy HOST=admin@edge1.example.com APP=/data/srv/apps/kproxy-logs-ingest.service
```

`HOST` is the SSH destination and `APP` is the service directory on the host; both are required. If `APP` is not the playbook's default, set `kli_root` to the same path in `host.yaml`. To avoid typing them, put them in an untracked `local.mk`, which the Makefile includes:

```make
HOST ?= admin@edge1.example.com
APP  ?= /data/srv/apps/kproxy-logs-ingest.service
```

`make -n deploy` prints the commands without running them.

### Linux

Use the same binary and configuration under your own supervisor. There is no systemd unit.

### Log rotation

kproxy appends to a file its launcher redirects stdout to. Rotate by renaming the file and restarting kproxy so it reopens the log; the collector reads the old file to the end before starting on the new one. `copytruncate` works but can repeat lines that were already sent.

## Operations

### Failure behaviour

| Event | What happens |
|---|---|
| Bad JSON, account or timestamp | One quarantine line; the source moves on |
| Quarantine over `quarantine_max` | The collector stops with an error; the checkpoint stays put |
| Queue over `max_size` | Reading pauses; nothing is dropped |
| VictoriaLogs down, or HTTP 408, 429 or 5xx | The batch stays queued and is retried; other workers continue |
| Other HTTP 4xx | The batch is quarantined and removed from the queue |
| Process killed | The next start replays unacknowledged frames, then continues from the checkpoint |
| Rename-and-create rotation | The old file is read to the end, then the new file from the start |
| `copytruncate` | The offset resets to 0; already-sent lines can repeat |
| File disappears | The follower waits and reopens it when it returns |

### Metrics

`metrics.listen` serves a plain-text counter page with `records_read`, `records_delivered`, `records_invalid`, `retries`, `http_failed`, `buffered_records`, `buffered_bytes`, `source_offset` and delivery latency. The collector's own log never includes access-log lines, because they can contain sensitive headers.

### Troubleshooting

- **No progress and `local queue is full`:** VictoriaLogs is behind or one tenant is stuck. Check `http_failed` and the process log. Do not delete the queue directory if you still need those lines.
- **Startup fails with `local queue frame is corrupt`:** a checksum failed mid-segment. Copy the queue aside before deleting anything.
- **Lines in `quarantine.log`:** each entry has a `reason` and the `line`. Fix the producer; quarantined lines are not retried.
- **No logs for one namespace:** check that its `logs_account_id` matches the `AccountID` that was sent.
- **Activity admission fails:** check that the socket is root-owned, the edge ID matches, and the token variable holds at least 32 characters.

## Project layout

```text
cmd/kproxy-logs-ingest/          entry point
internal/config/                 YAML loading, defaults and validation
internal/tail/                   file follower and checkpoints
internal/parse/                  JSON validation and record shaping
internal/wal/                    durable local queue
internal/batch/                  batching and flush policy
internal/deliver/                VictoriaLogs HTTP delivery
internal/pipeline/               wiring from source to delivery
internal/activity/               direct S3 admission socket and backend delivery
internal/metrics/                counter page
deploy/                          Ansible playbook
rc.d/                            FreeBSD rc script
config.example.yaml              example configuration
```

## Contributing

Issues and pull requests are welcome. Keep changes focused, and run `gofmt`, `go vet ./...` and `go test ./...` before submitting. Commit messages use a short imperative title and a plain body.

## Security

Please report vulnerabilities privately. See [SECURITY.md](SECURITY.md).

## License

BSD-3-Clause. See [LICENSE](LICENSE).
