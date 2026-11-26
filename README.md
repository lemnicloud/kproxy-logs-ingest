# kproxy-logs-ingest

A single process that tails one kproxy access log and delivers each JSON line to the VictoriaLogs tenant named by that line's `logs_account_id`.

Cell logs are a different path. The runner pushes those itself. This program only reads the edge access log.

## What it guarantees

- Each HTTP request goes to one tenant. The `AccountID` header is the integer in the top-level `logs_account_id` string. `ProjectID` comes from the config and defaults to 0.
- `"0"` is tenant 0. That is the edge's own traffic (the console, unknown hosts). It is not a fallback for bad records.
- A record with a missing, empty, numeric, fractional, or non-canonical `logs_account_id` is not sent. It is appended to `quarantine.log` and the file checkpoint moves past it. If that file is full, the collector stops moving forward.
- A line is delivered only after it has been written to the local queue and that write has been `fsync`ed. The source checkpoint moves only after that. Lines are synced in groups, at most 1,000 lines or 200 ms at a time.
- Delivery is at least once. A timeout after VictoriaLogs has already stored the batch is retried, so a line can appear twice.
- The queue does not drop records when it is full. Reading pauses until space frees up.
- A torn frame at the end of the queue is truncated on startup. The source file still has that line, so it is read again.
- A checksum failure in the middle of the queue stops the process. Skipping it could lose the rest of the segment.

Nested fields other than the header maps are copied through as JSON. The top-level `msg` is an Apache combined line with the duration added at the end: `127.0.0.1 - - "GET /path HTTP/1.1" 200 2326 "https://example/" "Mozilla/5.0" 14ms`. The time stays in `_time`. The host is not included. The path is Caddy's `uri`, including the query string. A missing user, referrer, user agent, or response size is `-`. Each name in `request.headers` and `resp_headers` is stored as one string. Repeated values of the same name are joined with a newline. `_time` is added from `ts` without turning the timestamp into a float. The original `ts` stays.

## Layout

```
kproxy-logs-ingest/
  cmd/kproxy-logs-ingest/          the executable
  internal/                 tail, parse, queue, batch, HTTP
  deploy/kproxy-logs-ingest.service/   Ansible playbook for /data/srv/apps
  rc.d/kproxy_logs_ingest          FreeBSD service script for a host without that playbook
  config.example.yaml
```

## Build

```sh
cd kproxy-logs-ingest
go test ./...
GOOS=freebsd GOARCH=amd64 CGO_ENABLED=0 go build -o kproxy-logs-ingest ./cmd/kproxy-logs-ingest
```

Use `GOARCH=arm64` for an arm64 host. Linux:

```sh
GOOS=linux GOARCH=amd64 CGO_ENABLED=0 go build -o kproxy-logs-ingest ./cmd/kproxy-logs-ingest
```

The tests run on the build machine. A FreeBSD cross-compile is not a FreeBSD runtime test.

## Install on FreeBSD

On a host that keeps services under `/data/srv/apps`, use `deploy/kproxy-logs-ingest.service/ansible.yaml`. Copy that file to `/data/srv/apps/kproxy-logs-ingest.service/ansible.yaml`, install the binary as `bin/kproxy-logs-ingest`, and run the playbook there. It writes the config, installs `kproxy_logs_ingest`, and restarts when the binary or the config changes. [deploy.md](../docs/deploy.md) has the steps.

Without that layout, put the binary at `/usr/local/bin/kproxy-logs-ingest` and the config at `/usr/local/etc/kproxy-logs-ingest.yaml`. Create the queue directory and keep it private:

```sh
install -d -m 0700 /var/db/kproxy-logs-ingest
```

The process needs to read `/data/log/angelcloud/kproxy-access.log`. Running it as root matches the other angelcloud services. The rc script for this layout is `rc.d/kproxy_logs_ingest`.

```sh
sysrc kproxy_logs_ingest_enable=YES
sysrc kproxy_logs_ingest_config=/usr/local/etc/kproxy-logs-ingest.yaml
service kproxy_logs_ingest start
```

`SIGTERM` and `SIGINT` stop the tail, flush open batches, and wait `shutdown_timeout` (default 10s) for VictoriaLogs. Anything still unacknowledged stays in the queue and is sent on the next start.

## Install on Linux

The same binary flags and config file. There is no systemd unit. Run `kproxy-logs-ingest -config /path` under whatever supervisor you already use. The file follower uses portable reads and polls. It does not use inotify.

## Configuration

`kproxy-logs-ingest -config <file>` and `-log-level debug|info|warn|error`. An unknown YAML key, or an invalid value, prevents startup.

See `config.example.yaml`. Defaults match that file when a key is omitted. `source.path`, `victorialogs.url`, and `storage.path` have no default.

`source.start_at` is `end` or `beginning`. `end` applies only when there is no checkpoint. After that, the checkpoint wins.

`victorialogs.compression` is `gzip` or `none`. `auth_headers` is an optional map of extra request headers. `ca_file` is an optional PEM bundle. The URL must not contain a username or password.

Stream fields default to `service_name`, `service_id`, `namespace_id`, and `source`. `source` is `http` on every line. Cell logs from the runner use `source` `app`. Do not put the URI, the client IP, or a request id there.

## VictoriaLogs

The request is:

```http
POST /insert/jsonline?_time_field=_time&_msg_field=msg&_stream_fields=service_name,service_id,namespace_id,source
AccountID: <logs_account_id>
ProjectID: 0
Content-Type: application/stream+json
```

This matches the current VictoriaLogs JSON-line API and the `AccountID` / `ProjectID` tenant headers. `_time` is RFC3339Nano in UTC, taken from Caddy's `ts`. A 2xx response is success. 408, 429, and 5xx are retried with jittered backoff, capped at 30 seconds. Other 4xx responses are written to the quarantine file and acknowledged, so one bad batch cannot block every other tenant.

## Failure behavior

| Event | What happens |
|---|---|
| Bad JSON, bad account, bad timestamp | One quarantine line. The source moves on. |
| Quarantine file over `quarantine_max` | The collector returns an error and stops. The checkpoint stays put. |
| Queue over `max_size` | Reading pauses. Nothing is dropped. |
| VictoriaLogs down, or HTTP 429 or 5xx | The batch stays in the queue and is retried. Other workers can still send other batches. |
| HTTP 4xx other than 408 and 429 | The batch is quarantined and removed from the queue. |
| Process killed | The next start replays unacknowledged frames, then continues the file at the checkpoint. |
| Rename and create rotation | The old descriptor is read to EOF, then the new file is read from the start. |
| copytruncate | The same inode gets smaller, so the offset goes back to 0. Lines already sent can be sent again. |
| File disappears | The follower waits and opens it again when it returns. |

kproxy appends to stdout redirected by its launcher. Rotation is external and must reopen the writer (a supervised restart) after renaming the file. The collector drains the old descriptor before reading the new file. copytruncate can duplicate lines.

The queue is `fsync`ed once per group of lines, then the checkpoint file is written, `fsync`ed, and renamed. A crash can leave a short frame at the end of a segment. It is truncated. The checkpoint doesn't include lines from an unfinished group, so they are read again from the source, and a line that reached the queue can be sent twice.

## Tuning

- `batch.max_records`, `batch.max_bytes`, and `batch.flush_interval` trade latency for request rate.
- `batch.workers` is the number of concurrent HTTP requests. One slow tenant occupies one worker.
- `source.poll_interval` is how often the file is checked. The default is 200ms. There is no kqueue or inotify watcher.
- `source.max_line_size` is the largest line that will be delivered. A longer line is skipped up to its newline, the checkpoint moves past it, and a warning with the count is logged at most once a minute. kproxy keeps its own lines under 256 KiB, so this only happens with another producer.
- `metrics.listen` (for example `127.0.0.1:9198`) serves a plain text counter page. Leave it empty to disable it.

The collector's own log does not include access-log lines. Those can contain cookies.

## Troubleshooting

- No progress and a log line `local queue is full`: VictoriaLogs is behind, or a tenant is stuck. Check `http_failed` and the process log. Free space by repairing VictoriaLogs. Do not delete the queue directory if you still need those lines.
- The process exits on startup with `local queue frame is corrupt`: a checksum failed in the middle of a segment. Do not delete it until you have copied it aside.
- Lines in `quarantine.log`: each object has `reason` and `line`. Fix the producer.
- Access logs missing for one namespace in Grafana: confirm that namespace's `logs_account_id` matches the `AccountID` that was sent. Tenant 0 is stored and is not shown in a namespace org.
