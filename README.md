# incepty-pulse-go

The client for Incepty Pulse, the service monitor. It has two parts, both with no dependencies:

- **A Go library** (`pulse`) for services that want to report runs, errors and metrics.
- **`pulse-run`**, a wrapper that reports any command, script, systemd unit or cron job with no code changes.

Building or changing an Incepty service? Follow [SERVICE_STANDARD.md](SERVICE_STANDARD.md): what every service must report, and a checklist.

This repository is public. It must never contain secrets, tokens or real Incepty hostnames; examples use placeholders.

## Install

```bash
go get github.com/DevJoshBrown/incepty-pulse-go@latest                      # the library
go install github.com/DevJoshBrown/incepty-pulse-go/cmd/pulse-run@latest    # the wrapper
```

No access tokens, `GOPRIVATE` or vendoring needed.

## Configure

Both parts read two environment variables:

| Variable | What it is |
|---|---|
| `PULSE_ENDPOINT` | The ingest base URL, for example `https://ingest.example.com` |
| `PULSE_TOKEN` | This service's ingest token |

Both are shown on the service's **Connect** panel in the Pulse dashboard, and the token is created on the dashboard's **Tokens** page (it is shown once). Keep the token in the service's secrets. Never commit it, and never pass it on a command line, where other users can see it. With either variable missing, everything is a silent no-op and your service runs normally.

## The library

```go
p := pulse.New(pulse.Config{
	Endpoint: os.Getenv("PULSE_ENDPOINT"),
	Token:    os.Getenv("PULSE_TOKEN"),
})
defer p.Close(context.Background())    // send anything still queued before exit

run := p.StartRun("reconcile")         // job name must match the job registered in Pulse
run.Step("Reconciling new orders")     // shown live on the dashboard
run.Progress(340, 810)                 // done, total (0 if unknown)
run.Count("upserted", 12)
run.RunError("cuseum_401", "token refresh failed", "contact 10234")
run.Finish(ctx, pulse.StatusPartial)   // success | partial | failed

p.Error(ctx, pulse.LevelError, "hubspot_429", "rate limited after 3 retries", pulse.F("job", "poll"))
p.Gauge("queue_depth", 4, pulse.L("job", "poll"))
p.Counter("records_synced", 1, pulse.L("job", "poll"))
```

See [`example/main.go`](example/main.go) for a complete program.

### Live activity

While a run is open, the dashboard shows the job as running, with its current step and progress:

- **`Step(name)`** names what the run is doing now, in a short plain phrase (at most 80 characters). It clears the previous step's progress.
- **Step timings:** each step is timed from its `Step` call to the next one, or to `Finish`, and the run report lists each step's total time (`steps`). Pulse shows where runs spend their time. A repeated name adds to its total, `Step("")` ends the current step without starting another, and only the first 20 step names are timed.
- **`Progress(done, total)`** says how far the step has got. Pass `total` 0 when it is unknown. Call it as often as you like: it only updates memory.
- **Sending:** the latest state is sent every 5 seconds when it has changed (`Config.ActivityInterval`), and repeated every minute so a long step never looks stalled. `Finish` marks the job idle.
- **Short runs** that finish before the first update show nothing, and send nothing.
- **Always `Finish` a run.** A run left open keeps repeating its state until the process exits, and then shows as stalled after 10 minutes.
- Updates are sent once each, with no retries: the next update replaces a lost one.

### Guarantees

The client must never hurt the service using it:

- **No-op without config.** With `Endpoint` or `Token` empty, every call returns immediately.
- **Never blocks.** `Finish`, `Step`, `Progress`, `Error`, `Gauge` and `Counter` queue in memory and return. A background goroutine sends.
- **Bounded.** At most 256 queued reports, 1,000 metric series and 100 open runs with live activity. Beyond that, data is dropped, not buffered.
- **Short timeouts.** 2 seconds per attempt. Up to 3 retries with backoff on network errors, 429 and 5xx. 4xx errors are not retried.
- **Never panics.** A nil `*Client` or `*Run` is a valid no-op, and a panicking `OnError` callback is contained.
- **Limits applied client-side.** Messages, refs and values are truncated. Errors over 50 per run are counted in `meta.pulse_errors_dropped`, not sent. Reports are kept under 64 KB.

Set `OnError` to see why data was dropped. It never receives the token.

`Run.Finish(ctx, ...)` and `Client.Error(ctx, ...)` take a context for API symmetry. Delivery happens in the background and ignores cancellation, so a run whose context was cancelled still reports. `Flush` and `Close` do honour their context: they wait until everything is sent or the context ends.

## pulse-run

Runs a command and reports it to Pulse as one run of a job:

```bash
pulse-run --job extract -- /opt/orderwise/bin/sync --full
```

Register the job (name and schedule) in Pulse first. Pulse then also notices when it **doesn't** run on time.

| Flag | |
|---|---|
| `--job NAME` | Required. Lower case letters, digits and underscores, as registered in Pulse. |
| `--meta key=value` | Optional, repeatable. Extra text attached to the run report, such as `--meta dry_run=true`. |
| `--report-timeout 5s` | How long to wait for the report to be sent after the command ends. |

How it behaves:

- **Result:** exit status 0 is a successful run. Anything else is a failed run, with the exit status in the report. A command that cannot start is a failed run and exits 127. A command stopped by a signal is a failed run and exits 128 plus the signal number.
- **`pulse-run` exits with the command's own status**, so cron and systemd see exactly what they would without it. A Pulse outage, a bad token or a slow network never changes that.
- **Live activity:** a command that runs longer than 5 seconds shows as running on the dashboard until it ends. `pulse-run` cannot see inside the command, so there is no step or progress.
- **Output stays yours.** The command's output goes to the usual place and is never sent to Pulse. Only the job name, start and finish times, the result, any `--meta` you pass, and the exit status are reported.
- **The command does not receive `PULSE_TOKEN`.** The rest of its environment is unchanged.
- **Stop requests** (SIGTERM, Ctrl+C) are passed to the command, and the run is then reported as failed.
- **Never put the token on the command line.** There is deliberately no flag for it.

### With systemd

```ini
[Service]
EnvironmentFile=/etc/pulse.env            # PULSE_ENDPOINT=... and PULSE_TOKEN=..., readable only by the service user
ExecStart=/usr/local/bin/pulse-run --job extract -- /opt/orderwise/bin/sync
```

### With cron

```cron
*/5 * * * * . /etc/pulse.env && /usr/local/bin/pulse-run --job poll -- /opt/app/bin/poll
```

### Any language, no install

The wire contract is plain JSON over HTTPS, so anything can report with `curl`; the Connect panel in the dashboard has a ready-made command.

## Personal data

Never send names, emails or phone numbers. Use record ids: `"contact 10234"`, not a contact's details. Pulse removes emails and phone numbers it finds, but that is a safety net, not permission.

## Development

```bash
make check    # format, vet, staticcheck, gosec, govulncheck and race-enabled tests
```

`testdata/pulse_go_run.json` and `testdata/pulse_go_event.json` are golden copies of exactly what the client sends. If the wire format changes on purpose, rewrite them with `go test -update .` and expect Pulse's own tests to confirm it still accepts them. Releases are plain `vX.Y.Z` tags, and Pulse pins the version it tests against.

Changes go through a pull request with passing checks. See [SECURITY.md](SECURITY.md) for reporting vulnerabilities.
