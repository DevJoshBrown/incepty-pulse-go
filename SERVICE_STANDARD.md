# Incepty service reporting standard

Every Incepty service reports to Pulse in the same way, so that Pulse can show what each service is doing, whether it runs as often as it should, and alert when it breaks. This is the rulebook for that. It is written for Claude Code agents and for people building or changing an Incepty service.

Read it before you:
- create a service;
- add or change a scheduled job, a long-running task, an external API integration, or a web endpoint;
- finish any piece of work in an Incepty repository (see the [checklist](#checklist)).

Rules marked **Planned, do not use yet** describe features Pulse does not have yet. Do not write code for them. Do structure your code so they are easy to add later. This file changes when they ship.

This repository is public. Never copy real hostnames, tokens or customer data into examples.

## 1. Connect

- **Library:** Go services use `github.com/DevJoshBrown/incepty-pulse-go` (this repository).
- **Anything else:** cron jobs, scripts and non-Go programs use `pulse-run`, or the plain HTTP API.
- **Configuration:** two settings only, `PULSE_ENDPOINT` and `PULSE_TOKEN`, from the environment or the platform's secrets.
  - Add both to the service's `.env.example` with empty values and a comment.
  - Never commit a real token, and never put it on a command line.
- **Without the settings**, the client does nothing and the service runs normally. Tests and local runs must not need Pulse.
- **Create the client once at startup.** Call `Close` on shutdown, with a deadline of a few seconds, so queued reports are sent:

  ```go
  p := pulse.New(pulse.Config{Endpoint: os.Getenv("PULSE_ENDPOINT"), Token: os.Getenv("PULSE_TOKEN")})
  defer func() {
  	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
  	defer cancel()
  	_ = p.Close(ctx)
  }()
  ```
- **Never let Pulse slow or stop the service.** Do not call `Flush` in a job's hot path. Do not fail a job because reporting failed.

## 2. Register the service (the user does this)

An agent cannot register a service. In the pull request description, give the user what to enter on the Pulse dashboard's **Manage services** page:
- **Service ID:** lower-case with dashes, for example `orderwise-sync`. It never changes.
- **Name** and **owner**.
- **Every job:** its name, its cron schedule in UTC, and a grace period (how late a run may start before it counts as missed).
- **Health checks:** each public `https` URL, if the service serves HTTP.
- **Cloudflare Worker name**, if it runs on Workers.

The user then creates a token on the **Tokens** page and sets the two secrets. Job names in code must match the registered names exactly.

## 3. Report every run of every job

Every scheduled or recurring piece of work is a **job**: a sync, a poll, a nightly reconcile, a cleanup. Each run sends exactly one run report.

```go
run := p.StartRun("reconcile")
// ... work ...
run.Count("upserted", n)
run.RunError("hubspot_404", "deal not found", "deal 88123")
run.Finish(ctx, status)
```

- **Job names** are `snake_case`, at most 64 characters, and stable. Renaming a job means changing its registration too.
- **Status:**
  - `success`: everything worked;
  - `partial`: the run finished, but some records failed;
  - `failed`: the run could not do its work (auth failed, source down, crashed).
- **Every exit path must call `Finish`.** That includes errors and panics: use `defer`. A run that never finishes looks the same as a run that never started.
- **One run is one report.** A long-lived worker that processes a queue reports one run per batch or per cycle, not one per item.
- **Shell or cron jobs:** `pulse-run --job <name> -- <command>`. Its exit code becomes the status.

### Counts

Use the standard keys whenever the meaning fits. Pulse draws records per run and per day from them.

| Key | Meaning |
|---|---|
| `created` | New records written to the destination |
| `updated` | Existing records changed |
| `upserted` | Written when you cannot tell created from updated |
| `deleted` | Records removed or archived |
| `skipped` | Deliberately not processed (filtered out, not eligible) |
| `noop` | Checked and already up to date |
| `error` | Records that failed. Pulse treats this as the run's error count. |

You may add keys specific to the service, such as `orders_checked` or `emails_queued`, up to 20 keys in total. Counts are whole numbers, never negative.

### Errors

- **Record-level failures inside a run:** `run.RunError(code, message, ref)`. Set the status to `partial` when the run otherwise completed.
- **Something someone should know now**, not at the end of the run: `p.Error(ctx, level, code, message, fields...)`.
  - `warning`: worth knowing, nothing to do right now.
  - `error`: something is broken and needs fixing.
  - `critical`: someone must act now (data loss, all syncing stopped). Use it rarely. It alerts immediately, day or night.
- **Codes** are stable `snake_case` identifiers named `<system>_<problem>`, such as `hubspot_429`, `orderwise_auth`, `cuseum_timeout`. Pulse groups repeats of a code into one incident, so do not put ids, counts or times in the code.
- **Messages** are short plain English, at most 500 characters.
- **Refs** identify the record, such as `order 55120` or `contact 10234`. They never hold its contents.

## 4. Health endpoint (services that serve HTTP)

- Serve `GET /healthz`. Answer `200` with a short body such as `ok` when the service can do its job.
- Answer `503` when it cannot, for example when its database is unreachable.
- It is cheap and fast: well under a second, no auth, no secrets or internal detail in the body, and no calls to rate-limited external APIs.
- In production it must be reachable over public `https` on the normal port, because that is the only kind of address Pulse can check.

## 5. Standard metrics

Send these when they apply. Pulse gives each a purpose-built card in the service page's Metrics panel, covering the last 24 hours.

| Metric | Type | Labels | Send when |
|---|---|---|---|
| `data_lag_seconds` | gauge | `job` | After each run or batch: the age of the newest source record you have processed. Shows how far behind the source the service is. |
| `backlog` | gauge | `job` | Items waiting to be processed, if the service has a queue or a pending list. |
| `api_calls` | counter | `api` | Each call to an external API (`api` = `hubspot`, `orderwise`, `cuseum`, …). |
| `api_rate_limited` | counter | `api` | Each `429` or equivalent from an external API. |
| `api_quota_remaining` | gauge | `api` | When the API tells you (for example HubSpot's daily-remaining header). |
| `api_quota_limit` | gauge | `api` | Alongside `api_quota_remaining`. |

```go
p.Counter("api_calls", 1, pulse.L("api", "hubspot"))
p.Gauge("data_lag_seconds", time.Since(newest).Seconds(), pulse.L("job", "poll"))
```

- **Other metrics** are welcome if they help someone understand the service at a glance. Pulse shows any metric it does not recognise as a plain chart of the average value reported each hour, with the latest value. Send them as gauges (`Gauge`): a count of things a run did belongs in the run report's `counts` instead. Good candidates: items in a domain queue, cache hit rate, size of the last export.
- **Names and label keys** are `snake_case`. At most 3 labels per point, and label values are short. **Never** use an id, an email or free text as a label value, because every distinct value is a new series.

## 6. Live activity

Pulse shows each running job's current step and progress, such as "Reconciling new orders, 340 of 810". A running job that goes quiet for 10 minutes is marked stalled and raises a Warning. Needs pulse-go v0.2.0 or later; step timings need v0.3.0.

- **Split long jobs into a few named phases** and call `run.Step` at the start of each, such as "Fetching changed orders", "Reconciling new orders" and "Checking for status changes".
  - Write each step as a short phrase a person would understand, at most 80 characters.
  - **Never** put ids, names, emails or other record data in a step. Steps are shown as they are.
- **Report progress** with `run.Progress(done, total)` inside a phase's loop. Find the total where that is cheap, such as the number of records fetched before processing them, so progress shows as a percentage. Otherwise pass `total` 0.
- **Call it freely.** `Step` and `Progress` only update memory. The library sends the latest state at most every 5 seconds.
- **Step timings come free** from pulse-go v0.3.0: the run report includes how long each step took, and the service page shows where runs spend their time. Keep step names stable from run to run (no counts or dates in them), so the times can be compared.
- **Always `Finish`** the run on every exit path (section 3), so the job shows as idle.
- **Short jobs** (under about 5 seconds) need nothing: they never show as running.
- **`pulse-run` jobs** show as running while the command runs, with no step or progress.

## 7. Machine resources (Planned, do not use yet)

- **Services on a Lightsail machine** will be covered by `pulse-agent`, a small program installed once per machine. It reports CPU, memory and disk for the machine and for each systemd unit.
  - Run each service as its own systemd unit with a clear name, such as `orderwise-sync.service`, so its share can be shown.
- **Go services in Cloudflare containers** will report their own CPU and memory through this library.

## 8. Personal data

- **Never** send names, email addresses, phone numbers, addresses, message contents or anything else about a person or customer.
- Use record ids. Pulse scrubs what it can, but that is a safety net, not permission.
- **Never** send secrets, tokens or credentials in any field, count, label or message.

## 9. Tests

- **The service's own tests run with `PULSE_ENDPOINT` unset**, so reporting is a no-op.
- **For each job, at least one test** points the client at an `httptest.Server` and asserts what is sent:
  - the run report's job name;
  - its status for success, for partial failure and for failure;
  - the key counts.
- **Test that no personal data or secret can reach a report.** For example, give an error message an email address and assert it is not sent as-is, or that only the ref is used.

## Checklist

Before handing work back in any Incepty repository, check every item that applies, and state in the pull request which items apply and how each is met:

- [ ] `PULSE_ENDPOINT` and `PULSE_TOKEN` are read from the environment, documented in `.env.example`, and never committed.
- [ ] The client is created once and closed on shutdown with a deadline.
- [ ] Every job sends exactly one run report per run, on every exit path, with a correct status.
- [ ] Job names match what the user is asked to register. The PR lists the registration values (section 2).
- [ ] Counts use the standard keys where they fit.
- [ ] Record failures use `RunError` with a stable code and an id-only ref. Urgent problems use `Error` with the right level.
- [ ] HTTP services serve `/healthz` per section 4.
- [ ] Standard metrics are sent where they apply (`data_lag_seconds`, `backlog`, `api_*`).
- [ ] No personal data, secrets or ids in labels, codes or messages.
- [ ] Tests cover the run reports, and the service's tests pass without Pulse.
- [ ] Long jobs call `run.Step` for each named phase and `run.Progress` inside its loop (section 6), with no record data in step names.
