# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Commands

```bash
go build                                  # builds the orchestrator, redis-job-orchestrator(.exe), in the repo root
go build ./cmd/jobctl                     # builds the CLI
go test ./...                             # CI runs: go test -v ./...
go test -run TestProcessMessage .         # single test
go test -run 'TestShouldAdvance/<case name>' .   # single table-driven subtest
go test -run TestEndToEnd .               # full loop: client → processor → fake workers → records
./redis-job-orchestrator.exe -l -r localhost:6379   # local run: stdout logging, local Redis (ENV defaults to dev)
```

- Tests need no real Redis: they use `miniredis`. `job_processor_test.go` fakes the catalog and job repository (`fakeCatalog`, `fakeJobRepo`); `e2e_test.go` wires the real catalog, repository and client together with fake workers; `internal/catalog`, `repository/job`, `client` and `cmd/jobctl` test their Redis code against miniredis.
- Running the orchestrator always requires AWS credentials with SSM read access: `config.LoadConfig` pulls the Redis address and ElasticSearch API key from SSM (via `paramtag` `ssm:` struct tags in `config/config.go`, on AWS SDK for Go v2) and exits if that fails, even when `-r` is passed. The SSM parameter list in `.terraform/main.tf` (`ssm_parameter_names`) must match those tags. `jobctl` needs only Redis.
- Redis (6.2+, for `XPENDING ... IDLE`) is the only runtime dependency.
- Config is read from `./config` relative to the working directory, so run from the repo root. `config/appsettings.json` is the base; `appsettings.<ENV>.json` is merged over it.
- CI (CircleCI): build (linux, CGO disabled) → test → ECR image → manually approved deploys to ECS dev → qa → prod (prod only from `master` or `hotfix*` branches). `taskDefinition.json` is rendered with `envsubst`. Infrastructure is in `.terraform/`; TECHNICAL.md's Deployment section has the setup steps.

## Architecture

A single-loop router plus a client. The router does no work itself; it moves a job through a workflow of *processes* (each a separate worker service) via Redis streams, and keeps a record of each job in Redis. It doesn't care what put a job on the manager stream. README.md is the portfolio overview; TECHNICAL.md documents the message format, Redis keys, record fields, routing and rerun rules, and the worker contract in detail. Read TECHNICAL.md before changing routing behaviour, and keep both in step with the code.

**`protocol/`** is the single definition of everything shared through Redis: `protocol.Job` (the stream message; `main.Job` is an alias), `protocol.Keys` (every key name; build keys through it, never with `fmt.Sprintf`), the record field names (`Field*`, `StepField*`), statuses, rerun modes, catalog entries and saved workflow entries. The orchestrator, `client/` and workers all use it.

**Flow:** `main.go` reads the manager stream (`<prefix>:job_manager`) as a consumer-group member and calls `JobProcessor.handleMessage` for each message, which runs `processMessage` (`job_processor.go`) and, if that fails the job, marks it failed and deletes its `completed_steps` set. `processMessage` `XADD`s the job to `<prefix>:process:<process key>` for each next step. Workers send the job back to the manager stream with `last_completed_index` unchanged (the router assigns indexes when dispatching). When a read times out with no messages, `main.go` reclaims stuck pending messages (`AttemptToRecoverStuckJobs`) and runs them through the same path.

**Error contract:** `processMessage` returns `(*jobID, error)`. A non-nil job ID means "fail this job". A nil ID with an error means the message itself was unusable (bad body/JSON, or no `job_id`). Every message is ACKed regardless of outcome; there is no automatic retry.

**Sequential vs parallel:** whether a process is sequential comes from the process catalog (`internal/catalog`), a cached copy of the Redis hash `<prefix>:process_catalog` (field = process key, value = JSON `protocol.CatalogEntry`; `sequential` required, `enabled` defaults to true). Disabled processes are still routed so in-flight jobs finish; the client rejects new jobs that use them. The cache refreshes on an interval and reloads once on a miss; an unparseable entry is logged and skipped, so jobs using it fail as an unknown process. Process keys are opaque strings; don't parse them.
- `determineNextSteps`: the next sequential step alone, or a run of consecutive parallel steps up to the next sequential one.
- `shouldAdvance`: records the finished step index in the Redis set `<prefix>:completed_steps:<job id>`. For a parallel step it finds the surrounding parallel group (neighbouring steps with unknown process keys are skipped, not treated as group boundaries) and advances only when every index in the group is done, then moves `LastCompletedIndex` to the end of the group. The `SADD` and the group check run in one `MULTI` transaction so that, when several orchestrator instances handle replies from the same group at once, exactly one advances the job (`job_processor_race_test.go`); keep them in one transaction.

**Job records (`repository/job`, orchestrator side):** behind `JobRepositoryInterface` so tests can fake it. Each job has a hash `<prefix>:job:<job id>` and an entry in the sorted set `<prefix>:jobs` (score = creation time in ms). `RecordJobStarted` runs on a job's first message (`last_completed_index` -1): it sets `processing` and, with `HSETNX`/`ZADD NX`, saves the job JSON, creation time and index entry if the client didn't already. Only that first message sets the status. Every write resets the record's TTL (`JobRecordTTLHours`); index entries older than the TTL are trimmed when jobs start. Record write failures during routing are logged and routing continues. `MarkJobAsAborted` uses `HSETNX` on `completed_utc` so only the first reply after an abort sets the status, and never over a finished job.

**Client (`client/`, `cmd/jobctl`):** `Prepare` takes the steps from the request or a saved workflow (`<prefix>:workflow_catalog`, read only by clients), checks them against the catalog, and builds the payload: catalog `default_payload` ← saved workflow overrides ← request overrides, each applied with JSON Merge Patch (RFC 7396, `client/merge.go`); payload entries for processes not in the workflow are rejected. `Submit` runs `Prepare`, then claims the ID with `HSETNX` on the `job` field, writes the record (status `created`) and index entry, and `XADD`s, in one transaction. `Rerun` creates a new job from a finished one's saved `job` field (from start, or only the non-completed steps) and links them (`rerun_of`/`rerun_mode`/`rerun_steps` on the new record, `rerun:<new id>` on the original); the original record is otherwise untouched. Reruns reuse the saved merged payload and never merge again. `jobctl` is a thin stdlib-`flag` layer over the client; its logic is in `run()` so it's testable.

**Logging:** `internal/log.LoggerAdapter` wraps zerolog; ElasticSearch (`eslogger.go`) when `ElasticSearch.CloudId` is set, stdout otherwise, with `-l`, or when ES init fails. Use structured fields (`Str("jobID", ...)`, `Str("processKey", ...)`). The logs are the job history beyond the record TTL.

## Conventions

- Job IDs are producer-chosen strings (`job_id`); the client generates ULIDs. The router re-marshals `protocol.Job` when dispatching, so any top-level field not on that struct is dropped from the message workers receive. Add fields there before workers rely on them. `Payload` entries are `json.RawMessage`, so the router passes them through without decoding.
- Adding a process is a catalog entry (`jobctl process put`) in each environment where its worker is deployed; it needs no code change here.
- Saved workflows store only payload overrides, never copies of defaults, so default changes reach them. Payload merging happens only in the client; the router never changes a payload, and jobs written directly to the stream get no defaults.
- Recent commits use Conventional Commits with a scope, e.g. `fix(job): ...`, `refactor(process): ...`.
