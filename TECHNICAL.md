# Technical reference

The details behind the [README](README.md): how to run the orchestrator, how it's configured, what it keeps in Redis, the exact routing and rerun rules, the contract a worker has to follow, and how it's deployed.

- [Running it locally](#running-it-locally)
- [Configuration](#configuration)
- [Redis keys](#redis-keys)
- [Process catalog](#process-catalog)
- [Saved workflows](#saved-workflows)
- [Payload merging](#payload-merging)
- [Job message](#job-message)
- [Job records](#job-records)
- [Reruns](#reruns)
- [Aborts](#aborts)
- [Workflow routing](#workflow-routing)
- [Writing a process worker](#writing-a-process-worker)
- [Code layout](#code-layout)
- [Testing](#testing)
- [Deployment](#deployment)
- [Known limitations](#known-limitations)

## Running it locally

Requirements:

- **Go** 1.24 or later
- **Redis** 6.2 or later
- **AWS credentials** with SSM read access, for the orchestrator. The Redis address and ElasticSearch API key are loaded from SSM Parameter Store via [paramtag](https://github.com/DanBrown95/paramtag), and the orchestrator exits if they can't be loaded, even when `-r` is passed. `jobctl` needs only Redis.

```bash
# SSM parameters for the dev environment (both must exist, even when running with -r or -l)
aws ssm put-parameter --region us-east-1 --type SecureString --name /redis-job-orchestrator/dev/redis/address --value 'redis://localhost:6379'
aws ssm put-parameter --region us-east-1 --type SecureString --name /redis-job-orchestrator/dev/elasticsearch/apiKey --value 'unused'

# Redis
docker run -d --name redis -p 6379:6379 redis:7

# Build and run the orchestrator (from the repo root; config is read from ./config)
go build
AWS_REGION=us-east-1 ENV=dev ./redis-job-orchestrator -l

# In another terminal: register processes and start a job
go build ./cmd/jobctl
./jobctl process put -name Transcode -sequential=true video.transcode
./jobctl process put -name "Generate Thumbnails" -sequential=false thumbnail.generate
./jobctl submit -steps video.transcode,thumbnail.generate -payload '{"video.transcode":{"format":"h264"}}'
./jobctl status <job id>
```

Nothing picks up the steps until a worker for each process is running; see [Writing a process worker](#writing-a-process-worker).

`jobctl` connects to `redis://localhost:6379` with the prefix `redis-job-orchestrator:dev` unless told otherwise (`-redis`/`JOBCTL_REDIS`, `-prefix`/`JOBCTL_PREFIX`). Run `jobctl` with no arguments for every command and flag.

## Configuration

### SSM parameters

Loaded at startup; the orchestrator exits if either is missing. `<env>` is the `ENV` value. The list in `.terraform/main.tf` (`ssm_parameter_names`) must match the `ssm:` tags in `config/config.go`.

| Parameter | Description |
| --- | --- |
| `/redis-job-orchestrator/<env>/redis/address` | Redis URL (`redis://` or `rediss://`) |
| `/redis-job-orchestrator/<env>/elasticsearch/apiKey` | ElasticSearch API key |

### Environment variables

| Variable | Description |
| --- | --- |
| `ENV` | Environment to load appsettings and SSM parameters for [dev,qa,prod]. Defaults to `dev` |
| `CONSUMER_NAME` | This instance's name in the consumer group. Must be unique across instances. Defaults to `job_router_<unix nanos>` |
| `AWS_REGION`, `AWS_PROFILE`, ... | Standard AWS SDK settings for reaching SSM |

### Command-line flags

- `-r <host:port>`: Override the Redis address loaded from SSM. `redis://` is prepended automatically. For local testing only.
- `-l`: Log to stdout instead of ElasticSearch.

### appsettings

`config/appsettings.json` holds the defaults; `config/appsettings.<env>.json` is merged over it.

| Setting | Default | Description |
| --- | --- | --- |
| `Redis.StreamPrefix` | `redis-job-orchestrator:<env>` | Prefix for every Redis key and stream below |
| `Redis.ManagerStream` | `job_manager` | Stream this service consumes |
| `Redis.ConsumerGroup` | `job_consumer` | Consumer group on the manager stream (created on startup if missing) |
| `Redis.AbortedJobsKey` | `aborted_jobs` | Set of aborted job IDs |
| `Redis.ProcessCatalogKey` | `process_catalog` | Hash of process definitions |
| `MaxJobCount` | `50` | Max messages read per poll |
| `ReadBlockTimeoutSeconds` | `5` | How long each read blocks waiting for messages |
| `StuckJobMaxAgeMinutes` | `2` | How long a message can sit unacknowledged before another consumer reclaims it |
| `JobRecordTTLHours` | `720` (30 days) | How long a job record lives after its last change, and how far back the jobs index goes. `0` keeps records forever (turn on Redis persistence) |
| `ProcessCatalogRefreshSeconds` | `300` | How often the process catalog is reloaded |
| `ElasticSearch.Index` | `redis-job-orchestrator-<env>` | Index to write logs to |
| `ElasticSearch.CloudId` | none | Elastic Cloud ID. Logs go to stdout when empty or when the ElasticSearch client fails to start |

`jobctl` and the Go client assume the default key names; give them the same prefix (`-prefix`) and record TTL (`-ttl-hours`, `client.WithRecordTTL`) as the orchestrator.

## Redis keys

All keys are prefixed with `Redis.StreamPrefix` (e.g. `redis-job-orchestrator:dev`). Package `protocol` builds these names.

| Key | Type | Written by | Read by | Purpose |
| --- | --- | --- | --- | --- |
| `<prefix>:job_manager` | Stream | Producers, process workers | The orchestrator (consumer group `job_consumer`) | New jobs and completed-step results |
| `<prefix>:process:<process key>` (e.g. `<prefix>:process:video.transcode`) | Stream | The orchestrator | The process's worker | Work for a single process |
| `<prefix>:process_catalog` | Hash | `jobctl process`, the client, or `HSET` | The orchestrator, the client | Process definitions, one field per process key |
| `<prefix>:workflow_catalog` | Hash | `jobctl workflow`, the client, or `HSET` | The client | Saved workflows, one field per workflow key. The orchestrator never reads it |
| `<prefix>:job:<job_id>` | Hash | The client and the orchestrator | Anyone checking on a job | The job's record. Expires `JobRecordTTLHours` after its last change |
| `<prefix>:jobs` | Sorted set | The client and the orchestrator | The client (`List`) | Job IDs scored by creation time (Unix ms); entries older than `JobRecordTTLHours` are trimmed |
| `<prefix>:completed_steps:<job_id>` | Set | The orchestrator | The orchestrator | Step indexes completed so far, used to wait for a parallel group. Deleted when the job completes or fails |
| `<prefix>:aborted_jobs` | Set | `jobctl abort`, the client, or `SADD` | The orchestrator | Job IDs to stop; checked on every message |

Every stream message has a single field, `body`, containing the [job message](#job-message) as JSON.

## Process catalog

A process key identifies a process everywhere: in the catalog, in a job's `workflow` and `payload`, in the job record, and in its Redis stream name. Use something like `<service>.<task>` in lowercase snake_case (e.g. `video.transcode`), the same in every environment. The orchestrator treats a key as an opaque string and never parses it.

Each process is a field in `<prefix>:process_catalog` with a JSON value:

```bash
./jobctl process put -name Transcode -sequential=true -default-payload '{"format":"h264","bitrate":5000}' video.transcode
# or
redis-cli HSET redis-job-orchestrator:dev:process_catalog video.transcode '{"name":"Transcode","sequential":true,"default_payload":{"format":"h264","bitrate":5000}}'
```

- `sequential` (required): whether the process runs on its own (`true`) or alongside neighbouring parallel steps (`false`).
- `enabled` (optional, default `true`): disabled processes are still routed so jobs already in flight can finish, but `Submit` and reruns reject new jobs that use them (`jobctl process disable <key>`).
- `name` (optional): a readable name.
- `default_payload` (optional): the process's payload entry when a job doesn't override it (see [Payload merging](#payload-merging)).

`process put` replaces the whole entry; `process enable`/`disable` change only `enabled`.

An entry that isn't valid JSON or has no `sequential` is logged and ignored, so jobs that use it fail as an unknown process rather than routing wrongly. The orchestrator loads the catalog at startup, refreshes it every `ProcessCatalogRefreshSeconds`, and reloads it when it sees an unknown key, so a new process is picked up without a restart. Adding a process needs no code change or deploy of this service: add it to the catalog in each environment where its worker is deployed.

## Saved workflows

A saved workflow is a named list of steps, plus payload overrides for them, stored as a field in `<prefix>:workflow_catalog`:

```json
{"name":"Publish VOD","steps":["video.transcode","thumbnail.generate","metadata.extract","catalog.publish"],"payload":{"video.transcode":{"bitrate":8000},"thumbnail.generate":{"count":3}}}
```

Managed with `jobctl workflow list|show|put|delete`. Every step must be in the process catalog when the workflow is saved (disabled processes are allowed; submitting is refused until they're enabled), and each payload entry must be for one of its steps. A saved workflow stores only its overrides, never a copy of the defaults, so a change to a process's default payload reaches every saved workflow that uses it. Only clients read saved workflows: the job sent to the orchestrator is a plain list of steps and a payload, and the job's record notes which saved workflow it came from (`saved_workflow`).

## Payload merging

`Submit` (and `Prepare`, which does everything but the writes) builds each process's payload entry in three layers, each merged over the last with [JSON Merge Patch (RFC 7396)](https://www.rfc-editor.org/rfc/rfc7396):

1. the process's `default_payload` from the catalog
2. the saved workflow's entry, if the job uses one
3. the job's own entry

Rules:

- Objects merge member by member, recursively.
- Any other value (string, number, array) replaces what was there.
- `null` removes a member; a `null` entry for a whole process removes that process's payload.
- Members an override doesn't mention are kept byte for byte, so large numbers aren't rounded.
- A payload entry for a process that isn't a step in the workflow is rejected as a likely typo.
- The merged payload is what's saved in the job's record, so a rerun sends exactly what the original ran with.
- Defaults are applied by the client: jobs written straight to the manager stream get none.

## Job message

```json
{
  "job_id": "01JF7Z3Q8X4K2M5N6P7R8S9T0V",
  "workflow": ["video.transcode", "thumbnail.generate", "metadata.extract", "catalog.publish"],
  "payload": {
    "video.transcode": { "format": "h264" },
    "thumbnail.generate": { "count": 3 }
  },
  "last_completed_index": -1,
  "error": ""
}
```

- `job_id`: The job's ID. A message without one is logged and dropped. The client generates ULIDs; other producers are responsible for a unique ID, and reusing one mixes two jobs' records.
- `workflow`: An array of process keys in run order. Each position is a step.
- `payload`: Per-process input, keyed by process key. The orchestrator passes it through without decoding it, and every worker receives all of it.
- `last_completed_index`: Set to `-1` to start a job. On a process stream, it is the index of the step being run; workers send it back unchanged.
    1. If `last_completed_index` is `-1`, the workflow starts at the first step.
    2. If `last_completed_index` is `>= 0`, the next step in the sequence is dispatched.
    3. If `last_completed_index` is the last step in the workflow, the job is marked complete.
- `error`: Set by a process worker when its step fails. Fails the job.

The orchestrator re-marshals `protocol.Job` when it dispatches, so a top-level field that isn't on that struct is dropped before workers see it.

## Job records

`<prefix>:job:<job_id>` is a hash holding the job's record:

| Field | Description |
| --- | --- |
| `job` | The job as first submitted (JSON); what a rerun is built from |
| `status` | `created`, `processing`, `completed`, `failed` or `aborted` |
| `last_completed_index` | Progress through the workflow |
| `error` | Why the job failed |
| `created_utc`, `started_utc`, `updated_utc`, `completed_utc` | RFC 3339 timestamps |
| `step:<index>:process_key` | The step's process |
| `step:<index>:status` | `processing`, `completed` or `failed`; absent if the step was never dispatched |
| `step:<index>:error` | The worker's error, if the step failed |
| `step:<index>:started_utc`, `step:<index>:updated_utc` | RFC 3339 timestamps |
| `saved_workflow` | The saved workflow the job was built from, if any; kept on its reruns |
| `rerun_of`, `rerun_mode`, `rerun_steps` | On a rerun: the original job, `from_start` or `from_failed`, and each step's index in the original (JSON array) |
| `rerun:<job id>` | On a rerun's original: one field per rerun, valued with its creation time |

The client writes the record (status `created`) and index entry and queues the job in one transaction. For a job written straight to the stream, the orchestrator creates the record from its first message. Every write resets the record's TTL. Every change is also logged with a `jobID` field, for history beyond `JobRecordTTLHours`.

## Reruns

A rerun is a **new job** with its own ID and record, linked both ways to the original; the original's record doesn't change.

- **From failed** (`jobctl rerun <id>`, failed or aborted jobs) keeps the steps whose status isn't `completed`, in their original order. For example, `[a, b, c, d]` where `b` and `c` run in parallel, `a` and `b` completed, and `c` failed reruns as `[c, d]`. `rerun_steps` (`[2, 3]` here) maps the rerun's steps back to the original's.
- **From start** (`jobctl rerun -from start <id>`, any finished job) reruns the whole workflow.
- The workflow is checked against the catalog again, so a rerun that uses a process disabled since is rejected.
- The rerun sends the payload the original ran with. Default payloads and saved workflows that changed since are not merged in again.
- A step that finished after its job was aborted is still recorded as `processing`, so a rerun from failed runs it again. Workers should be safe to run twice.

## Aborts

`jobctl abort <job id>` (or `SADD <prefix>:aborted_jobs <job id>`) adds the job to the aborted set. The orchestrator checks it on every message: when the job's next message arrives, which is when its current step reports back, it marks the job `aborted` and stops routing it. The orchestrator stays the only writer of a running job's record, so `status` shows the old status until then. Only the first reply after an abort sets the status, and never over a job that already finished.

## Workflow routing

- **Sequential** processes run one at a time; the next step is dispatched when they complete.
- Consecutive **parallel** processes are dispatched together. The next step is dispatched only after every step in the parallel group has completed, tracked in `completed_steps`. Recording a step and checking its group happen in one Redis transaction, so when several orchestrator instances handle replies from the same group at the same moment, exactly one of them advances the job.
- A workflow containing a process key that isn't in the catalog fails.
- Every message is acknowledged whatever the outcome. A message that can't be used at all (no `body`, invalid JSON, no `job_id`) is logged and dropped; any other error fails the job.
- If no new messages arrive within `ReadBlockTimeoutSeconds`, the orchestrator claims up to 10 manager-stream messages that have been pending longer than `StuckJobMaxAgeMinutes` (e.g. from a crashed instance) and processes them.

## Writing a process worker

Workers can be written in any language; Go workers can use the `protocol` package for the message type and key names. A process worker must:

1. Read from `<prefix>:process:<its process key>` using its own consumer group.
2. Read its input from `payload["<its process key>"]`.
3. Do the work.
4. `XADD` the job back to `<prefix>:job_manager` with field `body` set to the job JSON, **leaving every field except `error` unchanged**. Set `error` if the work failed.
5. `XACK` the message on its own stream.

A worker should also reclaim messages a stopped instance of itself left pending (`XPENDING` + `XCLAIM`, or `XAUTOCLAIM`), the same way the orchestrator does. Steps can be delivered more than once (for example after a crash), so a worker should be safe to run twice.

## Code layout

| Path | What it is |
| --- | --- |
| `main.go`, `job_processor.go` | The orchestrator: the read loop, routing, stuck-message recovery |
| `protocol/` | What everything shares through Redis: the job message, key names, record fields, catalog and saved workflow entries |
| `client/` | Go client: submit, get, list, abort, rerun, payload merging, catalog and saved workflow management |
| `cmd/jobctl/` | CLI over the client |
| `internal/catalog/` | The orchestrator's cached copy of the process catalog |
| `repository/job/` | How the orchestrator writes job records |
| `config/` | appsettings and SSM loading |
| `.terraform/`, `.circleci/`, `taskDefinition.json`, `Dockerfile` | Infrastructure and deployment |

## Testing

```bash
go test ./...
```

The tests need no Redis or AWS. They run against [miniredis](https://github.com/alicebob/miniredis) and fake SSM, catalog and repository implementations:

- Unit tests for routing, the job repository, the catalog, the client, payload merging (including the RFC 7396 examples) and the CLI.
- `e2e_test.go` drives jobs from `client.Submit` through the real processor, catalog and repository with fake workers: parallel groups, failure and rerun from failed, aborts, saved workflows with defaults, and jobs from producers that don't use the client.
- `job_processor_race_test.go` sends the replies of a parallel group concurrently and checks exactly one advances the job.
- `config/config_test.go` loads the real appsettings files, so a setting whose JSON name doesn't match its struct tag fails.

## Deployment

CircleCI builds and tests every push, pushes an image to ECR, then deploys to ECS dev → qa → prod, each behind a manual approval in CircleCI. Prod only deploys from `master` or `hotfix*` branches. `taskDefinition.json` is rendered with `envsubst` at deploy time.

One-time setup:

1. Create an ECS cluster named `RedisJobOrchestrator` with EC2 container instances (the services use `bridge` networking, so not Fargate). To use other names, change `cluster_name_dev`/`cluster_name_prod` in `.terraform/variables.tf` and `ECS_CLUSTER` in `.circleci/config.yml` together.
2. Run `terraform init` and `terraform apply` in `.terraform/`. This creates the ECR repository, task role, ECS services (at `desired_count = 0`), log groups, and a `redis-job-orchestrator-devops` IAM user for CircleCI.
3. Create both SSM parameters for each environment (`dev`, `qa`, `prod`) in `us-east-1`.
4. Create an access key for the devops user and set these CircleCI project environment variables: `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, `AWS_REGION` (`us-east-1`), `AWS_ECR_ACCOUNT_URL` (`<account id>.dkr.ecr.us-east-1.amazonaws.com`) and `ACCOUNT_ID`.
5. After the first deploy, raise each service's desired count in ECS.

Redis holds both the queues and the job records, so run it with persistence (AOF, or a replicated ElastiCache cluster with backups). Without it, a restart loses queued jobs and every record.

## Known limitations

- Parallel groups are worked out from the current catalog each time a step finishes, not from the catalog the steps were dispatched with. Changing a process's `sequential` flag, or removing it from the catalog, while jobs that use it are in flight can make those jobs wait forever for a step that was never dispatched, or fail with an unknown process. Disable a process and let its jobs finish before changing or removing it.
- There is no automatic retry: a failed step fails the job. Use a rerun.
- If a parallel step reports back after another step in its group has already failed the job, its index is added to a new `completed_steps` set that nothing deletes. The set is small, but it never expires.
- Job IDs are never removed from `aborted_jobs`.
- `jobctl` and the client assume the default key names (`job_manager`, `aborted_jobs`, `process_catalog`, `workflow_catalog`); `protocol.Keys` supports others, but the CLI has no flags for them.
