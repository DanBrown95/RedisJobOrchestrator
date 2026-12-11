# redis-job-orchestrator

A Go service that runs multi-step jobs across separate worker services, using Redis Streams as the only infrastructure. You describe a job as a list of steps, such as *fetch the video, then transcode it and generate thumbnails at the same time, then publish it*, and the orchestrator moves it from worker to worker, waits for parallel steps to finish, and keeps a record of every step. Failed jobs can be rerun from the step that failed, and running jobs can be aborted.

It's the routing layer only. It does no work itself, and it doesn't care what started a job: the included CLI and Go client, another service, or a plain `XADD`.

## What it does

- **Runs workflows of independent workers.** Each step is a *process*, served by its own worker service that reads from its own Redis stream. Workers can be written in any language and scaled separately.
- **Runs steps in sequence or in parallel.** Consecutive parallel steps are dispatched together, and the job moves on only when all of them have finished.
- **Keeps a record of every job**: its status, each step's status, errors and timestamps. That's enough to back a CI-style pipelines page.
- **Reruns** a finished job from the start, or only the steps that didn't complete, as a new job linked to the original.
- **Aborts** running jobs.
- **Builds payloads from layered defaults.** Each process can have a default payload, workflows can be saved by name with their own overrides, and each job can override both.
- **Adds processes without a deploy.** A process is a catalog entry in Redis, so a new worker needs no change to the orchestrator.
- **Scales out and recovers.** Several orchestrator instances can share the work, and messages left behind by a crashed instance are picked up by another.

## How it works

```mermaid
flowchart LR
    C["jobctl / Go client /<br/>any producer"] -- "new job" --> M[("job_manager<br/>stream")]
    M --> O["orchestrator<br/>(1 or more instances)"]
    O -- "next step(s)" --> P1[("process:video.transcode")]
    O -- "next step(s)" --> P2[("process:thumbnail.generate")]
    P1 --> W1["transcode worker"]
    P2 --> W2["thumbnail worker"]
    W1 -- "step result" --> M
    W2 -- "step result" --> M
    O -. "status, steps, errors" .-> R[("job records")]
```

1. A job is added to the **manager stream**. The orchestrator instances read it as members of one consumer group, so each message goes to just one of them.
2. The orchestrator looks up the next step's process in the **process catalog** and adds the job to that process's stream. If the next steps are parallel, it adds the job to each of their streams at once.
3. A **worker** reads the job, does its work, and sends the job back to the manager stream, with an error if the step failed.
4. The orchestrator records the result. Once a step, or a whole parallel group, has finished, it dispatches whatever comes next. A failed step fails the job, and when the last step finishes, the job is complete.

For a workflow of `ingest.fetch` → (`video.transcode` ‖ `thumbnail.generate`) → `catalog.publish`:

```text
ingest.fetch        ████
video.transcode         ████████████
thumbnail.generate      ██████
catalog.publish                     ████
                        ↑ transcode and thumbnails dispatched together
                                    ↑ publish waits for both
```

Every job has a record in Redis, kept for 30 days by default. The orchestrator's structured logs keep the history after that.

## Using it

`jobctl` is a small CLI over the Go client. Register the processes your workers serve:

```bash
jobctl process put -name Fetch       -sequential=true  ingest.fetch
jobctl process put -name Transcode   -sequential=false -default-payload '{"format":"h264","bitrate":5000}' video.transcode
jobctl process put -name Thumbnails  -sequential=false thumbnail.generate
jobctl process put -name Publish     -sequential=true  catalog.publish
```

Start a job, either from a list of steps or from a saved workflow:

```bash
jobctl submit -steps ingest.fetch,video.transcode,thumbnail.generate,catalog.publish \
  -payload '{"ingest.fetch":{"url":"s3://media/in/episode-12.mov"}}'

jobctl workflow put -name "Publish VOD" -steps ingest.fetch,video.transcode,thumbnail.generate,catalog.publish \
  -payload '{"video.transcode":{"bitrate":8000},"thumbnail.generate":{"count":3}}' vod.publish
jobctl submit -workflow vod.publish -payload '{"ingest.fetch":{"url":"s3://media/in/episode-12.mov"}}'
```

Follow it, and rerun it if it fails:

```text
$ jobctl status 01M9K5TBN5C256SMY2PAMPF4TY
Job       01M9K5TBN5C256SMY2PAMPF4TY
Status    failed
Error     step 2 (thumbnail.generate) failed: source frame unreadable
Created   2026-12-11T18:28:32Z
Started   2026-12-11T18:28:32Z
Finished  2026-12-11T18:28:32Z (62ms)

STEP  PROCESS             STATUS     ERROR
0     ingest.fetch        completed
1     video.transcode     completed
2     thumbnail.generate  failed     source frame unreadable
3     catalog.publish     -

$ jobctl rerun 01M9K5TBN5C256SMY2PAMPF4TY        # only thumbnail.generate and catalog.publish
01M9K62SQ5TCFJB2VJ5DX7JNVY
```

The other commands are `jobctl list`, `jobctl abort <id>`, `jobctl rerun -from start <id>`, and `jobctl process|workflow list`. From Go, the same operations are on `client.Client`:

```go
c := client.New(rdb, protocol.Keys{Prefix: "redis-job-orchestrator:dev"})
id, err := c.Submit(ctx, client.SubmitRequest{
  SavedWorkflow: "vod.publish",
  Payload:       map[string]json.RawMessage{"ingest.fetch": json.RawMessage(`{"url":"s3://media/in/episode-12.mov"}`)},
})
```

Any other producer can start a job by adding the [job message](#payloads) to the manager stream, with `last_completed_index` set to `-1`.

## Payloads

Every message on every stream carries the whole job:

```json
{
  "job_id": "01JF7Z3Q8X4K2M5N6P7R8S9T0V",
  "workflow": ["ingest.fetch", "video.transcode", "thumbnail.generate", "catalog.publish"],
  "payload": {
    "ingest.fetch":       { "url": "s3://media/in/episode-12.mov" },
    "video.transcode":    { "format": "h264", "bitrate": 8000 },
    "thumbnail.generate": { "count": 3 }
  },
  "last_completed_index": -1,
  "error": ""
}
```

| Field | Meaning |
| --- | --- |
| `job_id` | The job's ID. The client generates a [ULID](https://github.com/ulid/spec) |
| `workflow` | Process keys in run order; each position is a step |
| `payload` | Each process's input, keyed by process key. The orchestrator passes it through untouched |
| `last_completed_index` | `-1` to start a job. The orchestrator uses it to track progress; workers send it back unchanged |
| `error` | Set by a worker when its step fails, which fails the job |

A worker reads its own entry, `payload["video.transcode"]` for example, does its work, and sends the job back with only `error` changed.

### Defaults and overrides

When the client builds a job, each process's entry is assembled in three layers, each merged over the last with [JSON Merge Patch](https://www.rfc-editor.org/rfc/rfc7396). Objects merge field by field, other values replace what was there, and `null` removes a field. With the processes and saved workflow above:

| Layer | `video.transcode` entry |
| --- | --- |
| Process default | `{"format":"h264","bitrate":5000}` |
| Saved workflow `vod.publish` | `{"bitrate":8000}` |
| This job (`-payload '{"video.transcode":{"format":"hevc"}}'`) | `{"format":"hevc"}` |
| **Sent to the worker** | `{"format":"hevc","bitrate":8000}` |

`jobctl submit -dry-run` prints the merged job without sending it. The merged payload is saved with the job, so a rerun sends exactly what the original ran with.

## Built with

Go · Redis Streams ([go-redis](https://github.com/redis/go-redis)) · zerolog and ElasticSearch for logs · AWS SSM Parameter Store for secrets, via [paramtag](https://github.com/DanBrown95/paramtag) · Docker, CircleCI, Amazon ECR and ECS · Terraform

The tests run without Redis or AWS, against [miniredis](https://github.com/alicebob/miniredis). They include end-to-end tests from submission through fake workers, and a concurrency test for parallel steps whose replies are handled by different instances at once.

## More detail

[TECHNICAL.md](TECHNICAL.md) covers running it locally, configuration, the Redis key layout, job record fields, the exact routing and rerun rules, the worker contract, deployment and known limitations.

## About this project

This project is a stripped down variation of a work piece I planned and built by hand. The original version was managed via a SPA frontend and triggered via a gRPC service with tracking stored in mssql. Turning it into this standalone version free of work specifications was done with AI including creating the localized protocol and client packages, the jobctl CLI, the end-to-end and concurrency tests, and a refactoring of the documentation.

## License

[MIT](LICENSE)
