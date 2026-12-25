# Operating a research batch

The operational unit is a **versioned batch job**, not a notebook session. A successful job must verify its inputs and saved model, pass a declared quality policy, produce valid predictions, and leave a traceable delivery receipt. A failed job must identify the failed stage and permit safe recovery without silently repeating completed computation.

The [real saved-model drill](batch-verification.json) uses the authorized Iceberg checkpoint and all 8,424 official test observations. It demonstrates orchestration of existing scientific artifacts; it does not claim the original training experiment was scheduled through Prefect.

## Why these stages have separate success states

The controlled drill first completes a valid model evaluation, then deliberately makes a downstream dependency unavailable. The scientific result survives while delivery remains blocked. Repairing that dependency should not create a new fitted model or a new evaluation population.

The recovered flow therefore reuses the verified evaluation and performs prediction and delivery once, preserving all 8,424 expected IDs and checking model bytes after retrieval. A second run deliberately rejects the evaluation at a quality threshold. Its operational meaning is different: the candidate fails policy, while the evaluation remains useful evidence. The runner records both outcomes without converting them into an undifferentiated “job failed.”

This is the design rationale for stage receipts, explicit retry scope and separate quality/readiness checks. The [receipt](batch-verification.json) binds that reasoning to observed states in an isolated saved-model fault drill. It does not establish operation of a live prediction service.

## Run and observe

[`src/mlops_platform/batch.py`](../src/mlops_platform/batch.py) executes a client-supplied JSON stage declaration through Prefect. `project_id` is a validated identifier, not a catalog lookup or authorization grant. `flow_name` belongs to the client; if omitted it defaults to the project ID. Existing clients can supply their existing flow name explicitly. Each container stage has an immutable image, argument vector, read-only data mount, bounded CPU/memory, deadline and uniquely named container. On timeout or interruption the runner tries to remove only that stage's container. The host runner needs Docker privileges; server containers do not receive its socket.

Use lists of non-empty strings for `input_files`, `outputs` and `command`. Put each argument in its own string, even if it contains spaces. Links may point to regular files within the same data or output directory.

CPU and memory limits apply per run. The container has no extra swap allowance. Runs in different output directories share no host-wide limit. Run one large batch at a time on each host.

Each container attempt gets the full `timeout_seconds`. Allow up to `(retries + 1) × (timeout_seconds + 30 s) + retries × 1 s` for commands, removal and retry delays, plus hashing. If removal fails, checking whether the container is gone can take another 30 seconds per attempt.

```bash
# Supply the approved Prefect URL/auth and, if needed, MLflow client environment.
uv run python scripts/run_batch.py \
  --config /absolute/path/to/batch.json \
  --data /absolute/path/to/input-data \
  --output /absolute/path/to/batch-output
```

[The Iceberg declaration](../examples/iceberg-saved-model-batch.json) is a complete example. Copy a verified completed run into `<output>/model` first, and replace the image digest and client network with the approved local values. The fault-drill command below prepares its own copy and resolves the image digest automatically.

The runner requires an explicitly configured Prefect API and disables ephemeral-server fallback. Runtime credentials stay in the operator environment; only their variable names reach Docker arguments. Data and output directories must be separate and must not contain each other.

Use `none` or an approved Docker network name. Names must start with an ASCII letter or digit. Later characters may also include dots, underscores and hyphens. The runner rejects `host` and `container:<id>`.

The runner reserves the stage names `manifest`, `status` and `incident`. Keep output and gate paths outside `.batch-ops/`. Each stage container sees an empty temporary filesystem at `/outputs/.batch-ops`, even when the output mount is read-only.

The private `.batch-ops/` directory on the host holds these files.

| Artifact | Operator use |
|---|---|
| `manifest.json` | Original configuration, exact image and input-file hashes |
| `<stage>.json` | Container name where applicable, attempt, state, duration, log size in bytes, output hashes and flow-run ID |
| `<stage>-attempt-<n>.log` | Private stdout and stderr for each container attempt. Logs have no size cap. |
| `events.jsonl` | Stage starts, failures, completions, reuse and cleanup warnings |
| `status.json` | Latest workflow state and Prefect run ID |
| `incident.json` | Latest failure and the first run that resolved it |
| `incident-<flow-run-id>.json` | Earlier incident saved when the next failure occurred |

These files are operator diagnostics, not public data artifacts. Logs can contain model/library messages; inspect them before sharing. They are not shipped with portfolio releases.

## Gates, retry and recovery

Each gate check needs a file `path`, a `metric` name and at least one finite numeric threshold (`min` or `max`). Gates reject `timeout_seconds`. A gate records observed values and fails if its files change during evaluation. Nonfinite values and rejected thresholds fail the task and block downstream candidate-publication stages. This is an explicit research acceptance policy; its threshold is not evidence of generalization or production suitability. Rejected experiments can still be retained for analysis; candidate delivery is the gated action.

The runner never automatically retries model fitting or candidate publication. Use a boolean for `read_only`. Other read-only stages may request one or two retries. Publishing stages must declare outputs and cannot request retries. Before publication the runner verifies all earlier artifact hashes. A local read-only mount is a guardrail, not proof that an arbitrary command has no remote side effects; the declaration requires operator review. Current project tracking commands are not declared read-only. Their explicit import recovery is documented in the solution repositories.

Before any stage starts on a rerun, the runner checks Docker for containers recorded in unfinished or failed attempts. It also checks completed attempts with a `container_cleanup_failed` warning. This event names the container and leaves the command result unchanged. If Docker still lists the container or the check fails, the runner stops. Inspect the named container and let it finish or stop it safely. The rerun never kills it.

If a `publishes_candidate` receipt says `running` or `failed`, check the tracker first. The candidate may already exist. Only if another attempt is safe, add `--confirm-republish publish-candidate` to the command above, using the exact stage name. Repeat the option for each uncertain publication. Confirmation leaves the frozen configuration unchanged.

Publishing commands receive `MLOPS_PUBLICATION_KEY`. Clients can use it to detect duplicates. The key hashes the resolved output directory, original manifest and original stage declaration. It stays the same on retry and changes in a new output directory.

Stop the previous producer, repair the fault and rerun against the same output directory. You can change container deadlines on resume. Any other configuration change, including an image or command change, needs a new output directory. Changed inputs or completed artifacts also need a new directory.

The runner hashes inputs at startup and before each container starts. It reuses completed stages when their declared artifact hashes still match. Stages without artifacts, such as readiness checks, run again.

Inspect partial training output before resuming an interrupted run. The runner restarts the stage. It does not restore model checkpoints. A local lock prevents concurrent runners from using the same output directory on one host.

## Reproduce the fault drill

The following command creates a uniquely named temporary reference stack, runs the real saved-model batch and removes that test deployment and its volumes. It requires a completed modern Iceberg run, authorized raw inputs and the locally built Iceberg image. It does not touch the adopted shared tracker or separately managed production Prefect.

```bash
uv run python scripts/verify_saved_model_batch.py \
  --data /absolute/path/to/iceberg-data \
  --model /absolute/path/to/completed-iceberg-run \
  --image iceberg-lab:0.1 \
  --receipt .local/batch-verification.json
```

The drill attempts teardown on failure, SIGTERM or SIGHUP. It writes the receipt only after it removes the dependency container and the test stack. It then deletes both model copies and the downloaded checkpoint. If verification or teardown fails, the copies stay in the test project's receipts directory for diagnosis.

The drill checks four paths:

1. **Dependency failure:** model verification and evaluation complete; an unavailable read-only dependency exhausts its bounded retries. Prediction and publication do not execute.
2. **Recovery:** the dependency is repaired but returns one controlled HTTP 503. A bounded retry succeeds; the original model evaluation is reused without recomputation. Full test prediction and MLflow delivery complete, and downloaded model bytes match the checkpoint hash.
3. **Idempotent reexecution:** scientific/delivery stages with unchanged artifacts are reused; the dependency readiness check runs again.
4. **Quality rejection:** a separate run uses an intentionally rejecting threshold. Its observed metric is recorded, and neither predictions nor candidate publication is produced.

The resulting aggregate receipt includes actual Prefect flow/task states, image/model/input hashes, evaluation metrics and artifact-readback evidence. It excludes rows, secrets and stdout logs. CI additionally exercises mutation rejection, quality-gate blocking, deadline cleanup, owner-visible incidents and forbidden training retries using controlled tests.

## What this demonstrates

This is evidence of observable, gated and recoverable batch operation around a research model. It does not demonstrate a production prediction service, live model-quality monitoring, automated drift-triggered retraining, external alert delivery, availability guarantees or tested backup restoration. Those require an actual deployment/data lifecycle and explicit service ownership; adding tool names would not establish them.
