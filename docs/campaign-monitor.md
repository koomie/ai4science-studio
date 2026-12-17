# Campaign monitor

One place every agent of a campaign reports to: an append-only event log, an HTTP API, and a single-file dashboard that replays the log.
Research and engineering use only. It never submits or cancels a job and never edits a science input. It writes under its own `--root`
and, when given `--run-dir`, that run dir's `agents.jsonl` (the writer [`agent-overview.md`](agent-overview.md) leaves open).

```bash
tools/hpc/campaign_monitor.sh --root "$RUN/monitor" --host 0.0.0.0 --port 8900 \
  --run-dir "$RUN" --campaign w-alloy-lux --campaign-yaml campaigns/w-alloy-lux/campaign.yaml
AI4S_MONITOR_URL=http://<monitor-host>:8900 tools/hpc/campaign_launch.sh campaigns/w-alloy-lux/campaign.yaml --stage active_learning
```

The default bind address is loopback; compute nodes can post only when `--host` names a reachable address. Set `--token` (or
`AI4S_MONITOR_TOKEN`) to require `X-Campaign-Token` on POST. Reads are not authenticated: do not expose the port beyond the site.

## Who reports

| Source | How | Events |
|---|---|---|
| Engine (matsim-agents) | `campaign_launch.sh` turns `AI4S_MONITOR_URL` into `MATSIM_MONITOR_URL`, `MATSIM_MONITOR_CAMPAIGN` (default: the campaign directory name), `MATSIM_MONITOR_STAGE` and `MATSIM_MONITOR_TOKEN`. Needs an engine pin that has `core/monitor.py`; older pins ignore the variables. | `run.state`, `agent.step.start/end`, `agent.reasoning`, `workflow.phase.start/end` |
| `tools/hpc/telemetry.sh` files | `--run-dir`: the monitor follows `telemetry/<jobid>/{events,heartbeat}.jsonl`, in the run dir itself and in run dirs nested up to four levels below it (one per hypothesis branch, `hypotheses/<cycle>/<branch>/run`) | `job.start`, `job.end`, `job.mark`, `job.heartbeat`, step markers as phases, `omnistat.status` (from the helper's `verify` event: nodes with GPU data and with labels, against the job's node count) |
| Stage jobs | With `AI4S_TELEMETRY=omnistat`, `campaign_launch.sh` and the active-learning fan-out submit each stage job inside `tools/hpc/telemetry_job.sh`, which calls `telemetry.sh` start and stop around the job script. Files go to `<output dir>/telemetry/<jobid>/` unless `AI4S_TELEMETRY_ROOT` is set, so one `--run-dir` covers every job of the campaign. The launcher takes the setting from `telemetry.default` in `sites/lux.yaml` or the campaign, or from a stage's `telemetry: {omnistat: true|false, reason: ...}`; an `AI4S_TELEMETRY` set by the caller overrides it. `campaigns/w-alloy-lux` sets `telemetry.default: omnistat`; the site default stays `none`. Starting Omnistat costs a job about 15 s and its first data arrives after one push interval, so opt out stages whose jobs run a minute or less | Same as the row above, for every stage job |
| Omnistat | `--run-dir`: while a job that started Omnistat through `telemetry.sh` is running, the monitor queries that job's user-mode database (`vm_host` and `port` of the `start` event) every 10 s, staying one push interval (`AI4S_TELEMETRY_PUSH_S`, default 60 s) behind so that every node's samples have arrived. The monitor must be able to reach that port; a job whose database does not answer is skipped with one log line. Once a job has ended, the monitor reads the rest of its samples (or all of them, when it was not running during the job) from the saved `telemetry/<job id>/omnistat-db`: it serves a temporary copy with the VictoriaMetrics binary named in the job's `omnistat.config` (or `AI4S_VICTORIA_BINARY`) on a loopback port, so the saved database is never written. This needs a host where that binary runs, such as a Lux login node. | `omnistat.sample`: per GPU (`node/card`) utilization, power, memory used (%) and temperature, and per node host CPU utilization and memory used (%); for a finished job also `omnistat.processes`: its longest-lived command names |
| Campaign agents (`tools/campaign_agents`) | `--run-dir`: the monitor follows `agents/events.jsonl` and `agents/job-records.jsonl` | `campaign_agents.<kind>` for each line (LLM calls, decisions, job submissions and results) and `campaign_agents.job_record`; text fields are cut at 2000 characters. With `--campaign-yaml`, also one `campaign_agents.stage_graph` (stage ids, where each runs, and the edges), which the Campaign page draws below the stage table with the number of branches done per stage |
| Agent overview | `--campaign-yaml`: the monitor runs `ai4s_agents.overview` every 30 s (add `--no-slurm` to skip `squeue`/`sacct`) | `studio.overview`: stage graph, node-hours, and per stage the number of `outcome.json` files and how many say `converged` |

Event shape: [`schemas/campaign-event.schema.json`](../schemas/campaign-event.schema.json). `kind` is open; the dashboard ignores kinds
it does not know. `agent.reasoning` carries the first 2000 characters of an LLM reply; energies and other physics values are not sent.

## agents.jsonl

With `--run-dir` the monitor writes `<run-dir>/agents.jsonl` (`ai4s-agent-event/1`) for the agents it sees in events. These lines have `origin: observed`;
the agent overview lists them next to the declared agents (`dft-watch`, `node-hour-watch`) and the Slurm stage-job rows, and they are never counted
in node-hours. An observed line whose `agent_id` equals a declared or stage-job row only adds live state to it. Placement: `infra/<node>` agents and agents
that post from a Slurm job are `lux_compute`; `job: local` is `login`; an event's `where` (envelope or `data`) overrides. The monitor agent itself is
`lux_compute` inside a Slurm allocation and `login` otherwise; set `AI4S_MONITOR_WHERE` (`login|lux_compute|lux_k8s`) and `AI4S_MONITOR_HOST` to override.

## API

| Call | Result |
|---|---|
| `POST /api/events` (one event or a list) | `{"ok": true, "stored": N, "refused": [reasons]}`; malformed events are refused one by one |
| `GET /api/events?campaign=NAME&after=SEQ` | up to 5000 events after position `SEQ` |
| `GET /api/campaigns` | name, event count, first and last time per campaign |
| `GET /` | the dashboard (`?campaign=NAME&view=campaign|job|hardware&t=SECONDS`) |

## Dashboard

A campaign that spans several Slurm jobs, one after another or at the same time, gets a job chooser next to the title (`&job=ID`, or
`&job=all` for the jobs together); the Campaign page always covers the whole campaign.

With Omnistat samples and no scheduler reports, the Job page shows the job's nodes and GPUs colored by measured utilization, and the
Hardware page shows the per-GPU traces and GPU-hours by workflow phase.

When jobs have their own Omnistat samples, an Omnistat page replaces the Hardware tab: a sortable job list (application, duration,
GPU and host CPU utilization and maximum memory) and, for the selected job, plots and heatmaps of its GPUs and nodes.

## View a finished run

The monitor does not have to run during the campaign: started later with `--run-dir`, it imports everything the run left behind.
It needs Python with PyYAML and jsonschema (`AI4S_PYTHON` names the interpreter, default `python3`) and a checkout of this repository.

On the login node, with the run dir in place:

```bash
tools/hpc/campaign_monitor.sh --root "$HOME/monitor-events" --port 8900 --no-slurm --run-dir "$RUN" --campaign my-run
ssh -N -L 8900:127.0.0.1:8900 <login node>    # on your own machine
```

Then open `http://127.0.0.1:8900/?campaign=my-run`. The campaign name is free; it is the name the run gets in the dashboard.
The monitor writes `agents.jsonl` into the run dir, so point it at a copy when the run dir is not yours to write to.

On your own machine, from a copy: the monitor reads only `agents/events.jsonl`, `agents/job-records.jsonl` and the `telemetry/` dirs of the run dir.

```bash
rsync -am --exclude='cache/' --include='*/' --include='agents/*.jsonl' --include='telemetry/***' --exclude='*' <login node>:"$RUN"/ run-copy/
tools/hpc/campaign_monitor.sh --root monitor-events --port 8900 --no-slurm --run-dir run-copy --campaign my-run
```

Omnistat samples of finished jobs are read with the VictoriaMetrics binary, which exists on the cluster and usually not on a laptop.
Without it the monitor logs `no VictoriaMetrics binary (set AI4S_VICTORIA_BINARY)` and the Hardware page stays empty. Either set
`AI4S_VICTORIA_BINARY` to a local binary of the same version, or run the monitor once on the login node and copy its `--root`:
the imported events, Omnistat samples included, are stored there, and a monitor started with only that `--root` serves them.

```bash
rsync -a <login node>:monitor-events/ monitor-events/
tools/hpc/campaign_monitor.sh --root monitor-events --port 8900
```

An import is incremental and kept in `--root`: restarting the monitor on the same root and run dir adds only what is new.

## Not in this version

Nothing in Studio reports which task runs on which GPU, so resource pools, task counts and per-GPU benchmark results are not shown
(that is the scheduler and health-test work). Forwarding to a second monitor off the cluster is also not included.
