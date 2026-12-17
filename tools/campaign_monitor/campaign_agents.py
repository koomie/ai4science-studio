"""Replay the campaign agents' own event log (tools/campaign_agents: <run_dir>/agents/events.jsonl and job-records.jsonl) as monitor events."""

from __future__ import annotations

import json
import threading
import time
from datetime import datetime
from pathlib import Path

from ai4s_agents import overview

FILES = {"events.jsonl": "campaign_agents.", "job-records.jsonl": "campaign_agents.job_record"}
OPERATIONS = {"operations_decision", "supervisor_action", "supervisor_repair", "env_check", "campaign_reset"}
MAX_TEXT = 2000


def convert(e, prefix):
    """One line of the agents' log as (ts, source, kind, job, stage, data)."""
    kind = e.get("kind") or ""
    if prefix.endswith("."):
        source = e.get("agent") or e.get("role") or "llm" if kind == "llm_call" else "operations" if kind in OPERATIONS else "coordinator"
        kind = prefix + kind
    else:
        source, kind = "coordinator", prefix
    jobs = e.get("job_ids") or []
    data = {k: (v[:MAX_TEXT] if isinstance(v, str) else v) for k, v in e.items() if k not in ("at", "kind", "stage")}
    return datetime.fromisoformat(e["at"]).timestamp(), str(source), kind, str(jobs[0]) if jobs else None, e.get("stage"), data


class CampaignAgentsImporter(threading.Thread):
    """Follows the two files; each line is imported once, also across monitor restarts."""

    def __init__(self, run_dir, campaign, store, period=2.0, campaign_yaml=None):
        super().__init__(daemon=True)
        self.root, self.campaign, self.store, self.period, self.campaign_yaml = Path(run_dir) / "agents", campaign, store, period, campaign_yaml
        self.state_file = store.root / campaign / "campaign-agents-offsets.json"
        self.offsets = json.loads(self.state_file.read_text()) if self.state_file.exists() else {}

    def poll(self):
        batch = []
        for name, prefix in FILES.items():
            path = self.root / name
            if not path.is_file():
                continue
            if self.offsets.get(name, 0) > path.stat().st_size:
                self.offsets[name] = 0  # the file was rewritten shorter: read it again from the start
            with open(path, "rb") as fh:
                fh.seek(self.offsets.get(name, 0))
                chunk = fh.read()
            done = chunk.rfind(b"\n") + 1
            self.offsets[name] = self.offsets.get(name, 0) + done
            for line in chunk[:done].decode("utf-8", "replace").splitlines():
                try:
                    ts, source, kind, job, stage, data = convert(json.loads(line), prefix)
                except (ValueError, KeyError, TypeError, AttributeError):
                    continue
                batch.append({"campaign": self.campaign, "ts": ts, "source": source, "kind": kind, "job": job, "stage": stage, "data": data})
        if batch and self.campaign_yaml and not self.offsets.get("stage_graph"):
            # Studio's stage graph for this campaign, stored once at the time of the first log line.
            ov = overview.build(Path(self.campaign_yaml), jobs=[], run_dir=self.root.parent)
            graph = {"stages": [{"id": s["id"], "where": s["where"]} for s in ov["stages"]], "edges": [list(e) for e in ov["edges"]]}
            batch.insert(0, {"campaign": self.campaign, "ts": min(e["ts"] for e in batch), "source": "coordinator", "kind": "campaign_agents.stage_graph", "job": None, "stage": None, "data": graph})
            self.offsets["stage_graph"] = 1
        for i in range(0, len(batch), 500):
            self.store.append(batch[i:i + 500])
        if batch:
            self.state_file.parent.mkdir(parents=True, exist_ok=True)
            self.state_file.write_text(json.dumps(self.offsets))
        return len(batch)

    def run(self):
        while True:
            try:
                self.poll()
            except OSError as e:
                print(f"campaign agents import: {e}", flush=True)
            time.sleep(self.period)
