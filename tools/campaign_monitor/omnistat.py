"""Read per-GPU samples from a job's user-mode Omnistat database and store them as `omnistat.sample` events.

A running job is queried over the network; a finished job is read from a private copy of its saved database."""

from __future__ import annotations

import contextlib
import json
import os
import shutil
import socket
import subprocess
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

from campaign_monitor.run_dir import TelemetryDirs

from campaign_monitor.run_dir import epoch

METRICS = {"util": "rocm_utilization_percentage", "power": "rocm_average_socket_power_watts", "mem": "rocm_vram_used_percentage", "temp": "rocm_temperature_celsius"}
HOST_METRICS = {"cpu": "100 * omnistat_host_cpu_aggregate_core_utilization / omnistat_host_cpu_num_logical_cores", "mem": "100 * (1 - omnistat_host_mem_available_bytes / omnistat_host_mem_total_bytes)"}


def fetch(vm, query, start, end, step, timeout=10):
    q = urllib.parse.urlencode({"query": query, "start": start, "end": end, "step": step})
    with urllib.request.urlopen(f"{vm}/api/v1/query_range?{q}", timeout=timeout) as r:
        return json.load(r)["data"]["result"]


def collect(vm, start, end, step):
    """{timestamp: {"gpus": {"node/card": {util, power, mem, temp}}, "hosts": {node: {cpu, mem}}}} for the range."""
    out = {}
    for group, metrics in (("gpus", METRICS), ("hosts", HOST_METRICS)):
        for key, query in metrics.items():
            for series in fetch(vm, query, start, end, step):
                m = series["metric"]
                host = (m.get("instance") or m.get("host") or "?").split(":")[0].split(".")[0]
                name = f"{host}/{m.get('card', '0')}" if group == "gpus" else host
                for ts, value in series["values"]:
                    cell = out.setdefault(float(ts), {"gpus": {}, "hosts": {}})[group].setdefault(name, {})
                    cell[key] = max(cell.get(key, 0.0), round(float(value), 1))
    return out


def processes(vm, start, end, step, top=8):
    """{command name: process-samples} of the job's longest-lived commands, from Omnistat's per-process I/O series."""
    seen = {}
    for series in fetch(vm, "count by (cmd) (omnistat_host_io_read_total_bytes)", start, end, step):
        cmd = series["metric"].get("cmd")
        if cmd:
            seen[cmd] = seen.get(cmd, 0) + int(sum(float(v) for _, v in series["values"]))
    return dict(sorted(seen.items(), key=lambda kv: -kv[1])[:top])


@contextlib.contextmanager
def serve_copy(db, binary, work=None, wait=30.0):
    """VictoriaMetrics on a copy of a saved database, so the job's own files are never written; yields its base URL."""
    tmp = Path(tempfile.mkdtemp(prefix="omnistat-import-", dir=work))
    proc = None
    try:
        shutil.copytree(db, tmp / "db", ignore=shutil.ignore_patterns("flock.lock", "cache"))
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        proc = subprocess.Popen([str(binary), f"-storageDataPath={tmp / 'db'}", f"-httpListenAddr=127.0.0.1:{port}", "-retentionPeriod=10y", "-memory.allowedPercent=5"],
                                stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        url, deadline = f"http://127.0.0.1:{port}", time.time() + wait
        while True:
            try:
                urllib.request.urlopen(f"{url}/health", timeout=2).close()
                break
            except OSError:
                if proc.poll() is not None or time.time() > deadline:
                    raise OSError(f"{binary} did not start on a copy of {db}") from None
                time.sleep(0.25)
        yield url
    finally:
        if proc is not None:
            proc.terminate()
            try:
                proc.wait(10)
            except subprocess.TimeoutExpired:
                proc.kill()
        shutil.rmtree(tmp, ignore_errors=True)


def victoria_binary(job_dir):
    """AI4S_VICTORIA_BINARY, else `victoria_binary` of the Omnistat config the job ran with; None when it is not executable here."""
    path = os.environ.get("AI4S_VICTORIA_BINARY")
    config = Path(job_dir) / "omnistat.config"
    if not path and config.exists():
        for line in config.read_text(errors="replace").splitlines():
            key, _, value = line.partition("=")
            if key.strip() == "victoria_binary":
                path = value.strip()
    return path if path and os.access(path, os.X_OK) else None


class OmnistatSampler(threading.Thread):
    """Follows the jobs that tools/hpc/telemetry.sh started Omnistat for; a job is sampled only while its database answers."""

    def __init__(self, run_dir, campaign, store, period=10.0, window=900.0):
        super().__init__(daemon=True)
        self.dirs, self.campaign, self.store, self.period, self.window = TelemetryDirs(run_dir), campaign, store, period, window
        self.state_file = store.root / campaign / "omnistat-offsets.json"
        self.last = json.loads(self.state_file.read_text()) if self.state_file.exists() else {}
        self.warned = set()

    def jobs(self, ended=False):
        """Omnistat `start` events of the jobs with no `end` yet; with `ended`, (start, end timestamp, job dir) of the finished ones."""
        out = []
        for path in self.dirs.glob("[0-9]*/events.jsonl"):
            start = end = None
            for line in path.read_text(errors="replace").splitlines():
                try:
                    e = json.loads(line)
                except ValueError:
                    continue
                if e.get("event") == "start" and e.get("source") == "omnistat":
                    start, end = e, None
                elif e.get("event") == "end" and start:
                    end = e.get("ts")
            if start and ended and end:
                out.append((start, epoch(end), path.parent))
            elif start and not ended and not end:
                out.append(start)
        return out

    def _store(self, jobid, job, samples):
        self.store.append([{"campaign": self.campaign, "ts": ts, "source": "omnistat", "kind": "omnistat.sample", "job": jobid,
                            "stage": job.get("stage_id"), "data": {k: v for k, v in samples[ts].items() if v or k == "gpus"}} for ts in sorted(samples)])
        self.last[jobid] = max(samples)

    def _save(self):
        self.state_file.parent.mkdir(parents=True, exist_ok=True)
        self.state_file.write_text(json.dumps(self.last))

    def _read_finished(self, job, end, db, binary, begin, step, work):
        with serve_copy(db, binary, work) as vm:
            return (collect(vm, begin, end, step) if end > begin else {}), processes(vm, epoch(job["ts"]), end, step)

    def import_finished(self, work=None, workers=4):
        """Each finished job once: the samples after the last one stored live, read from a copy of its saved database."""
        stored, todo = 0, []
        for job, end, job_dir in self.jobs(ended=True):
            jobid, step = str(job.get("slurm_jobid")), max(float(job.get("interval_s") or 10), 5.0)
            if self.last.get(f"done:{jobid}"):
                continue
            binary, db = victoria_binary(job_dir), job_dir / "omnistat-db"
            if not binary or not db.is_dir():
                if jobid not in self.warned:
                    self.warned.add(jobid)
                    print(f"omnistat samples for finished job {jobid}: " + ("no database" if binary else "no VictoriaMetrics binary (set AI4S_VICTORIA_BINARY)"), flush=True)
                continue
            todo.append((jobid, job, end, (job, end, db, binary, self.last.get(jobid, epoch(job["ts"]) - step) + step, step, work)))
        # Databases are read in parallel; the store and offsets are written from this thread only.
        with ThreadPoolExecutor(max(1, workers)) as pool:
            futures = {pool.submit(self._read_finished, *args): (jobid, job, end) for jobid, job, end, args in todo}
            for future in as_completed(futures):
                jobid, job, end = futures[future]
                try:
                    samples, cmds = future.result()
                except (OSError, ValueError, KeyError) as e:
                    if jobid not in self.warned:
                        self.warned.add(jobid)
                        print(f"omnistat samples for finished job {jobid}: {e}", flush=True)
                    continue
                if samples:
                    self._store(jobid, job, samples)
                    stored += len(samples)
                if cmds:
                    self.store.append([{"campaign": self.campaign, "ts": end, "source": "omnistat", "kind": "omnistat.processes", "job": jobid, "stage": job.get("stage_id"), "data": {"cmd": cmds}}])
                self.last[f"done:{jobid}"] = 1
                self._save()
        return stored

    def poll(self, now=None):
        now = time.time() if now is None else now
        stored = 0
        for job in self.jobs():
            jobid, step = str(job.get("slurm_jobid")), max(float(job.get("interval_s") or 10), 5.0)
            host = job.get("vm_host") or (job.get("hosts") or ["localhost"])[0]
            begin = max(self.last.get(jobid, epoch(job["ts"])) + step, now - self.window)
            end = now - float(job.get("push_s") or 300) - 2 * step  # each node pushes its cached samples once per push interval
            if end <= begin:
                continue
            try:
                samples = collect(f"http://{host}:{job.get('port', 9090)}", begin, end, step)
            except (OSError, ValueError, KeyError) as e:
                if jobid not in self.warned:
                    self.warned.add(jobid)
                    print(f"omnistat samples for job {jobid}: {e}", flush=True)
                continue
            if samples:
                self._store(jobid, job, samples)
                stored += len(samples)
        if stored:
            self._save()
        return stored

    def run(self):
        while True:
            try:
                self.poll()
                self.import_finished()
            except OSError as e:
                print(f"omnistat sampler: {e}", flush=True)
            time.sleep(self.period)
