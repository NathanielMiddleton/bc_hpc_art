"""Collect Slurm utilization into one JSON snapshot for the HPC Art frontend.

Standard library only, so it runs on a bare compute node. Three sources:
  sinfo  -> node states, per-partition capacity
  squeue -> running and pending jobs (queue pressure)
  sacct  -> recently finished jobs with CPU/memory efficiency, hourly history

Run `python3 collector.py --mock` to get a synthetic snapshot without Slurm.
"""

import json
import math
import os
import random
import re
import shutil
import subprocess
import sys
import time
from collections import defaultdict

STATE_COLOURS = ("allocated", "mixed", "idle", "drain", "down", "other")


# ----------------------------------------------------------------- helpers

COMMANDS = []   # what was actually run for the current snapshot: argv, row count, exit code, seconds


def shell_quote(argv):
    import shlex
    return " ".join(shlex.quote(a) for a in argv)


def run(cmd, timeout=60):
    """Run a command, return stdout lines (empty list on any failure). Records the call in COMMANDS."""
    t0 = time.time()
    rec = {"argv": cmd, "command": shell_quote(cmd), "rows": 0, "rc": None, "seconds": None, "error": None}
    COMMANDS.append(rec)
    try:
        out = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
    except (OSError, subprocess.TimeoutExpired) as exc:
        sys.stderr.write(f"[collector] {cmd[0]} failed: {exc}\n")
        rec["error"] = str(exc); rec["seconds"] = round(time.time() - t0, 2)
        return []
    rec["rc"] = out.returncode; rec["seconds"] = round(time.time() - t0, 2)
    if out.returncode != 0:
        sys.stderr.write(f"[collector] {cmd[0]} rc={out.returncode}: {out.stderr.strip()[:300]}\n")
        rec["error"] = out.stderr.strip()[:300]
    lines = [ln for ln in out.stdout.splitlines() if ln.strip()]
    rec["rows"] = len(lines)
    return lines


def parse_duration(s):
    """Slurm durations: [DD-]HH:MM:SS[.frac], MM:SS[.frac], or seconds. Returns seconds."""
    if not s or s in ("UNLIMITED", "N/A", "INVALID", "Unknown", "None"):
        return None
    days = 0
    if "-" in s:
        d, s = s.split("-", 1)
        days = int(d)
    parts = s.split(":")
    try:
        parts = [float(p) for p in parts]
    except ValueError:
        return None
    if len(parts) == 3:
        h, m, sec = parts
    elif len(parts) == 2:
        h, (m, sec) = 0, parts
    elif len(parts) == 1:
        h, m, sec = 0, 0, parts[0]
    else:
        return None
    return int(days * 86400 + h * 3600 + m * 60 + sec)


_MEM_UNITS = {"K": 1 / 1024, "M": 1, "G": 1024, "T": 1024 * 1024, "P": 1024 ** 3}


def parse_mem_mb(s, cpus=1, nodes=1):
    """ReqMem / MaxRSS strings -> megabytes. Handles 16G, 4000M, 2Gc (per core), 8Gn (per node)."""
    if not s or s in ("0", "?", "N/A", ""):
        return None
    m = re.match(r"^\s*([\d.]+)\s*([KMGTP]?)([cn]?)\s*$", s)
    if not m:
        return None
    val, unit, per = m.groups()
    mb = float(val) * _MEM_UNITS.get(unit or "M", 1)
    if per == "c":
        mb *= max(cpus or 1, 1)
    elif per == "n":
        mb *= max(nodes or 1, 1)
    return mb


def parse_slurm_time(s):
    """2026-10-28T09:15:00 -> epoch seconds, or None."""
    if not s or s in ("N/A", "Unknown", "None", "NONE"):
        return None
    try:
        return int(time.mktime(time.strptime(s, "%Y-%m-%dT%H:%M:%S")))
    except ValueError:
        return None


def norm_node_state(raw):
    """sinfo %T with flags (idle~, mixed*, drained#) -> one of STATE_COLOURS."""
    s = raw.lower().rstrip("*~#$@%!^-")
    if s.startswith("alloc") or s == "completing":
        return "allocated"
    if s.startswith("mix"):
        return "mixed"
    if s.startswith("idle") or s == "planned" or s == "reserved":
        return "idle"
    if s.startswith("drain") or s == "draining":
        return "drain"
    if s.startswith("down") or s in ("fail", "failing", "error", "inval", "no_respond", "not_responding"):
        return "down"
    return "other"


def gpu_info(gres):
    """GRES / TRES strings -> (count, type). Handles 'gpu:a100:4(S:0-1)', 'gpu:4', 'gres/gpu:a100:2',
    'gres/gpu=2', 'gres/gpu:a100=2', comma-separated lists. TRES lists carry both a generic and a typed
    gpu entry for the same GPUs, so typed counts are summed and the generic count is a floor, not added."""
    if not gres or gres in ("(null)", "N/A"):
        return 0, None
    typed, generic, gtype = 0, 0, None
    for item in gres.split(","):
        item = item.strip()
        if item.startswith("gres/"):
            item = item[5:]
        if not item.startswith("gpu"):
            continue
        item = re.sub(r"\(.*\)$", "", item)          # drop (S:0-1) etc.
        parts = re.split(r"[:=]", item)              # gpu, [type], count
        count = int(parts[-1]) if len(parts) >= 2 and parts[-1].isdigit() else None
        this_type = parts[1] if len(parts) >= 3 or (len(parts) == 2 and not parts[1].isdigit()) else None
        if this_type:
            gtype = gtype or this_type
            typed += count or 0
        else:
            generic += count or 0
    return max(typed, generic), gtype


def gpu_count(gres):
    return gpu_info(gres)[0]


def _split_top(s):
    """Split on commas that are not inside [brackets]."""
    out, depth, cur = [], 0, []
    for ch in s:
        if ch == "[":
            depth += 1
        elif ch == "]":
            depth -= 1
        if ch == "," and depth == 0:
            out.append("".join(cur)); cur = []
        else:
            cur.append(ch)
    if cur:
        out.append("".join(cur))
    return out


def expand_hostlist(s, limit=5000):
    """Slurm hostlist -> names: 'c[001-003,010],g[1-2]' -> c001 c002 c003 c010 g1 g2."""
    if not s or s in ("(null)", "None", "N/A"):
        return []

    def expand(item):
        m = re.search(r"\[([^\]]*)\]", item)
        if not m:
            return [item]
        pre, body, post = item[:m.start()], m.group(1), item[m.end():]
        names = []
        for part in body.split(","):
            if "-" in part:
                a, b = part.split("-", 1)
                try:
                    lo, hi = int(a), int(b)
                except ValueError:
                    names.append(pre + part + post); continue
                for i in range(lo, min(hi, lo + limit) + 1):
                    names.append(f"{pre}{str(i).zfill(len(a))}{post}")
            else:
                names.append(pre + part + post)
        out = []
        for n in names:
            out.extend(expand(n))
        return out

    result = []
    for item in _split_top(s):
        result.extend(expand(item.strip()))
        if len(result) > limit:
            break
    return result[:limit]


def stable_hash(s):
    h = 2166136261
    for ch in s:
        h = ((h ^ ord(ch)) * 16777619) & 0xFFFFFFFF
    return h


# ----------------------------------------------------------------- sinfo

def collect_nodes():
    lines = run(["sinfo", "-N", "-h", "-o", "%N|%P|%T|%C|%O|%m|%G"])
    nodes = {}
    for ln in lines:
        f = ln.split("|")
        if len(f) < 7:
            continue
        name, part, state, cpus, load, mem, gres = f[:7]
        part = part.rstrip("*")
        try:
            alloc, idle, other, total = (int(x) for x in cpus.split("/"))
        except ValueError:
            alloc, idle, other, total = 0, 0, 0, 0
        try:
            load_v = float(load)
        except ValueError:
            load_v = None
        n = nodes.setdefault(name, {
            "name": name, "partitions": [], "state": norm_node_state(state),
            "cpus_total": total, "cpus_alloc": alloc, "cpus_other": other,
            "load": load_v, "mem_mb": int(mem) if mem.isdigit() else None,
            "gpus": gpu_count(gres),
        })
        if part not in n["partitions"]:
            n["partitions"].append(part)
    return list(nodes.values())


# ----------------------------------------------------------------- squeue

def collect_queue(scope, user):
    cmd = ["squeue", "-h", "-a", "-o", "%i|%P|%u|%a|%T|%C|%D|%S|%V|%l|%r|%b|%N"]
    if scope == "me" and user:
        cmd += ["-u", user]
    now = int(time.time())
    running, pending = [], []
    for ln in run(cmd):
        f = ln.split("|")
        if len(f) < 13:
            continue
        jid, part, usr, acct, state, cpus, nnodes, start, submit, limit, reason, gres, nodelist = f[:13]
        try:
            cpus_v = int(cpus)
        except ValueError:
            cpus_v = 1
        try:
            nodes_v = int(nnodes)
        except ValueError:
            nodes_v = 1
        gpus_v, gtype = gpu_info(gres)
        base = {"id": jid, "partition": part, "user": usr, "account": acct,
                "cpus": cpus_v, "nodes": nodes_v, "gpus": gpus_v, "gpu_type": gtype,
                "limit_s": parse_duration(limit)}
        if state in ("RUNNING", "COMPLETING"):
            st = parse_slurm_time(start) or now
            base.update({"start_ts": st, "elapsed_s": max(now - st, 0), "nodelist": expand_hostlist(nodelist)})
            running.append(base)
        elif state in ("PENDING", "SUSPENDED", "REQUEUED", "RESV_DEL_HOLD"):
            sb = parse_slurm_time(submit) or now
            m = re.search(r"_\[(\d+)-(\d+)", jid)  # collapsed array: 1234_[0-99]
            count = int(m.group(2)) - int(m.group(1)) + 1 if m else 1
            base.update({"submit_ts": sb, "wait_s": max(now - sb, 0), "reason": reason, "count": count})
            pending.append(base)
    return running, pending


# ----------------------------------------------------------------- sacct

def collect_recent(window_hours, scope, user):
    fields = "JobID,User,Account,Partition,State,AllocCPUS,NNodes,ReqMem,MaxRSS,Elapsed,TotalCPU,Start,End,Submit,ReqTRES"
    cmd = ["sacct", "-n", "-P", "-S", f"now-{int(window_hours)}hours", "-E", "now",
           "--state=CD,F,TO,OOM,CA,NF,DL,PR", "-o", fields]
    if scope != "me":
        cmd.insert(1, "-a")
    elif user:
        cmd += ["-u", user]
    jobs = {}
    for ln in run(cmd, timeout=180):
        f = ln.split("|")
        if len(f) < 15:
            continue
        jid, usr, acct, part, state, cpus, nnodes, reqmem, maxrss, elapsed, totalcpu, start, end, submit, reqtres = f[:15]
        base_id = jid.split(".")[0]
        j = jobs.setdefault(base_id, {"id": base_id, "maxrss_mb": 0.0})
        is_step = "." in jid
        rss = parse_mem_mb(maxrss)
        if rss:
            j["maxrss_mb"] = max(j["maxrss_mb"], rss)
        if is_step:
            continue
        try:
            cpus_v = int(cpus)
        except ValueError:
            cpus_v = 1
        try:
            nodes_v = int(nnodes)
        except ValueError:
            nodes_v = 1
        j.update({
            "user": usr, "account": acct, "partition": part,
            "state": state.split()[0],  # "CANCELLED by 1234" -> CANCELLED
            "cpus": cpus_v, "nodes": nodes_v,
            "reqmem_mb": parse_mem_mb(reqmem, cpus_v, nodes_v),
            "elapsed_s": parse_duration(elapsed) or 0,
            "totalcpu_s": parse_duration(totalcpu) or 0,
            "start_ts": parse_slurm_time(start), "end_ts": parse_slurm_time(end),
            "submit_ts": parse_slurm_time(submit),
        })
        j["gpus"], j["gpu_type"] = gpu_info(reqtres)
    recent = []
    for j in jobs.values():
        if "state" not in j:
            continue
        core_s = j["elapsed_s"] * max(j["cpus"], 1)
        j["cpu_eff"] = round(min(j["totalcpu_s"] / core_s, 1.0), 3) if core_s > 0 else None
        j["mem_eff"] = (round(min(j["maxrss_mb"] / j["reqmem_mb"], 1.0), 3)
                        if j["reqmem_mb"] and j["maxrss_mb"] else None)
        j["core_hours"] = round(core_s / 3600, 2)
        j["wait_s"] = (j["start_ts"] - j["submit_ts"]) if j["start_ts"] and j["submit_ts"] and j["start_ts"] >= j["submit_ts"] else None
        recent.append(j)
    recent.sort(key=lambda r: r["end_ts"] or 0, reverse=True)
    return recent


def build_history(recent, window_hours, running):
    """Hourly buckets over the window: core-hours used, jobs ended, failures, mean CPU efficiency."""
    now = int(time.time())
    hours = int(window_hours)
    bucket_start = now - hours * 3600
    hist = [{"t": bucket_start + i * 3600, "core_hours": 0.0, "ended": 0, "failed": 0,
             "eff_sum": 0.0, "eff_n": 0} for i in range(hours)]

    def spread(start, end, cores):
        if not start or not end or end <= start:
            return
        for b in hist:
            lo, hi = max(start, b["t"]), min(end, b["t"] + 3600)
            if hi > lo:
                b["core_hours"] += (hi - lo) * cores / 3600

    for j in recent:
        spread(j["start_ts"], j["end_ts"], max(j["cpus"], 1))
        if j["end_ts"]:
            idx = (j["end_ts"] - bucket_start) // 3600
            if 0 <= idx < hours:
                b = hist[idx]
                b["ended"] += 1
                if j["state"] in ("FAILED", "OUT_OF_MEMORY", "TIMEOUT", "NODE_FAIL"):
                    b["failed"] += 1
                if j["cpu_eff"] is not None:
                    b["eff_sum"] += j["cpu_eff"]
                    b["eff_n"] += 1
    for j in running:
        spread(j["start_ts"], now, max(j["cpus"], 1))
    for b in hist:
        b["core_hours"] = round(b["core_hours"], 2)
        b["cpu_eff"] = round(b["eff_sum"] / b["eff_n"], 3) if b["eff_n"] else None
        del b["eff_sum"], b["eff_n"]
    return hist


# ----------------------------------------------------------------- summary

def median(xs):
    xs = sorted(xs)
    if not xs:
        return None
    mid = len(xs) // 2
    return xs[mid] if len(xs) % 2 else (xs[mid - 1] + xs[mid]) / 2


def summarize(nodes, running, pending, recent):
    cpus_total = sum(n["cpus_total"] for n in nodes)
    cpus_alloc = sum(n["cpus_alloc"] for n in nodes)
    by_state = defaultdict(int)
    for n in nodes:
        by_state[n["state"]] += 1
    parts = defaultdict(lambda: {"nodes": 0, "cpus_total": 0, "cpus_alloc": 0, "gpus": 0})
    for n in nodes:
        for p in n["partitions"]:
            parts[p]["nodes"] += 1
            parts[p]["cpus_total"] += n["cpus_total"]
            parts[p]["cpus_alloc"] += n["cpus_alloc"]
            parts[p]["gpus"] += n["gpus"]
    accounts = defaultdict(float)
    for j in running:
        accounts[j["account"]] += j["cpus"]
    effs = [j["cpu_eff"] for j in recent if j["cpu_eff"] is not None]
    meffs = [j["mem_eff"] for j in recent if j["mem_eff"] is not None]
    bad = [j for j in recent if j["state"] in ("FAILED", "OUT_OF_MEMORY", "TIMEOUT", "NODE_FAIL")]
    return {
        "cpus_total": cpus_total, "cpus_alloc": cpus_alloc,
        "utilization": round(cpus_alloc / cpus_total, 3) if cpus_total else 0,
        "nodes_by_state": dict(by_state),
        "running": len(running), "pending": sum(p.get("count", 1) for p in pending),
        "pending_cpus": sum(p["cpus"] * p.get("count", 1) for p in pending),
        "median_wait_s": median([p["wait_s"] for p in pending]),
        "users_active": len({j["user"] for j in running}),
        "core_hours_window": round(sum(j["core_hours"] for j in recent), 1),
        "jobs_finished": len(recent), "jobs_failed": len(bad),
        "mean_cpu_eff": round(sum(effs) / len(effs), 3) if effs else None,
        "mean_mem_eff": round(sum(meffs) / len(meffs), 3) if meffs else None,
        "top_accounts": sorted(({"account": a, "cpus": c} for a, c in accounts.items()),
                               key=lambda x: -x["cpus"])[:8],
        "partitions": [dict(name=k, **v) for k, v in sorted(parts.items())],
    }


# ----------------------------------------------------------------- mock

def mock_snapshot(window_hours=24, scope="cluster"):
    """Synthetic cluster. Node states and jobs are stable across refreshes with ~10% churn
    every 30 s, so the art visibly evolves without being reshuffled."""
    now = int(time.time())
    epoch = now // 30
    parts = [("compute", 96, 64, 256000, 0), ("gpu", 16, 32, 512000, 4), ("bigmem", 8, 128, 2000000, 0), ("debug", 4, 32, 256000, 0)]
    nodes = []
    for pname, count, cpus, mem, gpus in parts:
        for i in range(count):
            name = f"{pname[:1]}{i:03d}"
            stable = random.Random(stable_hash(name))
            churn = random.Random(stable_hash(name) + epoch)
            r = stable.random()
            if churn.random() < 0.08:          # occasionally flip to another state
                r = churn.random()
            if r < 0.04:
                state, alloc = "down", 0
            elif r < 0.08:
                state, alloc = "drain", 0
            elif r < 0.55:
                state, alloc = "allocated", cpus
            elif r < 0.85:
                state, alloc = "mixed", stable.randint(1, cpus - 1)
            else:
                state, alloc = "idle", 0
            plist = [pname] + (["debug"] if pname == "compute" and i < 8 else [])   # shared nodes
            nodes.append({"name": name, "partitions": plist, "state": state,
                          "cpus_total": cpus, "cpus_alloc": alloc, "cpus_other": 0,
                          "load": round(alloc * (0.3 + 0.8 * churn.random()), 2), "mem_mb": mem, "gpus": gpus})
    by_part = defaultdict(list)
    for n in nodes:
        if n["state"] in ("allocated", "mixed"):
            for p in n["partitions"]:
                by_part[p].append(n["name"])
    users = [("alice", "astro"), ("bo", "genomics"), ("carla", "climate"), ("dev", "materials"),
             ("eve", "genomics"), ("fay", "ml-lab"), ("gus", "astro"), ("hal", "chem")]
    running, pending, recent = [], [], []
    for i in range(170):
        jr = random.Random(1000 + i)
        if random.Random(1000 + i + epoch).random() < 0.10:   # this job is between lives right now
            continue
        u, a = jr.choice(users)
        p = jr.choices([x[0] for x in parts], weights=[70, 15, 10, 5])[0]
        cpus = jr.choice([1, 2, 4, 8, 16, 32, 64, 128, 256])
        started = now - jr.randint(60, 36 * 3600)
        nn = max(1, cpus // 64)
        pool = by_part.get(p) or [n["name"] for n in nodes]
        nodelist = jr.sample(pool, min(nn, len(pool)))
        running.append({"id": str(900000 + i), "partition": p, "user": u, "account": a, "cpus": cpus,
                        "nodes": len(nodelist), "gpus": 4 if p == "gpu" else 0, "gpu_type": ("a100" if i % 3 else "h100") if p == "gpu" else None, "limit_s": 48 * 3600,
                        "start_ts": started, "elapsed_s": now - started, "nodelist": nodelist})
    rnd = random.Random(epoch)
    for i in range(rnd.randint(40, 400)):
        u, a = rnd.choice(users)
        w = int(rnd.expovariate(1 / 5400))
        pp = rnd.choice([x[0] for x in parts])
        pending.append({"id": str(950000 + i), "partition": pp, "user": u,
                        "account": a, "cpus": rnd.choice([1, 4, 16, 64]), "nodes": 1, "gpus": 2 if pp == "gpu" else 0, "gpu_type": rnd.choice(["a100", "h100"]) if pp == "gpu" else None,
                        "limit_s": 3600, "submit_ts": now - w, "wait_s": w, "reason": "Priority", "count": 1})
    for i in range(1200):
        jr = random.Random(5000 + i)
        u, a = jr.choice(users)
        cpus = jr.choice([1, 2, 4, 8, 16, 32, 64])
        el = jr.randint(30, 12 * 3600)
        age_h = jr.random() * window_hours
        if jr.random() > 0.55 + 0.45 * math.sin(age_h / 24 * 6.28):  # quieter at night
            continue
        end = now - int(age_h * 3600)
        state = jr.choices(["COMPLETED", "FAILED", "TIMEOUT", "OUT_OF_MEMORY", "CANCELLED"],
                           weights=[78, 9, 5, 4, 4])[0]
        eff = min(1.0, max(0.02, jr.betavariate(2.2, 1.6)))
        rp = jr.choices([x[0] for x in parts], weights=[70, 15, 10, 5])[0]
        wait = int(jr.expovariate(1 / (900 + cpus * 60 + (7200 if rp == "gpu" else 0))))
        recent.append({"id": str(800000 + i), "user": u, "account": a, "partition": rp, "state": state,
                       "cpus": cpus, "nodes": 1, "reqmem_mb": cpus * 4000, "maxrss_mb": cpus * 4000 * jr.random(),
                       "gpus": 2 if rp == "gpu" else 0, "gpu_type": jr.choice(["a100", "h100"]) if rp == "gpu" else None,
                       "elapsed_s": el, "totalcpu_s": int(el * cpus * eff), "start_ts": end - el, "end_ts": end,
                       "submit_ts": end - el - wait, "wait_s": wait,
                       "cpu_eff": round(eff, 3), "mem_eff": round(jr.betavariate(1.5, 3), 3),
                       "core_hours": round(el * cpus / 3600, 2)})
    # a couple of very fresh failures so the sparks have something to show
    for i in range(3):
        recent.append({"id": f"f{epoch}{i}", "user": "bo", "account": "genomics", "partition": rnd.choice(["compute", "gpu"]),
                       "state": "FAILED", "cpus": 4, "nodes": 1, "reqmem_mb": 8000, "maxrss_mb": 100, "elapsed_s": 120,
                       "gpus": 0, "gpu_type": None, "submit_ts": now - 700, "wait_s": 300,
                       "totalcpu_s": 200, "start_ts": now - 400, "end_ts": now - rnd.randint(5, 300),
                       "cpu_eff": 0.4, "mem_eff": 0.01, "core_hours": 0.13})
    recent.sort(key=lambda r: r["end_ts"], reverse=True)
    return assemble(nodes, running, pending, recent, window_hours, scope, "demo-cluster", mock=True)


# ----------------------------------------------------------------- assemble

def assemble(nodes, running, pending, recent, window_hours, scope, cluster, mock=False):
    return {
        "commands": list(COMMANDS),
        "generated_at": int(time.time()),
        "cluster": cluster, "scope": scope, "window_hours": int(window_hours), "mock": mock,
        "summary": summarize(nodes, running, pending, recent),
        "nodes": nodes,
        "jobs_running": running,
        "jobs_pending": pending,
        "recent": recent[:2000],
        "history": build_history(recent, window_hours, running),
    }


def collect(window_hours=24, scope="cluster", user=None):
    if shutil.which("sinfo") is None:
        sys.stderr.write("[collector] sinfo not found, serving mock data\n")
        return mock_snapshot(window_hours, scope)
    user = user or os.environ.get("USER")
    cluster = os.environ.get("SLURM_CLUSTER_NAME") or "cluster"
    COMMANDS.clear()
    nodes = collect_nodes()
    running, pending = collect_queue(scope, user)
    recent = collect_recent(window_hours, scope, user)
    return assemble(nodes, running, pending, recent, window_hours, scope, cluster)


if __name__ == "__main__":
    import argparse
    ap = argparse.ArgumentParser()
    ap.add_argument("--window", type=int, default=24)
    ap.add_argument("--scope", choices=["cluster", "me"], default="cluster")
    ap.add_argument("--mock", action="store_true")
    a = ap.parse_args()
    snap = mock_snapshot(a.window, a.scope) if a.mock else collect(a.window, a.scope)
    json.dump(snap, sys.stdout, indent=1)
