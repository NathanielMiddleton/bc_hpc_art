# HPC Art — an Open OnDemand Batch Connect app

Generative art driven by live Slurm data. Runs as a small interactive job; the
job hosts a tiny Python web server (standard library only) that polls Slurm and
serves a canvas piece.

## What the picture encodes

Eight tabs (keys 1–8, or V to cycle), plus one hidden one. Settings, theme and palette persist for the browser tab only; every new session starts fresh, and the Kennel has to be found again each time.

| Tab | What it shows | Source |
|---|---|---|
| Islands | One island per *hardware class* (cores, memory, GPUs), one dot per node, coloured by state, breathing with load, flashing on state change. Running jobs drift around the islands sized by cores × hours; the haze is pending work; the outer rings are hourly history (thickness = core-hours, roughness = inefficiency, flecks = failures). Nodes are not grouped by partition because they can belong to several; partition shows on hover. | `sinfo`, `squeue`, `sacct` |
| Planets | Every node is a planet sized by core count (lit share = allocated, dashed halo = drained/down, Saturn ring = GPUs); each job on it is a moon sized by the cores it holds there. Multi-node jobs are moons of several planets. | `sinfo`, `squeue %N` |
| Tide | The window's history as a landscape: core-hours per hour, newest at the right, layered strata roughened by inefficiency, embers rising where jobs failed. | `sacct` |
| Accounts | Who holds the machine now: a bubble per account sized by running cores, its jobs inside, a dotted halo sized by what it has waiting. | `squeue` |
| Queue | What is waiting: one lane per partition, one drop per pending job sized by cores, sinking on a log scale the longer it has waited; dotted drops are arrays. The floor shows how many are running in that partition. | `squeue` |
| Aquarium | Every node is a reef with one pellet per core (eaten pellets = allocated cores, bare reef = fully allocated, crossed reef = drained/down, glow = node state); every job is a fish in its account colour circling its reef and nibbling as it passes, swimming in when it starts and up and away when it ends. Pending jobs school along the surface. | `sinfo`, `squeue %N` |
| Waits | Queue wait of every job that started in the window (`Start − Submit` from sacct) plus every job still pending, as a dot per job on a log scale, grouped by a selectable dimension: partition, cores requested, GPUs requested, GPU type, user (the 14 with the most jobs), or hour of submission. Rings are jobs still waiting (a lower bound). Bars show median and p90 of finished jobs; with many columns a median line is drawn instead. Hover a column for its stats or a dot for the job. | `sacct` (Submit, ReqTRES), `squeue` |
| Cortex | The cluster as a nervous system: every node and running job is a neuron, wired by what runs where. Jobs connect to the nodes they run on and to feature neurons for their partition, account and GPU type (anchored left, right and top). A force layout settles live; impulses travel along the wires, faster on nodes under heavier load; neurons flash when a node changes state or a job starts. Capped at 600 nodes and 400 jobs for frame rate. | `sinfo`, `squeue %N %b` |
| Kennel *(easter egg)* | Click the corgi in the top-right corner, or type `corgi` anywhere, to open it. Every node is a bowl with one kibble per core (eaten kibble = allocated cores, tipped bowl = drained/down, rim colour = node state); every job is a corgi eating from its bowl, wearing its account's collar, trotting in when it starts and off when it ends. Pending jobs sit in a row at the bottom waiting for a bowl. The tab stays for the session only. | `sinfo`, `squeue %N` |

Themes: System, Light, Dark (**T**). Palettes (**P**):
- **Dusk** — amber/green/blue/rose node states, six account hues.
- **Rainbow** — node colour runs the spectrum with its load (violet idle → red full), accounts take hues from around the wheel, history rings take the hue of their hour of day so a day is one turn of the spectrum.

Scroll or pinch to zoom, drag to pan, click a node or account to visit it (**0** or
Esc resets). Zooming into any node in the islands view turns it into a planet
with its moons. **R** opens the numbers panel; **F** is fullscreen. Hover anything
for its real identity.

The picture keeps moving between refreshes, and every refresh is animated as a
diff against the previous one rather than a redraw: nodes keep their place,
state changes flash, new jobs are born and finished ones dissolve, and switching
view or grouping morphs the layout instead of jumping.

## Show the work

Every number in the numbers panel (R) links to a method entry that gives the
logic in words, the formula, the exact source command, and a "check it
yourself" one-liner for a login shell. The panel also shows a worked example
from the current snapshot (one real job with its TotalCPU, Elapsed, AllocCPUS,
ReqMem and MaxRSS plugged into the formulas) and lists every sinfo, squeue and
sacct command the collector actually ran for this snapshot, with row counts,
exit status and duration. Tooltips on rings, Tide columns and Waits dots state
their arithmetic (for example `waited 1.3 h (Start 09:12 − Submit 07:54)`).

Definitions, in brief:

- CPU efficiency = TotalCPU ÷ (Elapsed × AllocCPUS), capped at 1; the same
  formula `seff` prints. Panel mean is unweighted over finished jobs.
- Memory efficiency = max MaxRSS over steps ÷ ReqMem (per-core/per-node suffixes
  expanded). Understates use for multi-node jobs.
- Core-hours = Σ Elapsed × AllocCPUS ÷ 3600, spread across the hour buckets a
  job overlaps; running jobs count from their start to now.
- Utilization = Σ allocated ÷ Σ total cores from `sinfo %C`, nodes de-duplicated.
- Queue wait = Start − Submit for jobs that started; now − Submit for pending.
- Failed = FAILED, OUT_OF_MEMORY, TIMEOUT, NODE_FAIL. Cancellations are not failures.

## Install

```
sudo mkdir -p /var/www/ood/apps/sys/bc_hpc_art
sudo tar xzf bc_hpc_art.tar.gz -C /var/www/ood/apps/sys/bc_hpc_art
```

Then edit `form.yml`:

1. `cluster:` must match a file in `/etc/ood/config/clusters.d/`.
2. If compute nodes need a module for `python3`, set a default for
   `python_module` (or leave the text field for users).
3. Adjust `submit.yml.erb` `native:` flags to your partitions and policies.

## Permissions

`sinfo` and `squeue` are readable by everyone. `sacct -a` (whole-cluster
history) is blocked when `PrivateData=jobs` is set in `slurm.conf`; in that case
"Just my jobs" still works, or run the app with `scope=cluster` under a service
account and expose it as a Passenger app instead (same `app/` directory, same
server, no job needed — see "Lobby mode").

## Load on Slurm

One job polls Slurm every `refresh_seconds` (default 30, minimum 15) and caches
the result; browser tabs read the cache. Each `sacct` call covers the whole
window, so a 30-day window on a busy cluster can take tens of seconds; the
server keeps serving the last good snapshot while a new one is collected.

## Try it without Slurm

```
cd template/app
python3 server.py --mock --port 8080
```

Open http://localhost:8080. The frontend also falls back to built-in demo data
if `api/snapshot` is unreachable, so `static/index.html` can be opened directly.

## Lobby mode

For an always-on display you don't want to burn a job slot. Copy `template/app`
to a host that can run Slurm client commands and run

```
python3 server.py --port 8080 --scope cluster --window 168 --refresh 60
```

behind a kiosk browser, or wrap it in a Passenger app (OnDemand supports
Python/WSGI apps; `server.py` can be adapted to a WSGI entry point in a few lines).

## Icon

`icon.png` is a 512 px render of the piece on demo data. To regenerate it from
your real cluster, open the running app at `/#icon` (hides labels and chrome),
screenshot a square viewport, and crop the centre.

## Files

```
manifest.yml          app name, category, batch_connect role
icon.png              dashboard icon (a render of the demo cluster; regenerate from /#icon)
form.yml              cluster + form fields (scope, window, refresh, module)
submit.yml.erb        resources for the job
view.html.erb         "Open HPC Art" button -> /rnode/<host>/<port>/
template/before.sh.erb   picks a free port
template/script.sh.erb   starts app/server.py
template/after.sh.erb    waits for the port to open
template/app/collector.py  sinfo/squeue/sacct -> snapshot JSON, hostlist expansion (+ --mock)
template/app/server.py     http.server: / and /api/snapshot
template/app/static/index.html  the art
```
