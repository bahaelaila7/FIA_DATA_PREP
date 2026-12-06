"""nimiwae_watch.py — a read-only web page that follows the training runs under an `out` folder. No dependencies beyond Python
(the rescoring table needs pandas to read the instance rows; without it the page only says that a run was rescored).
The page says what every score means (its last section, and a hover text on each column's name).

  python -I nimiwae_watch.py --out out                    # http://127.0.0.1:8090 on the training machine
  python -I nimiwae_watch.py --out out --host 0.0.0.0     # reachable from other machines (no login: anyone on the network can read it)

It only reads what the runs already write (nimiwae70_cv.py): per arm folder out/<arm>/f<fold>_age<a>/ the run.log (one JSON line per
epoch: loss, seconds, ...), curve.json (fit and held-out monitor bounds), scores.json (checkpoint scores) and done.json. So it can be
started or stopped at any time, also for runs already in progress, and never touches a run. The page refreshes itself every 30 s.
Rescoring (POST=d91 / d92: nimiwae70_cv.py --rescore91) writes rows91_e<epoch>.parquet per run when that run is finished (all held plots, three
scoring seeds), and the D93 ruler (--rescore93) rows93_e<epoch>.parquet (the held and the validation plots); the page shows the means of both
per run as they appear, and each comparison (out/d*_compare.json) when it is written: its outcome and the numbers it was decided on. data.json also
carries the per-checkpoint readings out/d*_turn.json (nimiwae98_turn.py)."""
import sys, os, json, glob, time, argparse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

_RS = {}

def read_rescore(d, rows='rows91'):
    """the run's rescoring, when its instance rows exist: means over all instances and seeds per benchmark (None before). rows: rows91
    (the held plots; the runs up to D92) or rows93 (the D93 ruler: the held and the validation plots; every comparison since)"""
    fs = glob.glob(f'{d}/{rows}_e*.parquet')
    if not fs: return None
    p = max(fs, key=lambda x: int(x.rsplit('_e', 1)[1].split('.')[0])); key = (p, os.path.getmtime(p))
    if key not in _RS:
        r = dict(epoch=int(p.rsplit('_e', 1)[1].split('.')[0]), written=key[1])
        try:
            import pandas as pd
            x = pd.read_parquet(p, columns=['bench', 'loss', 'seed', 'fire', 'nbgone'])
            sub = {'size': x.bench == 'size', 'E1': x.bench == 'E1', 'E2': x.bench == 'E2', 'E3': x.bench == 'E3',
                   'E2_fire': (x.bench == 'E2') & (x.fire > 0), 'E3_nbgone': (x.bench == 'E3') & (x.nbgone > 0)}
            r.update(seeds=int(x.seed.nunique()), mean={k: float(x.loss[m].mean()) for k, m in sub.items() if m.any()},
                     seed_sd={k: float(x[m].groupby('seed').loss.mean().std()) for k, m in sub.items() if m.any() and x.seed.nunique() > 1},
                     n={k: int(m.sum() // max(x.seed.nunique(), 1)) for k, m in sub.items() if m.any()})
        except Exception as e: r['unread'] = f'{type(e).__name__}: {e}'[:160]                # no pandas here, or the file is being written
        if 'unread' in r: return r                                                           # not cached: tried again at the next refresh
        for k in [k for k in _RS if k[0] == p]: del _RS[k]                                  # an older version of this run's rows
        _RS[key] = r
    return _RS[key]


def read_arm(d, epochs):
    """one arm's state from its folder"""
    hist, line1, stopped = [], '', False
    try:
        for ln in open(f'{d}/run.log', errors='replace'):
            if ln.startswith('{"epoch"') and '"loss"' in ln:
                try: hist.append(json.loads(ln[:ln.rindex('}') + 1]))
                except ValueError: pass
            elif ln.startswith('train trees'): line1 = ln.strip()[:260]
            stopped = ln.startswith('stopped on request')                                    # true when it is the last line: a clean stop, not resumed since
    except OSError: pass
    def js(name, default):
        try: return json.load(open(f'{d}/{name}'))
        except (OSError, ValueError): return default
    curve, scores, q = js('curve.json', []), js('scores.json', {}), js('q.json', {})
    done = os.path.exists(f'{d}/done.json')
    last = max((os.path.getmtime(p) for p in glob.glob(f'{d}/*') if os.path.isfile(p)), default=0.0)
    secs = [h['seconds'] for h in hist if 'seconds' in h]
    typical = sorted(secs[1:] or secs)[len(secs[1:] or secs) // 2] if secs else None       # the first epoch includes compilation
    n = len(hist)
    ck = {}
    for ep, s in scores.items():
        c = s.get('completion', {})
        ck[ep] = {k: c.get(k) for k in ('E1', 'E2', 'E3', 'mae_lD', 'E2_fire', 'E3_nbgone', 'E1_base')}
        ck[ep]['G1'] = (s.get('G1') or {}).get('mae_joint'); ck[ep]['G5'] = (s.get('G5') or {}).get('cover80')
    return dict(name=os.path.basename(os.path.dirname(d)) + '/' + os.path.basename(d),
                epochs_done=n, epochs=epochs, done=done, stopped=bool(stopped and not done), last_update=last, age_s=time.time() - last if last else None,
                typical_epoch_s=typical, eta_s=(epochs - n) * typical if typical and not done and n < epochs else None,
                setup=dict(backend=q.get('backend', 'torch'), frame=q.get('frame', {}), q=q.get('q')), header=line1,
                loss=[[h['epoch'] + 1, h['loss']] for h in hist], seconds=[[h['epoch'] + 1, h.get('seconds')] for h in hist if h.get('seconds') is not None],
                ess=[[h['epoch'] + 1, h.get('ess_last_batch')] for h in hist if h.get('ess_last_batch') is not None],
                monitor=[[c['epoch'], c['monitor_bound']] for c in curve], fit=[[c['epoch'], c['fit_bound']] for c in curve], checkpoints=ck, rescore=read_rescore(d), rescore93=read_rescore(d, 'rows93'))


NEXT_SAYS = {'not_adopted': 'not adopted: a training came apart', 'train_seed_0': 'first training not finished', 'train_seed_1': 'first training held, the second to come',
             'compare107': 'both trainings held'}


MEASURE_ORDER = ('E1', 'E2', 'E3', 'size', 'G1', 'E2_fire', 'E3_nbgone')
MEASURE_NAME = {'E2_fire': 'E2 fire', 'E3_nbgone': 'E3 nb gone', 'G1': 'G1 yr'}


def compare_tables(c):
    """the numbers a comparison was decided on, as tables of text the page shows as they are -> [dict(title, columns, rows)]. A measure
    is a dict with ref, arm and diff (the paired difference arm less reference, with its 5th and 95th percentile over plots). They are
    found in a two-seed comparison (D107: `averaged`, read with `readings`), in an arm against a reference (`arms` -> ARM -> `measures`)
    and in one arm against a base (`measures`). A file of another kind gives no table."""
    is_number = lambda x: isinstance(x, (int, float)) and not isinstance(x, bool) and x == x and abs(x) != float('inf')
    is_measures = lambda m: isinstance(m, dict) and bool(m) and all(isinstance(v, dict) and all(k in v for k in ('ref', 'arm', 'diff')) for v in m.values())
    number = lambda x, signed=False: (f'{x:+.4f}' if signed else f'{x:.4f}') if is_number(x) else '\u2013'
    percent = lambda x, signed=True: (f'{100 * x:+.1f} %' if signed else f'{100 * x:.1f} %') if is_number(x) else '\u2013'
    columns = ['measure', 'reference', 'arm', 'arm less reference', '5th to 95th percentile', 'in %', 'cases']
    def rows(measures, readings=None):
        out = []
        for name in [m for m in MEASURE_ORDER if m in measures] + [m for m in measures if m not in MEASURE_ORDER]:
            v = measures[name]
            row = [MEASURE_NAME.get(name, name), number(v.get('ref')), number(v.get('arm')), number(v.get('diff'), True),
                   f'{number(v.get("diff_p05"), True)} to {number(v.get("diff_p95"), True)}', percent(v.get('ratio')), f'{v["n"]:,}' if is_number(v.get('n')) else '\u2013']
            if readings is not None:
                r = readings.get(name) if isinstance(readings.get(name), dict) else {}
                ratio = r.get('unit') == 'ratio'
                signed, plain = (percent if ratio else lambda x: number(x, True)), ((lambda x: percent(x, False)) if ratio else number)
                row += [f'{signed(r.get("seed_0"))} / {signed(r.get("seed_1"))}', plain(r.get('spread')),
                        '\u2013' if not r else 'better (shown)' if r.get('better') else 'harm (shown, over the bar)' if r.get('harm') else 'worse (shown, within the bar)' if r.get('worse') else 'not shown']
            out.append(row)
        return out
    epoch = f', epoch {c["epoch"]}' if is_number(c.get('epoch')) else ''
    names = lambda runs: ' + '.join(str(r) for r in runs) if isinstance(runs, list) else str(runs)
    if is_measures(c.get('averaged')):
        return [dict(title=f'{names(c.get("arm_runs"))} against {names(c.get("bases"))}: the two trainings of a side averaged{epoch}',
                     columns=columns + ['seed 0 / seed 1', 'two trainings of one setup differ by', 'reads as'], rows=rows(c['averaged'], c.get('readings') if isinstance(c.get('readings'), dict) else {}))]
    if is_measures(c.get('measures')):
        return [dict(title=f'{c.get("arm")} against {c.get("base")}: one training against one{epoch}', columns=columns, rows=rows(c['measures']))]
    if isinstance(c.get('arms'), dict):
        return [dict(title=f'{arm} against {c.get("reference", c.get("base"))}: one training against one{epoch}', columns=columns, rows=rows(v['measures']))
                for arm, v in c['arms'].items() if isinstance(v, dict) and is_measures(v.get('measures'))]
    return []


def collect(out, epochs):
    arms = [read_arm(os.path.dirname(p), epochs) for p in sorted(glob.glob(f'{out}/*/f*_age*/run.log'))]
    extra, full, tables = {}, {}, {}
    for p in sorted(glob.glob(f'{out}/d*_compare.json')):                  # a comparison's outcome in short (shown on the page) and in full (data.json: 'compare')
        try: c = json.load(open(p))
        except (OSError, ValueError): continue                             # being written
        full[os.path.basename(p)] = c
        try: tables[os.path.basename(p)] = compare_tables(c)
        except Exception: tables[os.path.basename(p)] = []                 # a file of a form not foreseen shows its line without numbers
        if isinstance(c.get('arms'), dict) and c['arms'] and all(isinstance(v, dict) and 'next' in v for v in c['arms'].values()):      # D93 am. 8 (--apart): has a training come apart, what comes next
            extra[os.path.basename(p)] = dict(kind='state', arms={k: NEXT_SAYS.get(v['next'], str(v['next'])) for k, v in c['arms'].items()})
        elif isinstance(c.get('verdict'), str) and isinstance(c.get('gains'), list) and isinstance(c.get('harm'), list):                   # D107: two trainings a side
            extra[os.path.basename(p)] = dict(kind='two_seed', verdict=c['verdict'], gains=[str(x) for x in c['gains']], harm=[str(x) for x in c['harm']])
        elif isinstance(c.get('arms'), dict):
            extra[os.path.basename(p)] = dict(adopt=c.get('adopt'), **{k: c[k] for k in ('undecided', 'inconclusive_bars') if c.get(k)},
                                              arms={k: v.get('status', 'pass' if v.get('passes') else 'fail') for k, v in c['arms'].items()})
        else: extra[os.path.basename(p)] = c.get('adopt', c.get('verdict'))
    turn = {}
    for p in sorted(glob.glob(f'{out}/d*_turn.json')):                     # the per-checkpoint readings of nimiwae98_turn.py (D101), in full (data.json: 'turn')
        try: turn[os.path.basename(p)] = json.load(open(p))
        except (OSError, ValueError): continue
    try: queue = json.load(open(f'{out}/queue_status.json'))                 # queue.sh: the step that is running, the steps done and failed
    except (OSError, ValueError): queue = None
    return dict(out=os.path.abspath(out), now=time.time(), arms=arms, verdicts=extra, compare=full, tables=tables, turn=turn, queue=queue)


PAGE = r"""<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>NIMIWAE training</title>
<style>
/* One column: status per run, then small multiples (one measure per chart, runs as series), then the checkpoint table. */
:root { --bg:#f4f5f3; --surface:#fcfcfb; --ink:#0b0b0b; --ink2:#52514e; --line:#d9dad5; --grid:#e8e9e4;
  --s1:#2a78d6; --s2:#eb6834; --s3:#1baf7a; --s4:#eda100; --s5:#e87ba4; --s6:#008300; --good:#0ca30c; --warn:#b97a00; --crit:#d03b3b;
  --f:"Inter","Segoe UI",system-ui,sans-serif; --m:ui-monospace,"SFMono-Regular",Menlo,monospace; }
@media (prefers-color-scheme: dark) { :root { --bg:#111211; --surface:#1a1a19; --ink:#f0efec; --ink2:#c3c2b7; --line:#383835; --grid:#2a2a28;
  --s1:#3987e5; --s2:#d95926; --s3:#199e70; --s4:#c98500; --s5:#d55181; --s6:#008300; --good:#3fbf3f; --warn:#fab219; --crit:#e66767; color-scheme: dark } }
* { box-sizing: border-box } body { margin:0; background:var(--bg); color:var(--ink); font:15px/1.45 var(--f); }
.wrap { max-width:1180px; margin:0 auto; padding:20px 16px 48px; display:grid; gap:18px; }
h1 { font-size:22px; margin:0; } h2 { font-size:15px; margin:0 0 6px; } .sub { color:var(--ink2); font-size:13px; }
.runs { display:grid; grid-template-columns:repeat(auto-fit,minmax(min(100%,260px),1fr)); gap:10px; }
.run { background:var(--surface); border:1px solid var(--line); border-radius:8px; padding:10px 12px; display:grid; gap:4px; min-width:0; }
.run .nm { font-weight:600; display:flex; align-items:center; gap:8px; overflow-wrap:anywhere; } .sw { width:12px; height:12px; border-radius:3px; flex:none; }
.bar { height:6px; background:var(--grid); border-radius:3px; overflow:hidden; } .bar i { display:block; height:100%; }
.st { font-size:13px; color:var(--ink2); } .pill { font:600 11px var(--m); padding:1px 7px; border-radius:99px; border:1px solid currentColor; }
.ok { color:var(--good) } .wn { color:var(--warn) } .cr { color:var(--crit) }
.charts { display:grid; grid-template-columns:repeat(auto-fit,minmax(min(100%,520px),1fr)); gap:12px; }
.card { background:var(--surface); border:1px solid var(--line); border-radius:8px; padding:12px; min-width:0; position:relative; }
svg { display:block; width:100%; height:auto; } .ax { stroke:var(--line); } .gr { stroke:var(--grid); } .tk { font:11px var(--m); fill:var(--ink2); }
.ln { fill:none; stroke-width:2; } .dl { font:600 11px var(--f); fill:var(--ink); } .xh { stroke:var(--ink2); stroke-dasharray:3 3; }
.tip { position:absolute; pointer-events:none; background:var(--surface); border:1px solid var(--line); border-radius:6px; padding:6px 8px; font:12px var(--m); box-shadow:0 4px 14px rgba(0,0,0,.18); white-space:nowrap; }
.tw { overflow-x:auto; background:var(--surface); border:1px solid var(--line); border-radius:8px; } table { border-collapse:collapse; width:100%; font-size:13px; font-variant-numeric:tabular-nums; }
th,td { text-align:right; padding:6px 10px; border-bottom:1px solid var(--line); white-space:nowrap; } th:first-child,td:first-child { text-align:left; } th { font:600 11px var(--m); color:var(--ink2); }
.legend { display:flex; flex-wrap:wrap; gap:6px 14px; font-size:13px; color:var(--ink2); } .legend span { display:inline-flex; gap:6px; align-items:center; }
.gl th, .gl td { white-space:normal; text-align:left; vertical-align:top; } .gl td:first-child { white-space:nowrap; font-weight:600; } .gl td { min-width:120px; }
.what p { margin:8px 0 0; font-size:13px; max-width:100ch; } .what summary { font-weight:600; cursor:pointer; margin-bottom:6px; } a { color:var(--s1); } th[title] { cursor:help; }
</style></head><body><div class="wrap">
<header><h1>NIMIWAE training</h1><div class="sub" id="meta">loading…</div></header>
<section class="runs" id="runs"></section>
<div class="legend" id="legend"></div>
<section class="charts" id="charts"></section>
<section><h2>Rescoring and comparison</h2><div class="sub">After training (POST): each run's 60-epoch model scored with three scoring seeds, on the held plots (the runs up to D92) or on the held and the validation plots together (the D93 ruler: every comparison since). A run appears here when its rescoring is finished. Under the table, one line per comparison with its outcome, and under each line the numbers it was decided on: the reference's score, the arm's, and the arm less the reference over the cases both score (negative is better for the arm). Lower is better.</div><div class="tw"><table id="rs"></table></div><div class="sub" id="cmp" style="margin-top:8px"></div></section>
<section><h2>Checkpoint scores</h2><div class="sub">Lower is better except G5 (target 0.75–0.85). E1–E3 are Brier scores, size is the mean |log DIA error|, G1 is age MAE in years. Hover a column's name, or read <a href="#what">what the scores mean</a>.</div><div class="tw"><table id="ck"></table></div></section>
<section class="what" id="what"><details open><summary>What the scores mean</summary>
<div class="sub">Every score is taken on plots the model did not fit. In each test a part of what was really recorded is hidden, the model fills it in, and the fill is compared with the record.
A Brier score is the mean squared gap between a predicted probability and what happened (0 or 1): 0 is perfect, 0.25 is a coin toss, lower is better.</div>
<div class="tw"><table class="gl">
<tr><th>score</th><th>what is hidden</th><th>what is compared</th><th>how to read it</th></tr>
<tr><td>size</td><td>Trees first tallied as saplings on the microplot that later reached the subplot's limit (5 in): their records below the limit are hidden, so each looks like a tree first seen at 5 in or more.</td><td>The model's diameter at each hidden record against the measured one: the mean absolute error of the log diameter.</td><td>Lower is better. 0.13 is roughly 13 % off in diameter.</td></tr>
<tr><td>E1</td><td>The same trees, with the same records hidden.</td><td>P(the tree exists) at each visit before its first visible record. The truth is 1 at a hidden sapling record (it was there) and 0 at a visit of a fully forested microplot before the tree was ever tallied (it was not). Brier score.</td><td>Lower is better.<span id="e1ref"></span></td></tr>
<tr><td>E2</td><td>A tree's own records, its end and its codes from one visit on, as for a tree whose record simply stops. Every interval with a known outcome is one case.</td><td>P(the tree is alive at that visit) against what happened: a record (alive), or a recorded death or cut (gone). Brier score.</td><td>Lower is better.</td></tr>
<tr><td>E3</td><td>The same cases, those where the tree was gone.</td><td>Of the model's probability that the tree is gone, the share it gives to cut rather than died, against what was recorded. Brier score.</td><td>Lower is better.</td></tr>
<tr><td>E2 fire</td><td colspan="2">E2 on the cases whose subplot carries a fire code at that visit.</td><td>Lower is better.</td></tr>
<tr><td>E3 nb gone</td><td colspan="2">E3 on the cases where at least half of the tree's counted neighbours were recorded dead or cut at that visit.</td><td>Lower is better.</td></tr>
<tr><td>G1 yr</td><td>Nothing: site trees, whose age was measured in the field.</td><td>The model's median age against the measured age: the mean absolute error, in years.</td><td>Lower is better.</td></tr>
<tr><td>G5</td><td>The same site trees.</td><td>The share of the measured ages that fall inside the model's 80 % interval.</td><td>0.80 is right (0.75 to 0.85 counts as fine). Lower: the intervals are too narrow. Higher: too wide.</td></tr>
</table></div>
<p><b>The curves.</b> <i>Held-out bound</i>: a bound on the log-probability the model gives to a tree's whole record (importance-weighted over the run's draws), in nats per tree, on monitor plots the run never fits. Higher is better. It says how well the whole model fits, not how well it does one of the tests above.
<i>Fit bound</i>: the same on a sample of fitted plots; a fit bound that rises while the held-out bound falls is overfitting.
<i>Training loss</i>: what the optimizer lowers, minus that bound per fitted tree with the age anchors' terms the two bounds leave out. Lower is better; alone it says nothing about plots the model did not fit.</p>
<p><b>Where the numbers come from.</b> <i>Checkpoint scores</i>: during training, at each saved checkpoint, on the fold's held plots with one scoring seed.
<i>Comparison lines and their tables</i> (under "Rescoring and comparison"): after training, the same tests on the held and the validation plots together with three scoring seeds, each arm paired with its reference tree by tree; the intervals are over plots. So their values differ a little from the checkpoint table.</p>
<p><b>The words on a comparison line.</b> <i>pass / fail</i> (one training against one): pass is no harm and a gain. No harm: the 95th percentile of arm less reference stays under +0.002 Brier on E1, E2 and E3, +1 % on size and +0.05 yr on G1. Gain: the whole interval is an improvement on E1 or on size.
One training against one cannot tell a small difference from chance: two trainings of the base's own setup were measured to differ by 6 % on size and by 0.0009 on E1.
<i>adopt / no_gain / not_adopted</i> (two trainings a side): a difference counts as shown only when both seeds give it the same sign, the average is larger than what two trainings of one setup differ by, and its interval excludes 0. adopt: a gain shown on E1 or size and no harm shown (adoption is a separate decision). no_gain: neither. not_adopted: a harm shown beyond the bars above.
<i>held / came apart</i> (a training): it came apart when the held-out bound at the last epoch is more than 0.25 under its own highest value, or a loss is not finite; a run that came apart is not adopted.</p>
</details></section>
</div>
<script>
const C = ['--s1','--s2','--s3','--s4','--s5','--s6'], css = v => getComputedStyle(document.documentElement).getPropertyValue(v).trim();
const fmtT = s => s == null ? '–' : s < 90 ? Math.round(s) + ' s' : s < 5400 ? Math.round(s / 60) + ' min' : (s / 3600).toFixed(1) + ' h';
const NS = 'http://www.w3.org/2000/svg', el = (n, a, p) => { const e = document.createElementNS(NS, n); for (const k in a) e.setAttribute(k, a[k]); p && p.appendChild(e); return e; };
function chart(host, title, note, series, opt) {
  const card = document.createElement('div'); card.className = 'card'; card.innerHTML = `<h2>${title}</h2><div class="sub">${note}</div>`; host.appendChild(card);
  const W = 560, H = 250, m = {l: 54, r: 92, t: 10, b: 26}, svg = el('svg', {viewBox: `0 0 ${W} ${H}`, role: 'img', 'aria-label': title}); card.appendChild(svg);
  const pts = series.flatMap(s => s.d); if (!pts.length) { card.insertAdjacentHTML('beforeend', '<div class="sub">no data yet</div>'); return; }
  let xs = pts.map(p => p[0]), ys = pts.map(p => p[1]).filter(Number.isFinite);
  if (opt.robust && ys.length > 8) { const s = [...ys].sort((a, b) => a - b); const lo = s[Math.floor(s.length * (opt.robust === 'hi' ? 0.25 : 0))], hi = s[Math.ceil(s.length * (opt.robust === 'lo' ? 0.75 : 1)) - 1]; ys = ys.filter(y => y >= lo && y <= hi); }
  let x0 = Math.min(...xs), x1 = Math.max(...xs, x0 + 1), y0 = Math.min(...ys), y1 = Math.max(...ys); if (y1 - y0 < 1e-9) { y0 -= 1; y1 += 1; } const pad = (y1 - y0) * 0.06; y0 -= pad; y1 += pad;
  const X = x => m.l + (x - x0) / (x1 - x0) * (W - m.l - m.r), Y = y => H - m.b - (Math.min(Math.max(y, y0), y1) - y0) / (y1 - y0) * (H - m.t - m.b);
  for (let i = 0; i <= 4; i++) { const y = y0 + (y1 - y0) * i / 4; el('line', {x1: m.l, x2: W - m.r, y1: Y(y), y2: Y(y), class: 'gr'}, svg); el('text', {x: m.l - 6, y: Y(y) + 4, 'text-anchor': 'end', class: 'tk'}, svg).textContent = Math.abs(y) >= 100 ? y.toFixed(0) : y.toFixed(Math.abs(y1 - y0) < 0.2 ? 3 : 2); }
  const step = Math.max(1, Math.ceil((x1 - x0) / 6)); for (let x = Math.ceil(x0 / step) * step; x <= x1; x += step) el('text', {x: X(x), y: H - 8, 'text-anchor': 'middle', class: 'tk'}, svg).textContent = x;
  el('line', {x1: m.l, x2: W - m.r, y1: H - m.b, y2: H - m.b, class: 'ax'}, svg); el('text', {x: W - m.r, y: H - 8, 'text-anchor': 'end', class: 'tk'}, svg).textContent = '';
  const ends = [];
  series.forEach(s => { if (!s.d.length) return; el('path', {d: s.d.map((p, i) => (i ? 'L' : 'M') + X(p[0]).toFixed(1) + ',' + Y(p[1]).toFixed(1)).join(''), class: 'ln', stroke: s.c}, svg);
    const p = s.d[s.d.length - 1]; el('circle', {cx: X(p[0]), cy: Y(p[1]), r: 4, fill: s.c, stroke: css('--surface'), 'stroke-width': 2}, svg); ends.push({y: Y(p[1]), s}); });
  ends.sort((a, b) => a.y - b.y); for (let i = 1; i < ends.length; i++) if (ends[i].y - ends[i - 1].y < 13) ends[i].y = ends[i - 1].y + 13;      // direct labels, kept apart
  ends.forEach(e => el('text', {x: W - m.r + 8, y: e.y + 4, class: 'dl'}, svg).textContent = e.s.short);
  const xh = el('line', {y1: m.t, y2: H - m.b, class: 'xh', visibility: 'hidden'}, svg), tip = document.createElement('div'); tip.className = 'tip'; tip.hidden = true; card.appendChild(tip);
  svg.addEventListener('pointermove', ev => { const r = svg.getBoundingClientRect(), x = x0 + ((ev.clientX - r.left) / r.width * W - m.l) / (W - m.l - m.r) * (x1 - x0), ep = Math.round(x);
    const rows = series.map(s => { const p = s.d.reduce((b, q) => Math.abs(q[0] - ep) < Math.abs(b[0] - ep) ? q : b, s.d[0] || [1e9, 0]); return s.d.length ? `<span style="color:${s.c}">■</span> ${s.short}: ${p[1].toFixed(4)} <span style="opacity:.6">(epoch ${p[0]})</span>` : null; }).filter(Boolean);
    if (!rows.length || ep < x0 - 1 || ep > x1 + 1) { tip.hidden = true; xh.setAttribute('visibility', 'hidden'); return; }
    xh.setAttribute('x1', X(ep)); xh.setAttribute('x2', X(ep)); xh.setAttribute('visibility', 'visible'); tip.innerHTML = `epoch ${ep}<br>` + rows.join('<br>'); tip.hidden = false;
    const cr = card.getBoundingClientRect(); tip.style.left = Math.min(ev.clientX - cr.left + 12, cr.width - tip.offsetWidth - 8) + 'px'; tip.style.top = (ev.clientY - cr.top + 12) + 'px'; });
  svg.addEventListener('pointerleave', () => { tip.hidden = true; xh.setAttribute('visibility', 'hidden'); });
}
async function load() {
  let D; try { D = await (await fetch('data.json', {cache: 'no-store'})).json(); } catch (e) { document.getElementById('meta').textContent = 'cannot read the server: ' + e; return; }
  const arms = D.arms, short = a => a.name.split('/')[0].replace(/^d\d+_/, ''), f = v => v == null ? '–' : (+v).toFixed(4);
  document.getElementById('meta').textContent = `${D.out} · ${arms.length} run${arms.length == 1 ? '' : 's'} · read ${new Date(D.now * 1000).toLocaleTimeString()} · refreshes every 30 s` + (D.queue ? ` · queue ${D.queue.state}${D.queue.step ? ' (' + D.queue.step + ')' : ''}: ${D.queue.done.length} done${D.queue.failed.length ? ', FAILED: ' + D.queue.failed.join(', ') : ''}` : '');
  const runs = document.getElementById('runs'); runs.innerHTML = '';
  arms.forEach((a, i) => { const c = css(C[i % C.length]); a.c = c; a.short = short(a);
    const stale = !a.done && a.typical_epoch_s && a.age_s > Math.max(900, 4 * a.typical_epoch_s);
    const state = a.done ? ['done', 'ok'] : a.stopped ? ['stopped on request', 'wn'] : stale ? [`no update for ${fmtT(a.age_s)}`, 'cr'] : a.epochs_done ? ['training', 'ok'] : ['starting', 'wn'];
    const fr = Object.keys(a.setup.frame || {}).join(' + ') || 'none';
    runs.insertAdjacentHTML('beforeend', `<div class="run"><div class="nm"><i class="sw" style="background:${c}"></i>${a.name}</div>
      <div class="bar"><i style="width:${Math.min(100, a.epochs_done / a.epochs * 100)}%;background:${c}"></i></div>
      <div class="st">epoch ${a.epochs_done} / ${a.epochs} · <span class="pill ${state[1]}">${state[0]}</span></div>
      <div class="st">${fmtT(a.typical_epoch_s)} per epoch · ${a.done ? 'finished' : 'about ' + fmtT(a.eta_s) + ' of training left'}</div>
      <div class="st">${a.setup.backend} · rules: ${fr} · last write ${fmtT(a.age_s)} ago</div>
      ${a.rescore ? `<div class="st"><span class="pill ok">rescored</span> epoch ${a.rescore.epoch}, ${a.rescore.seeds ?? '?'} seeds</div>` : ''}</div>`); });
  document.getElementById('legend').innerHTML = arms.map(a => `<span><i class="sw" style="background:${a.c}"></i>${a.short} (${a.name})</span>`).join('');
  const ch = document.getElementById('charts'); ch.innerHTML = ''; const S = k => arms.map(a => ({d: a[k].filter(p => Number.isFinite(p[1])), c: a.c, short: a.short}));
  chart(ch, 'Held-out bound', 'Nats per tree on monitor plots the run never fits. Higher is better; a fall while the fit bound rises means overfitting.', S('monitor'), {});
  chart(ch, 'Fit bound', 'The same bound on a sample of fitted plots.', S('fit'), {});
  chart(ch, 'Training loss', 'Mean loss per epoch (the first epochs are off the scale so the later ones can be read).', S('loss'), {robust: 'lo'});
  chart(ch, 'Seconds per epoch', 'Wall time; the first epoch includes compilation.', S('seconds'), {robust: 'lo'});
  const eps = [...new Set(arms.flatMap(a => Object.keys(a.checkpoints)))].sort((x, y) => x - y);
  const TIP = {E1: "Was the tree there before its first visible record? Brier score of P(exists); lower is better", E2: "Is the tree still alive after its records stop? Brier score of P(alive); lower is better",
    E3: "When a tree is gone: cut or died? Brier score of the cut share; lower is better", size: "Mean absolute error of the log diameter at hidden sapling records; lower is better (0.13 is roughly 13 % off)",
    E2_fire: "E2 where the subplot carries a fire code at that visit", E3_nbgone: "E3 where at least half of the tree's neighbours were recorded dead or cut",
    G1: "Mean absolute error of the model's median age at site trees with a measured age, in years; lower is better", G5: "Share of measured site-tree ages inside the model's 80 % interval; 0.80 is right"};
  TIP.mae_lD = TIP.size;
  const cols = [['E1', 'E1'], ['E2', 'E2'], ['E3', 'E3'], ['mae_lD', 'size'], ['E2_fire', 'E2 fire'], ['E3_nbgone', 'E3 nb gone'], ['G1', 'G1 yr'], ['G5', 'G5']];
  const rc = [['E1', 'E1'], ['E2', 'E2'], ['E3', 'E3'], ['size', 'size'], ['E2_fire', 'E2 fire'], ['E3_nbgone', 'E3 nb gone']], rs = arms.flatMap(a => [[a, a.rescore, 'held plots'], [a, a.rescore93, 'held + validation plots']].filter(x => x[1]));
  const base = arms.flatMap(a => Object.values(a.checkpoints).map(c => c.E1_base)).find(b => b != null);
  document.getElementById('e1ref').textContent = base == null ? '' : ` Always answering the observed share (the tree was there at ${(base * 100).toFixed(0)} % of these visits) would score ${(base * (1 - base)).toFixed(3)}.`;
  document.getElementById('rs').innerHTML = '<tr><th>run</th><th>scored on</th><th>epoch</th><th>seeds</th>' + rc.map(c => `<th title="${TIP[c[0]]}">${c[1]}</th>`).join('') + '<th>written</th></tr>' +
    (rs.length ? rs.map(([a, r, on]) => { return `<tr><td><i class="sw" style="display:inline-block;background:${a.c}"></i> ${a.name}</td><td>${on}</td><td>${r.epoch}</td><td>${r.seeds ?? '–'}</td>` +
      (r.mean ? rc.map(c => `<td title="sd across seeds ${r.seed_sd && r.seed_sd[c[0]] != null ? r.seed_sd[c[0]].toFixed(4) : '–'}; ${r.n && r.n[c[0]] != null ? r.n[c[0]] : '–'} instances">${f(r.mean[c[0]])}</td>`).join('') : `<td colspan="${rc.length}">rescored (${r.unread || 'values not read'})</td>`) +
      `<td>${new Date(r.written * 1000).toLocaleTimeString()}</td></tr>`; }).join('') : `<tr><td colspan="${rc.length + 5}">no run rescored yet</td></tr>`) ;
  const esc = t => String(t).replace(/[&<>]/g, ch => ({'&': '&amp;', '<': '&lt;', '>': '&gt;'}[ch]));
  const tb = k => ((D.tables || {})[k] || []).map(t => `<div style="margin-top:6px">${esc(t.title)}</div><div class="tw" style="margin:4px 0 10px"><table><tr>${t.columns.map(c => `<th>${esc(c)}</th>`).join('')}</tr>` +
    t.rows.map(r => `<tr>${r.map(x => `<td>${esc(x)}</td>`).join('')}</tr>`).join('') + '</table></div>').join('');
  document.getElementById('cmp').innerHTML = Object.entries(D.verdicts).map(([k, v]) => (v && v.kind === 'state'
    ? `<b>${esc(k)}</b>: ` + Object.entries(v.arms).map(([n, s]) => `${esc(n)} <span class="pill ${s.startsWith('not adopted') ? 'cr' : s.startsWith('both') ? 'ok' : 'wn'}">${esc(s)}</span>`).join(' · ')
    : v && v.kind === 'two_seed'
    ? `<b>${esc(k)}</b>: two trainings a side <span class="pill ${v.verdict === 'adopt' ? 'ok' : v.verdict === 'not_adopted' ? 'cr' : 'wn'}">${esc(v.verdict)}</span> · gain shown on: ${esc(v.gains.join(', ') || 'nothing')} · harm shown on: ${esc(v.harm.join(', ') || 'nothing')}`
    : v && typeof v === 'object' && v.arms
    ? `<b>${esc(k)}</b>: ` + Object.entries(v.arms).map(([n, s]) => `${esc(n)} <span class="pill ${s === 'pass' ? 'ok' : s === 'fail' ? 'cr' : 'wn'}">${esc(s)}</span>`).join(' · ') +
      ` · adopted: <b>${esc(v.adopt ?? 'none')}</b>` + (v.undecided ? ` · undecided (needs a decision): ${esc(v.undecided.join(', '))}` : '') + (v.inconclusive_bars ? ` · inconclusive bars: ${esc(v.inconclusive_bars.join(', '))}` : '')
    : `<b>${esc(k)}</b>: ${esc(JSON.stringify(v))}`) + tb(k)).join('<br>') || 'no comparison written yet';
  document.getElementById('ck').innerHTML = '<tr><th>run</th><th>epoch</th>' + cols.map(c => `<th title="${TIP[c[0]]}">${c[1]}</th>`).join('') + '</tr>' +
    (eps.length ? eps.flatMap(e => arms.filter(a => a.checkpoints[e]).map(a => `<tr><td><i class="sw" style="display:inline-block;background:${a.c}"></i> ${a.name}</td><td>${e}</td>` + cols.map(c => `<td>${f(a.checkpoints[e][c[0]])}</td>`).join('') + '</tr>')).join('') : '<tr><td colspan="10">no checkpoint scored yet</td></tr>');
}
load(); setInterval(load, 30000);
</script></body></html>"""


def strict_json(data):
    """the data as JSON a browser reads: a number that is not finite (the NaN loss of a run that came apart) becomes null. Python writes
    such a number as a bare word (NaN, Infinity), which the page's JSON.parse refuses: it then showed only 'cannot read the server'"""
    return json.dumps(json.loads(json.dumps(data, default=float), parse_constant=lambda word: None), allow_nan=False)


def serve(a):
    class H(BaseHTTPRequestHandler):
        def do_GET(s):
            if s.path.split('?')[0] in ('/', '/index.html'): body, ct = PAGE.encode(), 'text/html; charset=utf-8'
            elif s.path.split('?')[0] == '/data.json': body, ct = strict_json(collect(a.out, a.epochs)).encode(), 'application/json'
            else: s.send_error(404); return
            s.send_response(200); s.send_header('Content-Type', ct); s.send_header('Content-Length', str(len(body))); s.send_header('Cache-Control', 'no-store'); s.end_headers(); s.wfile.write(body)
        def log_message(s, *x): pass
    srv = ThreadingHTTPServer((a.host, a.port), H)
    print(f'watching {os.path.abspath(a.out)}: http://{a.host}:{a.port}  (Ctrl-C to stop; read-only)', flush=True)
    try: srv.serve_forever()
    except KeyboardInterrupt: pass


if __name__ == '__main__':
    ap = argparse.ArgumentParser(); ap.add_argument('--out', default='out'); ap.add_argument('--host', default='127.0.0.1'); ap.add_argument('--port', type=int, default=8090)
    ap.add_argument('--epochs', type=int, default=60, help='planned epochs per run (for progress and time left)'); ap.add_argument('--dump', action='store_true', help='print the data once and exit')
    a = ap.parse_args()
    print(strict_json(collect(a.out, a.epochs))[:3000]) if a.dump else serve(a)
