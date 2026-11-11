"""nimiwae90_frame.py — the D90 frame: an existing NIMIWAE frame (d80) plus the closed-sapling and neighbour-fate columns (DECISIONS.md D90).

  python -I nimiwae90_frame.py --frame ../nimiwae_r8/d80 --truth ../truth/fia_truth_r4.duckdb --out ../nimiwae_r8/d90

Data prep, no fitting. The truth DB is opened READ_ONLY. Added per slot (every other column and every row as in the input frame):
  d90_meas   the slot of a SIZED closure (the tree's first status-0 event after its last live record): measured there (item 1; D65 am. 2)
  d90_cut    a slot after a sized closure at a microplot move, closure under 4 in, at visit +1..+3, with no graduation link by then
             (item 2; D65 am. 1 with am. 5's bar; the candidate rule is retally_audit.pairs / rule_links with AM5_PRIOR, imported)
  old_list   the tree was closed or left unrecorded at a microplot move: this slot is at or after the move (item 3; one list per visit)
  nf_{fire,wthr,biot,othr,cut}_{s,t}, nf_n_{s,t}
             neighbour fates (item 4): of the subplot's trees alive at its previous visit, counts recorded at this visit by outcome group, split
             by size at the previous visit (s: below thr_subp, t: at or above), and how many had a known outcome; the tree's own outcome left out
The run summary (counts, tree 13_1_179_28 4-3) goes to <out>/d90_frame.json."""
import sys, os; sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import argparse, json, shutil, time
import duckdb, numpy as np, pandas as pd
import retally_audit as R

K6 = ['statecd', 'unitcd', 'countycd', 'plot', 'subp', 'tree']
K5, K4 = K6[:5], K6[:4]
GROUPS = ['fire', 'wthr', 'biot', 'othr', 'cut']
NF_COLS = [f'nf_{g}_{l}' for l in ('s', 't') for g in GROUPS] + ['nf_n_s', 'nf_n_t']
CUT_MAX_IN = 4.0          # D65 am. 5: no-candidate is trusted under 4 in
CUT_VISITS = (1, 2, 3)    # D65 am. 5: tested through visit +3


def closures(c, seq_path, thr_subp):
    """sized closures of the frame's trees (s0_kind = sized), their species, visit numbers and whether the visit is a microplot move"""
    return c.execute(f"""
    WITH f AS (SELECT DISTINCT statecd, unitcd, countycd, plot, subp, tree, s0_md, s0_dia, s0_ht FROM read_parquet('{seq_path}') WHERE s0_kind = 'sized'),
    e AS (SELECT STATECD statecd, UNITCD unitcd, COUNTYCD countycd, PLOT plot, SUBP subp, TREE tree, MEASDATE md, INVYR invyr, SPCD spcd
          FROM tree_status0_events WHERE closure_kind = 'sized'),
    mv AS (SELECT DISTINCT STATECD statecd, UNITCD unitcd, COUNTYCD countycd, PLOT plot, INVYR invyr FROM procedural_breaks WHERE is_microplot_move)
    SELECT f.*, e.invyr s0_invyr, e.spcd, (mv.invyr IS NOT NULL) at_move, v.vn v0, v.md t0, m.vm
    FROM f JOIN e ON e.statecd = f.statecd AND e.unitcd = f.unitcd AND e.countycd = f.countycd AND e.plot = f.plot AND e.subp = f.subp AND e.tree = f.tree
         AND e.md = f.s0_md
    LEFT JOIN mv ON mv.statecd = f.statecd AND mv.unitcd = f.unitcd AND mv.countycd = f.countycd AND mv.plot = f.plot AND mv.invyr = e.invyr
    JOIN vv v ON v.STATECD = f.statecd AND v.UNITCD = f.unitcd AND v.COUNTYCD = f.countycd AND v.PLOT = f.plot AND v.INVYR = e.invyr
    JOIN (SELECT STATECD, UNITCD, COUNTYCD, PLOT, max(vn) vm FROM vv GROUP BY ALL) m
         ON m.STATECD = f.statecd AND m.UNITCD = f.unitcd AND m.COUNTYCD = f.countycd AND m.PLOT = f.plot""").df()


def graduation_links(c, cl):
    """per k in CUT_VISITS: the closed saplings linked (one-to-one, retally_audit.rule_links with AM5_PRIOR) to a subplot debut in (move, move + k].
    Every sized closure at a move competes for candidates (as every sapling does in am. 5); only those under 4 in get a cutoff."""
    U = {x: x.upper() for x in K4}
    hid = (cl[cl.at_move].rename(columns={**U, 'subp': 'SUBP', 'tree': 'TREE', 'spcd': 'SPCD', 's0_dia': 'd0', 's0_ht': 'h0'})
             .assign(chn=0, va=lambda d: d.v0, wood=lambda d: (d.SPCD < 300).astype(int),
                     binB=lambda d: pd.cut(d.d0, R.AM5_BINS, right=False, labels=R.AM5_LABELS).astype(str)))
    c.execute(f"CREATE OR REPLACE TEMP TABLE f AS SELECT {R.PK}, SUBP, TREE, chn, min(vn) fv FROM tc GROUP BY ALL")
    pool = c.execute(f"""SELECT r.STATECD, r.UNITCD, r.COUNTYCD, r.PLOT, r.SUBP, r.TREE dt, r.chn dc, r.SPCD sp1, r.DIA dn, r.HT hn, r.st dst, r.vn vD, r.md mdD
       FROM tc r JOIN f USING ({R.PK}, SUBP, TREE, chn) WHERE r.vn = f.fv AND r.st IN (1, 2, 3) AND r.DIA >= 5 AND (r.tpa IS NULL OR r.tpa < {R.TPA_MICRO})
         AND NOT (r.st <> 1 AND r.rc IS NOT DISTINCT FROM 4)""").df().assign(va=0, vh=0)     # the debut pool of retally_audit.no_candidate
    linked, upto = {}, set()
    for k in CUT_VISITS:
        h = hid[hid.vm >= hid.v0 + k].assign(vh=lambda d: d.v0 + k)
        m = R.rule_links(R.pairs(h, pool), R.AM5_PRIOR)
        upto |= set(map(tuple, m[R.K + ['SUBP', 'TREE']].astype(int).to_numpy()))
        linked[k] = set(upto)
    return hid, linked


def build(a):
    t0 = time.time()
    seq_path = os.path.abspath(f'{a.frame}/seq.parquet'); out_seq = f'{a.out}/seq.parquet'
    assert not os.path.exists(out_seq) or a.force, f'{out_seq} exists (--force to rebuild)'
    os.makedirs(a.out, exist_ok=True)
    c = duckdb.connect(a.truth, read_only=True); c.execute(f'SET threads = {a.threads}')
    thr = c.execute(f"SELECT DISTINCT thr_subp FROM read_parquet('{seq_path}')").fetchall()
    assert len(thr) == 1, f'one subplot tally level expected, got {thr}'; thr_subp = float(thr[0][0])
    R.prepare(c)                                                                                  # visits vv and records tc, as the audit builds them
    cl = closures(c, seq_path, thr_subp)
    hid, linked = graduation_links(c, cl)
    # item 2: the cutoff slots (tree, visit number); item 1: the measured closure slots
    rows = []
    for r in cl[cl.at_move & (cl.s0_dia < CUT_MAX_IN)].itertuples(index=False):
        key = (r.statecd, r.unitcd, r.countycd, r.plot, r.subp, r.tree)
        for k in CUT_VISITS:
            if r.v0 + k <= r.vm and key not in linked[k]: rows.append((*key, int(r.v0 + k)))
    cut = pd.DataFrame(rows, columns=K6 + ['vn'])
    c.register('cut_vn', cut)
    c.execute("""CREATE TEMP TABLE cut_k AS SELECT c.statecd, c.unitcd, c.countycd, c.plot, c.subp, c.tree, v.INVYR invyr FROM cut_vn c
                 JOIN vv v ON v.STATECD = c.statecd AND v.UNITCD = c.unitcd AND v.COUNTYCD = c.countycd AND v.PLOT = c.plot AND v.vn = c.vn""")
    # item 3: old list = closed or unrecorded at a move: the first plot visit after the tree's last live record is a move
    c.execute(f"""CREATE TEMP TABLE old_k AS
      WITH d1 AS (SELECT statecd, unitcd, countycd, plot, subp, tree, max(measdate) d1 FROM read_parquet('{seq_path}')
                  WHERE slot_kind = 'real' AND terminal_fate IN ('censored_procedural', 'censored_procedural_unrecorded') GROUP BY ALL),
      nx AS (SELECT d1.*, v.INVYR nx_invyr, v.md nx_md, row_number() OVER (PARTITION BY d1.statecd, d1.unitcd, d1.countycd, d1.plot, d1.subp, d1.tree ORDER BY v.md, v.INVYR) rk
             FROM d1 JOIN vv v ON v.STATECD = d1.statecd AND v.UNITCD = d1.unitcd AND v.COUNTYCD = d1.countycd AND v.PLOT = d1.plot AND v.md > d1.d1)
      SELECT nx.statecd, nx.unitcd, nx.countycd, nx.plot, nx.subp, nx.tree, nx.nx_md move_md FROM nx
      JOIN (SELECT DISTINCT STATECD, UNITCD, COUNTYCD, PLOT, INVYR FROM procedural_breaks WHERE is_microplot_move) m
           ON m.STATECD = nx.statecd AND m.UNITCD = nx.unitcd AND m.COUNTYCD = nx.countycd AND m.PLOT = nx.plot AND m.INVYR = nx.nx_invyr
      WHERE nx.rk = 1""")
    # item 4: neighbour fates per subplot visit, from the tree's record at the visit; the own outcome per (tree, visit) for leave-one-out
    grp = """CASE WHEN o.outcome = 'live' THEN NULL WHEN o.st = 3 OR o.ag = 80 THEN 'cut' WHEN o.ag BETWEEN 30 AND 39 THEN 'fire'
                  WHEN o.ag BETWEEN 50 AND 59 THEN 'wthr' WHEN o.ag BETWEEN 10 AND 29 OR o.ag BETWEEN 40 AND 49 THEN 'biot' ELSE 'othr' END"""
    c.execute(f"""CREATE TEMP TABLE nf_o AS
      WITH vs AS (SELECT STATECD, UNITCD, COUNTYCD, PLOT, SUBP, INVYR, MEASDATE, segment,
                         lag(INVYR) OVER (PARTITION BY STATECD, UNITCD, COUNTYCD, PLOT, SUBP, segment ORDER BY MEASDATE, INVYR) pinv FROM visit_status),
      live AS (SELECT STATECD, UNITCD, COUNTYCD, PLOT, SUBP, TREE, INVYR, DIA FROM curated_trees WHERE STATUSCD = 1 AND TPA_UNADJ > 0),
      ar AS (SELECT vs.STATECD, vs.UNITCD, vs.COUNTYCD, vs.PLOT, vs.SUBP, vs.INVYR, l.TREE, l.DIA d_prev FROM vs
             JOIN live l ON l.STATECD = vs.STATECD AND l.UNITCD = vs.UNITCD AND l.COUNTYCD = vs.COUNTYCD AND l.PLOT = vs.PLOT AND l.SUBP = vs.SUBP AND l.INVYR = vs.pinv),
      rec AS (SELECT STATECD, UNITCD, COUNTYCD, PLOT, SUBP, TREE, INVYR, STATUSCD st, AGENTCD ag, coalesce(misrecorded_death, false) mis, coalesce(rerecord_dead, false) rer
              FROM curated_trees),
      ev AS (SELECT DISTINCT STATECD, UNITCD, COUNTYCD, PLOT, SUBP, TREE, INVYR, closure_kind FROM tree_status0_events),
      o AS (SELECT ar.*, r.st, r.ag,
                   CASE WHEN r.st = 1 OR (r.st IN (2, 3) AND r.mis) THEN 'live' WHEN r.st IN (2, 3) AND NOT r.rer THEN 'gone'
                        WHEN r.st IS NULL AND e.closure_kind = 'sized' THEN 'live' END outcome
            FROM ar LEFT JOIN rec r USING (STATECD, UNITCD, COUNTYCD, PLOT, SUBP, TREE, INVYR)
                    LEFT JOIN ev e USING (STATECD, UNITCD, COUNTYCD, PLOT, SUBP, TREE, INVYR))
      SELECT o.STATECD statecd, o.UNITCD unitcd, o.COUNTYCD countycd, o.PLOT plot, o.SUBP subp, o.TREE tree, o.INVYR invyr,
             CASE WHEN o.d_prev < {thr_subp} THEN 's' ELSE 't' END lvl, {grp} g
      FROM o WHERE o.outcome IS NOT NULL""")
    agg = ', '.join([f"count(*) FILTER (WHERE lvl = '{l}' AND g = '{g}') nf_{g}_{l}" for l in ('s', 't') for g in GROUPS] +
                    [f"count(*) FILTER (WHERE lvl = '{l}') nf_n_{l}" for l in ('s', 't')])
    c.execute(f"CREATE TEMP TABLE nf_sub AS SELECT statecd, unitcd, countycd, plot, subp, invyr, {agg} FROM nf_o GROUP BY ALL")
    loo = ', '.join([f"(s.{x} - CASE WHEN w.lvl = '{x[-1]}' AND w.g = '{x[3:-2]}' THEN 1 ELSE 0 END)::INT {x}" for x in NF_COLS if not x.startswith('nf_n_')] +
                    [f"(s.{x} - CASE WHEN w.lvl = '{x[-1]}' THEN 1 ELSE 0 END)::INT {x}" for x in ('nf_n_s', 'nf_n_t')])
    on6 = ' AND '.join(f'q.{x} = w.{x}' for x in K6) + ' AND q.invyr = w.invyr'
    on5 = ' AND '.join(f'q.{x} = s.{x}' for x in K5) + ' AND q.invyr = s.invyr'
    nf_sel = ', '.join(f'coalesce(nf.{x}, 0)::INT {x}' for x in NF_COLS)
    c.execute(f"""COPY (
      WITH q AS (SELECT * FROM read_parquet('{seq_path}')),
      nf AS (SELECT q.statecd, q.unitcd, q.countycd, q.plot, q.subp, q.tree, q.invyr, {loo}
             FROM q JOIN nf_sub s ON {on5} LEFT JOIN nf_o w ON {on6})
      SELECT q.*, coalesce(q.s0_kind = 'sized' AND q.measdate = q.s0_md, false) d90_meas, (ck.tree IS NOT NULL) d90_cut,
             (ol.tree IS NOT NULL AND q.measdate >= ol.move_md) old_list, {nf_sel}
      FROM q LEFT JOIN cut_k ck USING (statecd, unitcd, countycd, plot, subp, tree, invyr)
             LEFT JOIN old_k ol USING (statecd, unitcd, countycd, plot, subp, tree)
             LEFT JOIN nf USING (statecd, unitcd, countycd, plot, subp, tree, invyr)
      ORDER BY statecd, unitcd, countycd, plot, subp, tree, invyr) TO '{out_seq}' (FORMAT parquet)""")
    for fn in sorted(os.listdir(a.frame)):                                                   # every other file of the frame, unchanged
        if fn != 'seq.parquet' and fn.endswith('.parquet'): shutil.copy2(f'{a.frame}/{fn}', f'{a.out}/{fn}')
    # summary and invariants
    q = lambda s: c.execute(s.replace('SEQ', f"read_parquet('{out_seq}')")).fetchone()
    n_in, n_out = c.execute(f"SELECT count(*) FROM read_parquet('{seq_path}')").fetchone()[0], q('SELECT count(*) FROM SEQ')[0]
    assert n_in == n_out, f'rows changed: {n_in} -> {n_out}'
    dup = q('SELECT count(*) - count(DISTINCT (statecd, unitcd, countycd, plot, subp, tree, invyr)) FROM SEQ')[0]; assert dup == 0, f'{dup} duplicate slots'
    bad_neg = q(f"SELECT count(*) FROM SEQ WHERE {' OR '.join(f'{x} < 0' for x in NF_COLS)}")[0]; assert bad_neg == 0, f'{bad_neg} negative neighbour counts'
    bad_gt = q(f"SELECT count(*) FROM SEQ WHERE {' + '.join(x for x in NF_COLS if x.endswith('_s') and not x.startswith('nf_n'))} > nf_n_s OR {' + '.join(x for x in NF_COLS if x.endswith('_t') and not x.startswith('nf_n'))} > nf_n_t")[0]
    assert bad_gt == 0, f'{bad_gt} slots with more outcomes than counted neighbours'
    cut_not_post = q("SELECT count(*) FROM SEQ WHERE d90_cut AND (slot_kind <> 'post' OR measdate <= s0_md)")[0]; assert cut_not_post == 0, f'{cut_not_post} cutoff slots not after their closure'
    meas_n, meas_trees = q("SELECT count(*), count(DISTINCT (statecd, unitcd, countycd, plot, subp, tree)) FROM SEQ WHERE d90_meas")
    meas_real = q("SELECT count(*) FROM SEQ WHERE d90_meas AND slot_kind <> 'post'")[0]; assert meas_real == 0, f'{meas_real} closure slots are not post slots'
    sized_trees = int(cl[['statecd', 'unitcd', 'countycd', 'plot', 'subp', 'tree']].drop_duplicates().shape[0])
    t43 = c.execute(f"""SELECT invyr, measdate, slot_kind, d90_meas, d90_cut, old_list, s0_dia, {', '.join(NF_COLS)} FROM read_parquet('{out_seq}')
                        WHERE statecd = 13 AND unitcd = 1 AND countycd = 179 AND plot = 28 AND subp = 4 AND tree = 3 ORDER BY measdate""").df()
    S = dict(frame=os.path.abspath(a.frame), truth=os.path.abspath(a.truth), rows=n_out, thr_subp=thr_subp,
             sized_closures=sized_trees, sized_at_move=int(cl.at_move.sum()), sized_at_move_under4=int((cl.at_move & (cl.s0_dia < CUT_MAX_IN)).sum()),
             linked_by_k={k: len(v) for k, v in linked.items()}, closure_slots_measured=int(meas_n), closure_trees_measured=int(meas_trees),
             closure_trees_without_slot=sized_trees - int(meas_trees),
             cutoff_slots=int(q('SELECT count(*) FROM SEQ WHERE d90_cut')[0]), cutoff_trees=int(q('SELECT count(DISTINCT (statecd, unitcd, countycd, plot, subp, tree)) FROM SEQ WHERE d90_cut')[0]),
             old_list_slots=int(q('SELECT count(*) FROM SEQ WHERE old_list')[0]), old_list_trees=int(q('SELECT count(DISTINCT (statecd, unitcd, countycd, plot, subp, tree)) FROM SEQ WHERE old_list')[0]),
             slots_with_neighbours=int(q('SELECT count(*) FROM SEQ WHERE nf_n_s + nf_n_t > 0')[0]),
             fire_slots=int(q('SELECT count(*) FROM SEQ WHERE nf_fire_s + nf_fire_t > 0')[0]),
             tree_13_1_179_28_4_3=json.loads(t43.to_json(orient='records', date_format='iso')), seconds=round(time.time() - t0))
    json.dump(S, open(f'{a.out}/d90_frame.json', 'w'), indent=1, default=str)
    print(json.dumps({k: v for k, v in S.items() if k != 'tree_13_1_179_28_4_3'}, indent=1, default=str)); print(t43.to_string())


if __name__ == '__main__':
    ap = argparse.ArgumentParser(); ap.add_argument('--frame', required=True); ap.add_argument('--truth', required=True); ap.add_argument('--out', required=True)
    ap.add_argument('--threads', type=int, default=6); ap.add_argument('--force', action='store_true')
    build(ap.parse_args())
