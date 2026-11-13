"""nimiwae92_frame.py — the D92 frame: an existing NIMIWAE frame (d90) plus the recorded disturbance and treatment years (DECISIONS.md D92 am. 3).

  python -I nimiwae92_frame.py --frame ../nimiwae_r8/d90 --truth ../truth/fia_truth_r4_d72.duckdb --out ../nimiwae_r8/d92

Data prep, no fitting. The truth DB is opened READ_ONLY. Added per slot, from the conditions of the tree's subplot at that visit (every other
column and every row as in the input frame):
  ev_d_yr    the year of a dated disturbance (DSTRBYR1-3 in 1900..2100 with DSTRBCD > 0), NULL without one
  ev_d_cont  the share of the subplot (forested conditions, as the frame's other condition shares) with a disturbance coded continuous (9999)
  ev_t_yr    the year of a dated treatment (TRTYR1-3 in 1900..2100 with TRTCD > 0), NULL without one
FIADB v9.4 2.5.38 / 2.5.44: these years are ESTIMATES ("the year in which ... is estimated to have occurred"; 9999 "if the disturbance occurs
continuously over a period of time"). They are inputs, never dates: nimiwae56.ev_channels turns them into positions in the slot's interval.
Which entry, when a subplot visit has several dated ones: the forested condition with the largest share of the subplot, then the entry number
(1 before 2 before 3, FIA's order of importance), then the lower CONDID. (subplot visit, CONDID, entry) is unique, so there are no ties.
The run summary goes to <out>/d92_frame.json."""
import sys, os; sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import argparse, json, shutil, time
import duckdb

K5 = ['statecd', 'unitcd', 'countycd', 'plot', 'subp']
EV_COLS = ['ev_d_yr', 'ev_d_cont', 'ev_t_yr']


def event_years(c):
    """one row per subplot visit with a disturbance or treatment code: ev_d_yr, ev_d_cont, ev_t_yr (weights as nimiwae_prep: the subplot share
    of forested conditions where the subplot has any, else of every condition)"""
    c.execute("""
    CREATE OR REPLACE TEMP TABLE ev AS
    WITH bw AS (SELECT STATECD statecd, UNITCD unitcd, COUNTYCD countycd, PLOT plot, SUBP subp, INVYR invyr, CONDID condid,
                       CASE WHEN sum(CASE WHEN COND_STATUS_CD = 1 THEN coalesce(SUBPCOND_PROP, 0) ELSE 0 END) OVER w > 0
                            THEN (CASE WHEN COND_STATUS_CD = 1 THEN coalesce(SUBPCOND_PROP, 0) ELSE 0 END) ELSE coalesce(SUBPCOND_PROP, 0) END wt,
                       [DSTRBCD1, DSTRBCD2, DSTRBCD3] dc, [DSTRBYR1, DSTRBYR2, DSTRBYR3] dy, [TRTCD1, TRTCD2, TRTCD3] tc, [TRTYR1, TRTYR2, TRTYR3] ty
                FROM base_subplot_cond WINDOW w AS (PARTITION BY STATECD, UNITCD, COUNTYCD, PLOT, SUBP, INVYR)),
    e AS (SELECT statecd, unitcd, countycd, plot, subp, invyr, condid, wt, rk, dc[rk] dcode, dy[rk] dyr, tc[rk] tcode, ty[rk] tyr
          FROM bw, (SELECT unnest([1, 2, 3]) rk)),
    cont AS (SELECT statecd, unitcd, countycd, plot, subp, invyr, condid, any_value(wt) wt, bool_or(dcode > 0 AND dyr = 9999) cont FROM e GROUP BY ALL)
    SELECT a.*, b.ev_d_cont FROM
      (SELECT statecd, unitcd, countycd, plot, subp, invyr,
              arg_min(dyr, struct_pack(a := -wt, b := rk, c := condid)) FILTER (WHERE dcode > 0 AND dyr BETWEEN 1900 AND 2100 AND wt > 0) ev_d_yr,
              arg_min(tyr, struct_pack(a := -wt, b := rk, c := condid)) FILTER (WHERE tcode > 0 AND tyr BETWEEN 1900 AND 2100 AND wt > 0) ev_t_yr
       FROM e GROUP BY ALL) a
      JOIN (SELECT statecd, unitcd, countycd, plot, subp, invyr, sum(wt * cont::INT) / nullif(sum(wt), 0) ev_d_cont FROM cont GROUP BY ALL) b
      USING (statecd, unitcd, countycd, plot, subp, invyr)""")
    n, u = c.execute("SELECT count(*), count(DISTINCT (statecd, unitcd, countycd, plot, subp, invyr)) FROM ev").fetchone()
    assert n == u, f'event rows are not one per subplot visit: {n} rows, {u} subplot visits'


def main():
    ap = argparse.ArgumentParser(); ap.add_argument('--frame', required=True); ap.add_argument('--truth', required=True); ap.add_argument('--out', required=True)
    a = ap.parse_args(); t0 = time.time(); os.makedirs(a.out, exist_ok=True)
    assert os.path.abspath(a.out) != os.path.abspath(a.frame), 'the output folder must not be the input frame'
    seq_path, out_seq = f'{a.frame}/seq.parquet', f'{a.out}/seq.parquet'
    c = duckdb.connect(); c.execute(f"ATTACH '{a.truth}' AS t (READ_ONLY)"); c.execute('USE t')
    have = [r[0] for r in c.execute(f"DESCRIBE SELECT * FROM read_parquet('{seq_path}')").fetchall()]
    assert not set(EV_COLS) & set(have), 'the input frame already has the event-year columns'
    event_years(c)
    c.execute(f"""COPY (SELECT q.*, ev.ev_d_yr, coalesce(ev.ev_d_cont, 0) ev_d_cont, ev.ev_t_yr FROM read_parquet('{seq_path}') q
                        LEFT JOIN ev USING ({', '.join(K5)}, invyr)) TO '{out_seq}.tmp' (FORMAT PARQUET)""")
    os.replace(f'{out_seq}.tmp', out_seq)
    for fn in sorted(os.listdir(a.frame)):
        if fn != 'seq.parquet' and (fn.endswith('.parquet') or fn.endswith('.json')): shutil.copy2(f'{a.frame}/{fn}', f'{a.out}/{fn}')
    q = lambda s: c.execute(s.replace('SEQ', f"read_parquet('{out_seq}')").replace('SRC', f"read_parquet('{seq_path}')")).fetchone()
    n_in, n_out = q('SELECT count(*) FROM SRC')[0], q('SELECT count(*) FROM SEQ')[0]
    assert n_in == n_out, f'rows changed: {n_in} -> {n_out}'
    old = ', '.join(f'"{x}"' for x in have)                                # every input column and row unchanged (compared as sets of whole rows)
    assert q(f'SELECT count(*) FROM (SELECT {old} FROM SRC EXCEPT ALL SELECT {old} FROM SEQ)')[0] == 0, 'an input column changed'
    R = dict(rows=n_out, seconds=round(time.time() - t0, 1), truth=os.path.basename(a.truth), frame=os.path.basename(os.path.normpath(a.frame)))
    R['slots_with_dated_disturbance'], R['slots_with_continuous_disturbance'], R['slots_with_dated_treatment'] = q(
        'SELECT sum((ev_d_yr IS NOT NULL)::INT), sum((ev_d_cont > 0)::INT), sum((ev_t_yr IS NOT NULL)::INT) FROM SEQ')
    R['subplot_visits'] = dict(zip(('all', 'dated_disturbance', 'continuous_disturbance', 'dated_treatment'), q(
        f"""SELECT count(*), sum((d IS NOT NULL)::INT), sum((k > 0)::INT), sum((t IS NOT NULL)::INT)
            FROM (SELECT {', '.join(K5)}, invyr, any_value(ev_d_yr) d, any_value(ev_d_cont) k, any_value(ev_t_yr) t FROM SEQ GROUP BY ALL)""")))
    json.dump(R, open(f'{a.out}/d92_frame.json', 'w'), indent=1, default=float); print(json.dumps(R, indent=1, default=float))


if __name__ == '__main__':
    main()
