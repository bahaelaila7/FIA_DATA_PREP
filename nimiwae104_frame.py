"""nimiwae104_frame.py — the D104 frame: an existing NIMIWAE frame (d92) plus the climate at the plot (DECISIONS.md D104).

  python -I nimiwae104_frame.py --frame ../nimiwae_r8/d92 --disc PRISM_AT_PLOTS.duckdb --out ../nimiwae_r8/d104 [--check 3000]
  python -I nimiwae104_frame.py selftest

Data prep, no fitting. The climate file (CONV C20: monthly PRISM rasters averaged over the half-mile disc around a plot's public coordinates)
is opened READ_ONLY and joined by the plot's natural key. Every row, the order of the rows and every column of the input frame stay as they
are. Added per slot:
  dc_months    months in the slot's window: from the month after the tree's previous slot to the slot's own month; a tree's first slot: the
               12 months ending at its month
  dc_tm_anom   mean over the window of (tmean - the plot's normal of that calendar month), degrees C
  dc_pp_anom   sum of ppt over the window / sum of the normal ppt of the same calendar months - 1
  dc_vp_anom   mean over the window of (vpdmax - normal), hPa
  dc_pp_low    the driest 12 months that end inside the window: the lowest (sum of ppt / sum of normal ppt - 1). At a later slot these years
               reach up to 11 months into the interval before; at a first slot there is one, the window itself
  dc_vp_high   the 12 months of highest vapour demand that end inside the window: the highest mean of (vpdmax - normal), hPa
and per plot (the same on all its rows), from the normal year 1991 to 2020 of the file:
  dc_tm_n, dc_pp_n, dc_vp_n   the mean of the twelve monthly tmean normals, their ppt total, the mean of the vpdmax normals
  dc_tn_cold, dc_tx_warm      the tmin normal of the coldest calendar month, the tmax normal of the warmest
  dc_pp_season                the normal ppt of March to October
  dc_ok                       the plot has values (false: it lies off the raster, and every dc_ column but dc_months is NULL)
A plot that is not in the file, a month the file lacks inside a window, a tree with two slots in one month, a plot with part of its values:
each stops the run. --check N recomputes N slots (and those of the plots that lie partly or wholly off the raster) month by month in
Python and compares. The run summary goes to <out>/d104_frame.json."""
import sys, os; sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import argparse, json, shutil, tempfile, time
import duckdb

PLOT = ['statecd', 'unitcd', 'countycd', 'plot']
TREE = PLOT + ['subp', 'tree']
SLOT_COLUMNS = ['dc_tm_anom', 'dc_pp_anom', 'dc_vp_anom', 'dc_pp_low', 'dc_vp_high']
NORMAL_COLUMNS = ['dc_tm_n', 'dc_pp_n', 'dc_vp_n', 'dc_tn_cold', 'dc_tx_warm', 'dc_pp_season']
NEW_COLUMNS = ['dc_months'] + SLOT_COLUMNS + NORMAL_COLUMNS + ['dc_ok']
NORMAL_YEARS, FIRST_SLOT_MONTHS, SEASON = '1991 to 2020', 12, (3, 10)
NEEDED = ('ppt', 'tmin', 'tmean', 'tmax', 'vpdmax')
MONTH_NUMBER = 'year({0}) * 12 + month({0}) - 1'                      # one number per calendar month


def climate(c, seq):
    """the temp table `added`: one row per slot (tree, measdate) with the new columns. `c` has the climate file attached as d."""
    on = lambda a, b, keys: ' AND '.join(f'{a}.{k} = {b}.{k}' for k in keys)
    facts = dict(c.execute('SELECT key, value FROM d.run').fetchall())
    assert int(facts['script_version']) >= 4, f"the climate file is of extraction version {facts['script_version']}: before 4 the vpdmin / vpdmax rasters were refused"
    assert facts['normal_years'] == NORMAL_YEARS, f"the file's normal is {facts['normal_years']}, not {NORMAL_YEARS}"
    assert set(NEEDED) <= set(facts['variables'].split()), f"the file lacks a variable of {NEEDED}: {facts['variables']}"
    c.execute(f"""CREATE OR REPLACE TEMP TABLE slot AS
        SELECT {', '.join(TREE)}, measdate, {MONTH_NUMBER.format('measdate')} AS m_end,
               lag({MONTH_NUMBER.format('measdate')}) OVER (PARTITION BY {', '.join(TREE)} ORDER BY measdate) AS m_before
        FROM read_parquet('{seq}')""")
    rows, slots, undated = c.execute(f"SELECT count(*), count(DISTINCT ({', '.join(TREE)}, measdate)), count(*) FILTER (WHERE measdate IS NULL) FROM slot").fetchone()
    assert undated == 0, f'{undated} slots without a date'
    assert rows == slots, f'{rows - slots} slots share a tree and a date with another: no rule says which follows which'
    same_month = c.execute('SELECT count(*) FROM slot WHERE m_before >= m_end').fetchone()[0]
    assert same_month == 0, f'{same_month} slots lie in the month of the slot before: their window would be empty'

    c.execute(f"""CREATE OR REPLACE TEMP TABLE place AS
        SELECT f.*, p.plot_id, p.covered, p.n AS in_file
        FROM (SELECT DISTINCT {', '.join(PLOT)} FROM slot) f
        LEFT JOIN (SELECT CAST(statecd AS BIGINT) statecd, CAST(unitcd AS BIGINT) unitcd, CAST(countycd AS BIGINT) countycd, CAST(plot AS BIGINT) plot,
                          min(plot_id) AS plot_id, min(covered) AS covered, count(*) AS n FROM d.plots GROUP BY ALL) p USING ({', '.join(PLOT)})""")
    absent, twice = c.execute('SELECT count(*) FILTER (WHERE plot_id IS NULL), count(*) FILTER (WHERE in_file > 1) FROM place').fetchone()
    assert absent == 0, f'{absent} plots of the frame are not in the climate file'
    assert twice == 0, f'{twice} plots of the frame are in the climate file more than once'

    normal = lambda v: f'{v}_sum / nullif({v}_n, 0)'
    c.execute(f"""CREATE OR REPLACE TEMP TABLE normal AS
        SELECT plot_id, month, {', '.join(f'{normal(v)} AS {v}' for v in NEEDED)}, {', '.join(f'{v}_n' for v in NEEDED)}
        FROM d.normal_sums WHERE plot_id IN (SELECT plot_id FROM place)""")
    short = c.execute(f"SELECT count(*) FROM normal WHERE {' OR '.join(f'{v}_n NOT IN (0, 30)' for v in NEEDED)}").fetchone()[0]
    assert short == 0, f'{short} calendar months of a plot have a normal of other than 30 years (or none)'
    c.execute(f"""CREATE OR REPLACE TEMP TABLE plot_normal AS
        SELECT plot_id, avg(tmean) AS dc_tm_n, sum(ppt) AS dc_pp_n, avg(vpdmax) AS dc_vp_n, min(tmin) AS dc_tn_cold, max(tmax) AS dc_tx_warm,
               sum(ppt) FILTER (WHERE month BETWEEN {SEASON[0]} AND {SEASON[1]}) AS dc_pp_season,
               count(*) AS months, {' + '.join(f'count({v})' for v in NEEDED)} AS held
        FROM normal GROUP BY plot_id""")
    whole, partial = c.execute(f'SELECT count(*) FILTER (WHERE months = 12), count(*) FILTER (WHERE held NOT IN (0, {12 * len(NEEDED)})) FROM plot_normal').fetchone()
    plots = c.execute('SELECT count(*) FROM place').fetchone()[0]
    assert whole == plots, f'{plots - whole} plots lack a calendar month of the normal'
    assert partial == 0, f'{partial} plots have a normal for part of the months or variables'
    c.execute(f'CREATE OR REPLACE TEMP TABLE ok AS SELECT plot_id, held = {12 * len(NEEDED)} AS dc_ok FROM plot_normal')

    # the months of the frame's plots as anomalies, and the 12 months ending at each
    c.execute("""CREATE OR REPLACE TEMP TABLE month AS
        SELECT m.plot_id, CAST(m.year AS INTEGER) * 12 + m.month - 1 AS mn, CAST(m.tmean AS DOUBLE) - n.tmean AS tm_a, CAST(m.ppt AS DOUBLE) AS pp, n.ppt AS pp_n,
               CAST(m.vpdmax AS DOUBLE) - n.vpdmax AS vp_a
        FROM d.monthly m JOIN normal n ON n.plot_id = m.plot_id AND n.month = m.month""")
    gaps, twice = c.execute("""SELECT count(*) FILTER (WHERE months <> last - first + 1), count(*) FILTER (WHERE months <> different)
                               FROM (SELECT plot_id, count(*) AS months, count(DISTINCT mn) AS different, min(mn) AS first, max(mn) AS last FROM month GROUP BY plot_id)""").fetchone()
    assert gaps == 0 and twice == 0, f'the months of {gaps} plots have a gap, of {twice} plots a month twice'
    c.execute("""CREATE OR REPLACE TEMP TABLE year12 AS
        SELECT plot_id, mn, tm_a, pp, pp_n, vp_a,
               CASE WHEN count(pp) OVER w = 12 AND count(pp_n) OVER w = 12 THEN sum(pp) OVER w / nullif(sum(pp_n) OVER w, 0) - 1 END AS pp12,
               CASE WHEN count(vp_a) OVER w = 12 THEN avg(vp_a) OVER w END AS vp12
        FROM month WINDOW w AS (PARTITION BY plot_id ORDER BY mn ROWS BETWEEN 11 PRECEDING AND CURRENT ROW)""")     # no gaps (asserted): 12 rows are 12 months

    c.execute(f"""CREATE OR REPLACE TEMP TABLE win AS
        SELECT DISTINCT p.plot_id, s.m_end, s.m_before, coalesce(s.m_before + 1, s.m_end - {FIRST_SLOT_MONTHS - 1}) AS m_from
        FROM slot s JOIN place p USING ({', '.join(PLOT)})""")
    in_year = 'w.m_before IS NOT NULL OR y.mn = w.m_end'            # the years that count: at a first slot the one that is the window
    c.execute(f"""CREATE OR REPLACE TEMP TABLE clim AS
        SELECT w.plot_id, w.m_end, w.m_before, w.m_end - w.m_from + 1 AS dc_months, count(y.mn) AS held,
               count(y.tm_a) AS n_tm, count(y.pp) AS n_pp, count(y.pp_n) AS n_ppn, count(y.vp_a) AS n_vp,
               count(y.pp12) FILTER (WHERE {in_year}) AS n_low, count(y.vp12) FILTER (WHERE {in_year}) AS n_high,
               avg(y.tm_a) AS dc_tm_anom, sum(y.pp) / nullif(sum(y.pp_n), 0) - 1 AS dc_pp_anom, avg(y.vp_a) AS dc_vp_anom,
               min(y.pp12) FILTER (WHERE {in_year}) AS dc_pp_low, max(y.vp12) FILTER (WHERE {in_year}) AS dc_vp_high
        FROM win w LEFT JOIN year12 y ON y.plot_id = w.plot_id AND y.mn BETWEEN w.m_from AND w.m_end
        GROUP BY w.plot_id, w.m_end, w.m_before, w.m_from""")
    outside = c.execute('SELECT count(*) FROM clim WHERE held <> dc_months').fetchone()[0]
    assert outside == 0, f'{outside} windows reach outside the months the file holds for their plot'
    years = 'CASE WHEN k.m_before IS NULL THEN 1 ELSE k.dc_months END'
    wrong = c.execute(f"""SELECT count(*) FROM clim k JOIN ok USING (plot_id)
                          WHERE (ok.dc_ok AND (k.n_tm <> k.dc_months OR k.n_pp <> k.dc_months OR k.n_ppn <> k.dc_months OR k.n_vp <> k.dc_months
                                               OR k.n_low <> {years} OR k.n_high <> {years} OR k.dc_pp_anom IS NULL))
                             OR (NOT ok.dc_ok AND k.n_tm + k.n_pp + k.n_vp + k.n_low + k.n_high > 0)""").fetchone()[0]
    assert wrong == 0, f'{wrong} windows have part of their values: a plot has all of its months and years, or none'

    c.execute(f"""CREATE OR REPLACE TEMP TABLE added AS
        SELECT {', '.join('s.' + k for k in TREE)}, s.measdate, CAST(k.dc_months AS INTEGER) AS dc_months, {', '.join('k.' + x for x in SLOT_COLUMNS)},
               {', '.join('n.' + x for x in NORMAL_COLUMNS)}, ok.dc_ok
        FROM slot s JOIN place p ON {on('p', 's', PLOT)}
        JOIN clim k ON k.plot_id = p.plot_id AND k.m_end = s.m_end AND k.m_before IS NOT DISTINCT FROM s.m_before
        JOIN plot_normal n ON n.plot_id = p.plot_id JOIN ok ON ok.plot_id = p.plot_id""")
    n_added = c.execute('SELECT count(*) FROM added').fetchone()[0]
    assert n_added == rows, f'{rows} slots, {n_added} with the new columns'
    return facts


def recompute(c, n, seed=0):
    """N slots, and every slot of the plots that lie partly or wholly off the raster, recomputed month by month in Python from the file's own
    tables -> (slots checked, the largest absolute difference)"""
    import numpy as np, pandas as pd
    c.execute('CREATE OR REPLACE TEMP TABLE numbered AS SELECT a.*, p.plot_id, s.m_end, s.m_before FROM added a '
              f"JOIN slot s USING ({', '.join(TREE)}, measdate) JOIN place p USING ({', '.join(PLOT)})")
    c.execute(f'SELECT setseed({seed / 10 + 0.1})')
    picked = c.execute(f"""SELECT * FROM numbered WHERE plot_id IN (SELECT plot_id FROM place WHERE covered < 0.999)
                           UNION SELECT * FROM (SELECT * FROM numbered ORDER BY hash({', '.join(TREE)}, measdate, {seed}) LIMIT {int(n)})""").df()
    plots = sorted(int(p) for p in picked.plot_id.unique())
    c.register('picked_plots', pd.DataFrame(dict(plot_id=plots)))
    months = c.execute("""SELECT m.plot_id, CAST(m.year AS INTEGER) AS year, CAST(m.month AS INTEGER) AS month, CAST(m.tmean AS DOUBLE) AS tmean, CAST(m.ppt AS DOUBLE) AS ppt,
                                 CAST(m.vpdmax AS DOUBLE) AS vpdmax FROM d.monthly m JOIN picked_plots USING (plot_id)""").df()
    sums = c.execute('SELECT s.* FROM d.normal_sums s JOIN picked_plots USING (plot_id)').df()
    value = {(int(r.plot_id), int(r.year) * 12 + int(r.month) - 1): (r.tmean, r.ppt, r.vpdmax) for r in months.itertuples()}
    normal = {(int(r.plot_id), int(r.month)): {v: (getattr(r, v + '_sum') / getattr(r, v + '_n') if getattr(r, v + '_n') else float('nan')) for v in NEEDED} for r in sums.itertuples()}

    def year_ending(plot, month):
        span = range(month - 11, month + 1)
        rain, usual, demand = (np.array([f(m) for m in span]) for f in (lambda m: value[plot, m][1], lambda m: normal[plot, m % 12 + 1]['ppt'],
                                                                         lambda m: value[plot, m][2] - normal[plot, m % 12 + 1]['vpdmax']))
        return rain.sum() / usual.sum() - 1, demand.mean()

    worst = 0.0
    for r in picked.itertuples():
        plot, last, first_slot = int(r.plot_id), int(r.m_end), bool(pd.isna(r.m_before))
        span = range(last - 11, last + 1) if first_slot else range(int(r.m_before) + 1, last + 1)
        of_year = [normal[plot, m] for m in range(1, 13)]
        normals = dict(dc_tm_n=np.mean([x['tmean'] for x in of_year]), dc_pp_n=np.sum([x['ppt'] for x in of_year]), dc_vp_n=np.mean([x['vpdmax'] for x in of_year]),
                       dc_tn_cold=np.min([x['tmin'] for x in of_year]), dc_tx_warm=np.max([x['tmax'] for x in of_year]),
                       dc_pp_season=np.sum([normal[plot, m]['ppt'] for m in range(SEASON[0], SEASON[1] + 1)]))
        years = [year_ending(plot, last)] if first_slot else [year_ending(plot, m) for m in span]
        want = dict(dc_months=len(span), dc_tm_anom=np.mean([value[plot, m][0] - normal[plot, m % 12 + 1]['tmean'] for m in span]),
                    dc_pp_anom=np.sum([value[plot, m][1] for m in span]) / np.sum([normal[plot, m % 12 + 1]['ppt'] for m in span]) - 1,
                    dc_vp_anom=np.mean([value[plot, m][2] - normal[plot, m % 12 + 1]['vpdmax'] for m in span]),
                    dc_pp_low=min(y[0] for y in years), dc_vp_high=max(y[1] for y in years), **normals)
        has = not any(np.isnan(float(want[x])) for x in SLOT_COLUMNS + NORMAL_COLUMNS)
        assert bool(r.dc_ok) == has, f'dc_ok {r.dc_ok} at plot {plot}, month {last}: recomputed {has}'
        for name, wanted in want.items():
            got = getattr(r, name)
            if name != 'dc_months' and not has:
                assert pd.isna(got), f'{name} = {got} at a plot without values'
                continue
            assert abs(float(got) - float(wanted)) <= 1e-9 * max(1.0, abs(float(wanted))), f'{name} at plot {plot}, month {last}: {got} against {wanted} recomputed'
            worst = max(worst, abs(float(got) - float(wanted)))
    return len(picked), worst


def build(frame, disc, out, check=3000, log=print):
    t0 = time.time(); os.makedirs(out, exist_ok=True)
    assert os.path.abspath(out) != os.path.abspath(frame), 'the output folder must not be the input frame'
    seq, out_seq = f'{frame}/seq.parquet', f'{out}/seq.parquet'
    c = duckdb.connect(); c.execute(f"ATTACH '{disc}' AS d (READ_ONLY)"); c.execute(f"SET temp_directory = '{out}/.duckdb_tmp'"); c.execute('SET preserve_insertion_order = true')
    have = [r[0] for r in c.execute(f"DESCRIBE SELECT * FROM read_parquet('{seq}')").fetchall()]
    assert not set(NEW_COLUMNS) & set(have), 'the input frame already has the columns of the climate at the plot'
    assert 'file_row_number' not in have
    facts = climate(c, seq)
    checked, worst = recompute(c, check) if check else (0, None)
    c.execute(f"""COPY (SELECT q.* EXCLUDE (file_row_number), {', '.join('a.' + x for x in NEW_COLUMNS)}
                        FROM read_parquet('{seq}', file_row_number = true) q JOIN added a USING ({', '.join(TREE)}, measdate)
                        ORDER BY q.file_row_number) TO '{out_seq}.tmp' (FORMAT PARQUET)""")
    os.replace(f'{out_seq}.tmp', out_seq)
    shutil.rmtree(f'{out}/.duckdb_tmp', ignore_errors=True)
    for name in sorted(os.listdir(frame)):
        if name != 'seq.parquet' and (name.endswith('.parquet') or name.endswith('.json')): shutil.copy2(f'{frame}/{name}', f'{out}/{name}')
    q = lambda s: c.execute(s.replace('SEQ', f"read_parquet('{out_seq}')").replace('SRC', f"read_parquet('{seq}')")).fetchone()
    n_in, n_out = q('SELECT count(*) FROM SRC')[0], q('SELECT count(*) FROM SEQ')[0]
    assert n_in == n_out, f'rows changed: {n_in} -> {n_out}'
    now = [r[0] for r in c.execute(f"DESCRIBE SELECT * FROM read_parquet('{out_seq}')").fetchall()]
    assert now == have + NEW_COLUMNS, 'the columns of the new frame are not the input\'s followed by the new ones'
    old = ', '.join(f'"{x}"' for x in have)                                # every input column and row unchanged (compared as sets of whole rows)
    assert q(f'SELECT count(*) FROM (SELECT {old} FROM SRC EXCEPT ALL SELECT {old} FROM SEQ)')[0] == 0, 'an input column changed'
    key = ', '.join(TREE + ['invyr', 'measdate'])
    moved = c.execute(f"""SELECT count(*) FROM (SELECT file_row_number AS row_at, {key} FROM read_parquet('{seq}', file_row_number = true)) a
                          JOIN (SELECT file_row_number AS row_at, {key} FROM read_parquet('{out_seq}', file_row_number = true)) b USING (row_at)
                          WHERE ({', '.join('a.' + k for k in TREE + ['invyr', 'measdate'])}) IS DISTINCT FROM ({', '.join('b.' + k for k in TREE + ['invyr', 'measdate'])})""").fetchone()[0]
    assert moved == 0, f'{moved} rows are not where they were in the input frame'
    per_plot = q(f"SELECT count(*) FROM (SELECT {', '.join(PLOT)} FROM SEQ GROUP BY ALL HAVING {' OR '.join(f'count(DISTINCT {x}) > 1' for x in NORMAL_COLUMNS + ['dc_ok'])})")[0]
    assert per_plot == 0, f'{per_plot} plots carry more than one value of a normal'
    R = dict(rows=n_out, seconds=round(time.time() - t0, 1), frame=os.path.basename(os.path.normpath(frame)), climate_file=os.path.basename(disc),
             climate_file_facts={k: facts.get(k) for k in ('script_version', 'normal_years', 'radius_m', 'plots', 'plots_sha256', 'variables')},
             first_slot_months=FIRST_SLOT_MONTHS, season=list(SEASON), recomputed=dict(slots=checked, largest_difference=worst))
    R['plots'], R['plots_without_values'], R['rows_without_values'] = q(
        f"SELECT count(DISTINCT ({', '.join(PLOT)})), count(DISTINCT ({', '.join(PLOT)})) FILTER (WHERE NOT dc_ok), count(*) FILTER (WHERE NOT dc_ok) FROM SEQ")
    R['first_slots'], R['months_later_slots'] = q('SELECT count(*) FILTER (WHERE dc_months = 12), 0 FROM SEQ')[0], dict(zip(('min', 'median', 'max'), q(
        f"""SELECT min(dc_months), median(dc_months), max(dc_months) FROM (SELECT dc_months, row_number() OVER (PARTITION BY {', '.join(TREE)} ORDER BY measdate) AS i FROM SEQ) WHERE i > 1""")))
    R['first_slots'] = q(f"SELECT count(*) FROM (SELECT row_number() OVER (PARTITION BY {', '.join(TREE)} ORDER BY measdate) AS i FROM SEQ) WHERE i = 1")[0]
    R['train_rows'] = {x: dict(zip(('mean', 'sd', 'min', 'max'), q(f"SELECT avg({x}), stddev({x}), min({x}), max({x}) FROM SEQ WHERE split = 'train'"))) for x in SLOT_COLUMNS + NORMAL_COLUMNS}
    if {'tm_anom', 'pp_anom', 'vp_anom', 'tm_n', 'pp_n', 'vp_n'} <= set(have):                # reported: how the disc's values go with the ecoregion's
        R['correlation_with_ecoregion'] = dict(zip(('tm_anom', 'pp_anom', 'vp_anom', 'tm_n', 'pp_n', 'vp_n'), q(
            'SELECT corr(dc_tm_anom, tm_anom), corr(dc_pp_anom, pp_anom), corr(dc_vp_anom, vp_anom), corr(dc_tm_n, tm_n), corr(dc_pp_n, pp_n), corr(dc_vp_n, vp_n) FROM SEQ')))
    json.dump(R, open(f'{out}/d104_frame.json', 'w'), indent=1, default=float); log(json.dumps(R, indent=1, default=float))
    return R


def selftest():
    """a made climate file and a made frame with known answers; then the faults that must stop a run"""
    import datetime as dt, numpy as np, pandas as pd
    work = tempfile.mkdtemp(prefix='nimiwae104_')
    try:
        def climate_file(path, plots, months, without=(), version='4'):
            """plots: ids; months: (plot_id, year, month) -> (tmean, ppt, vpdmax); normal of calendar month m: tmean m, ppt 10 * m, vpdmax 2 * m, tmin m - 5, tmax m + 5"""
            c = duckdb.connect(path)
            c.execute('CREATE TABLE plots (plot_id INTEGER, statecd INTEGER, unitcd INTEGER, countycd INTEGER, plot INTEGER, lat DOUBLE, lon DOUBLE, first_month VARCHAR, last_month VARCHAR, cells SMALLINT, covered DOUBLE)')
            c.execute('CREATE TABLE monthly (plot_id INTEGER, year SMALLINT, month TINYINT, ' + ', '.join(f'{v} DECIMAL(8,3), {v}_sd DECIMAL(8,3)' for v in ('ppt', 'tmin', 'tmean', 'tmax', 'tdmean', 'vpdmin', 'vpdmax')) + ')')
            c.execute('CREATE TABLE normal_sums (month TINYINT, plot_id INTEGER, ' + ', '.join(f'{v}_n SMALLINT, {v}_sum DOUBLE, {v}_sum2 DOUBLE, {v}_within DOUBLE' for v in NEEDED) + ')')
            c.execute('CREATE TABLE run (key VARCHAR, value VARCHAR)')
            c.executemany('INSERT INTO run VALUES (?, ?)', [('script_version', version), ('normal_years', NORMAL_YEARS), ('variables', 'ppt tmin tmean tmax tdmean vpdmin vpdmax'), ('radius_m', '804.672')])
            for p in plots:
                c.execute('INSERT INTO plots VALUES (?, 1, 1, 1, ?, 30.0, -85.0, NULL, NULL, 4, ?)', [p, 100 + p, 0.0 if p in without else 1.0])
                for m in range(1, 13):
                    n = 0 if p in without else 30
                    usual = dict(ppt=10.0 * m, tmin=m - 5.0, tmean=float(m), tmax=m + 5.0, vpdmax=2.0 * m)
                    c.execute('INSERT INTO normal_sums VALUES (?, ?, ' + ', '.join('?, ?, 0, 0' for _ in NEEDED) + ')', [m, p] + [x for v in NEEDED for x in (n, n * usual[v])])
            for (p, year, month), (tmean, ppt, vpdmax) in months.items():
                gone = p in without
                c.execute('INSERT INTO monthly (plot_id, year, month, tmean, ppt, vpdmax) VALUES (?, ?, ?, ?, ?, ?)', [p, year, month] + ([None] * 3 if gone else [tmean, ppt, vpdmax]))
            c.close()

        def frame(path, slots):
            """slots: (plot, tree, date); written in the order given, with a column that says where each row was"""
            os.makedirs(path, exist_ok=True)
            rows = pd.DataFrame([dict(statecd=1, unitcd=1, countycd=1, plot=100 + p, subp=1, tree=t, invyr=d.year, measdate=d, was_at=i, split='train') for i, (p, t, d) in enumerate(slots)])
            rows['measdate'] = pd.to_datetime(rows.measdate).dt.date
            duckdb.connect().execute(f"COPY (SELECT * REPLACE (CAST(measdate AS DATE) AS measdate) FROM rows) TO '{path}/seq.parquet' (FORMAT PARQUET)")
            json.dump({}, open(f'{path}/other.json', 'w'))

        # plot 0: every month at its normal but 2003, where it rained half and vpdmax stood 3 hPa higher, and June 2005, 4 degrees warmer.
        # plot 1: off the raster. plot 2: at its normal throughout
        months = {}
        for p in (0, 1, 2):
            for number in range(1999 * 12, 2008 * 12):
                year, month = number // 12, number % 12 + 1
                dry = p == 0 and year == 2003
                months[p, year, month] = (month + (4.0 if (p, year, month) == (0, 2005, 6) else 0.0), 10.0 * month * (0.5 if dry else 1.0), 2.0 * month + (3.0 if dry else 0.0))
        climate_file(f'{work}/disc.duckdb', (0, 1, 2), months, without=(1,))
        d = dt.date
        slots = [(2, 1, d(2006, 5, 20)), (0, 1, d(2000, 3, 15)), (0, 1, d(2005, 6, 2)), (0, 2, d(2005, 6, 2)), (1, 1, d(2001, 7, 1)), (0, 1, d(2007, 6, 30)), (2, 1, d(2001, 5, 20)), (1, 1, d(2006, 7, 9))]
        frame(f'{work}/in', slots)
        R = build(f'{work}/in', f'{work}/disc.duckdb', f'{work}/out', check=100, log=lambda *x: None)
        got = pd.read_parquet(f'{work}/out/seq.parquet')
        assert list(got['was_at']) == list(range(len(slots))) and os.path.exists(f'{work}/out/other.json') and R['recomputed']['slots'] == len(slots)
        row = lambda p, t, date: got[(got['plot'] == 100 + p) & (got.tree == t) & (pd.to_datetime(got.measdate) == pd.Timestamp(date))].iloc[0]
        near = lambda a, b: abs(a - b) < 1e-9
        first = row(0, 1, d(2000, 3, 15))                         # a first slot: the 12 months to March 2000, all at their normal
        assert first.dc_months == 12 and near(first.dc_tm_anom, 0) and near(first.dc_pp_anom, 0) and near(first.dc_pp_low, 0) and near(first.dc_vp_high, 0) and first.dc_ok
        later = row(0, 1, d(2005, 6, 2))                          # April 2000 to June 2005: 63 months, 2003 dry, June 2005 warm
        rain = sum(10.0 * (n % 12 + 1) * (0.5 if n // 12 == 2003 else 1.0) for n in range(2000 * 12 + 3, 2005 * 12 + 6))
        usual = sum(10.0 * (n % 12 + 1) for n in range(2000 * 12 + 3, 2005 * 12 + 6))
        assert later.dc_months == 63 and near(later.dc_tm_anom, 4.0 / 63) and near(later.dc_pp_anom, rain / usual - 1) and near(later.dc_vp_anom, 3.0 * 12 / 63)
        assert near(later.dc_pp_low, -0.5) and near(later.dc_vp_high, 3.0)                # the calendar year 2003 is one of the years that end inside
        other = row(0, 2, d(2005, 6, 2))                          # another tree of the plot, first seen then: its window is the 12 months to June 2005
        assert other.dc_months == 12 and near(other.dc_tm_anom, 4.0 / 12) and near(other.dc_pp_anom, 0) and near(other.dc_pp_low, 0) and near(other.dc_vp_high, 0)
        last = row(0, 1, d(2007, 6, 30))                          # July 2005 to June 2007: nothing left of 2003 or of June 2005
        assert last.dc_months == 24 and near(last.dc_tm_anom, 0) and near(last.dc_pp_low, 0) and near(last.dc_vp_high, 0)
        assert near(first.dc_tm_n, 6.5) and near(first.dc_pp_n, 780.0) and near(first.dc_vp_n, 13.0) and near(first.dc_tn_cold, -4.0) and near(first.dc_tx_warm, 17.0) and near(first.dc_pp_season, 520.0)
        off = got[got['plot'] == 101]                                # the plot off the raster: no value, the months counted
        assert not off.dc_ok.any() and off[SLOT_COLUMNS + NORMAL_COLUMNS].isna().all().all() and list(off.dc_months) == [12, 60]
        assert got[got['plot'] != 101].dc_ok.all() and got[got['plot'] != 101][SLOT_COLUMNS + NORMAL_COLUMNS].notna().all().all()
        usual = row(2, 1, d(2006, 5, 20))
        assert usual.dc_months == 60 and all(near(usual[x], 0) for x in SLOT_COLUMNS)

        def stops(text, **change):
            """the same build with one fault must stop with this message"""
            use = dict(slots=slots, plots=(0, 1, 2), months=months, without=(1,), version='4'); use.update(change)
            tag = f'{work}/fault{stops.n}'; stops.n += 1
            climate_file(f'{tag}.duckdb', use['plots'], use['months'], use['without'], use['version']); frame(f'{tag}_in', use['slots'])
            try: build(f'{tag}_in', f'{tag}.duckdb', f'{tag}_out', check=0, log=lambda *x: None)
            except AssertionError as error:
                assert text in str(error), f'stopped with another message: {error}'
                assert not os.path.exists(f'{tag}_out/seq.parquet'), 'a frame was written although the build stopped'
                return
            raise AssertionError(f'the build did not stop: {text}')
        stops.n = 0
        stops('are not in the climate file', plots=(0, 1), months={k: v for k, v in months.items() if k[0] != 2})
        stops('reach outside the months', slots=slots + [(2, 9, d(1999, 6, 1))])                       # a first slot five months into the file
        stops('reach outside the months', months={k: v for k, v in months.items() if k[:2] != (0, 2007)})
        stops('have a gap', months={k: v for k, v in months.items() if k != (2, 2002, 5)})
        stops('share a tree and a date', slots=slots + [slots[0]])
        stops('lie in the month of the slot before', slots=slots + [(2, 1, d(2006, 5, 28))])
        stops('part of their values', months={**months, (0, 2001, 4): (None, None, None)})
        stops('before 4', version='3')
        frame(f'{work}/again_in', slots)
        build(f'{work}/again_in', f'{work}/disc.duckdb', f'{work}/again_out', check=0, log=lambda *x: None)
        again = pd.read_parquet(f'{work}/again_out/seq.parquet')
        assert again.equals(got), 'two builds of the same input differ'
        print(f'selftest PASS: the made windows and normals, the plot off the raster, the order of the rows, {stops.n} faults that stop a run, two builds alike')
    finally:
        shutil.rmtree(work, ignore_errors=True)


def main():
    if sys.argv[1:] == ['selftest']: return selftest()
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument('--frame', required=True); ap.add_argument('--disc', required=True, help='prism_at_plots.duckdb'); ap.add_argument('--out', required=True)
    ap.add_argument('--check', type=int, default=3000, help='slots recomputed month by month in Python (0: none)')
    a = ap.parse_args()
    build(a.frame, a.disc, a.out, a.check)


if __name__ == '__main__':
    main()
