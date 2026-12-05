"""D105: what the stand shows at a visit, for every tree and visit: the seedlings counted on the microplots, the stand's age and size
classes, and the other trees under 5 in. From the truth database and the frame's own measured records. The columns (prefix st_) are
what the open test nimiwae105_open.py reads and what the frame `d105` adds to `d104`.

  seedlings  SEEDLING.TREECOUNT_CALC by species and condition on a microplot: live stems under 1.0 in DIA, conifers from 6 in tall,
             hardwoods from 12 in (FIADB guide 3.9.13). Capped at 6 a record, because before field manual 2.0 a 6 stood for six or
             more (3.9.21), and summed over the microplot's conditions. A forested microplot without a record has none. Unknown: a
             microplot without forest, and a state's inventory year in which fewer than 40 % of the forested microplots carry a record
             (Georgia 1997: 20 %; every other state and year: 51 % or more).
  stand      COND.STDAGE (2.5.18: the field's stand age; 0 on nonstocked land) as the mean over the subplot's forest conditions weighted
             by their share of the subplot, STDSZCD and FLDSZCD (2.5.19, 2.5.20: 1 large, 2 medium, 3 small, 5 nonstocked) of the
             forest condition with the largest share (two with the same share: the larger code; 23 subplot visits of R4): the frame's
             own weights (nimiwae_prep.py)
  small      the frame's measured records under 5 in at the visit, the tree's own left out: on its subplot, and on the plot's others

  st_seed_same_own, st_seed_all_own   seedlings of the tree's species / of all species on its own subplot's microplot
  st_seed_same_oth, st_seed_all_oth   the same as a mean over the plot's OTHER counted microplots; st_micro_oth: how many those are
  st_age, st_stdsz, st_fldsz          the stand at the visit
  st_small_n_sub, st_small_dia_sub, st_small_same_n_sub, st_small_same_dia_sub     the other trees under 5 in on the subplot: how many,
                                      their mean diameter; of all species, and of the tree's
  st_small_n_oth, st_small_dia_oth, st_small_same_n_oth, st_small_same_dia_oth     the same on the plot's other subplots

  python -I nimiwae105_frame.py FRAME_IN TRUTH.duckdb FRAME_OUT     FRAME_IN's seq.parquet with the columns; every row, the order of the
                                                                   rows and every column of FRAME_IN unchanged; the other files copied
  python -I nimiwae105_frame.py --check FRAME TRUTH.duckdb [N]      N rows of FRAME (default 3000) recomputed by another route (SQL on
                                                                   the truth database and on the frame's own records), every column
  python -I nimiwae105_frame.py --selftest"""
import json, os, shutil, sys, time
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import numpy as np, pandas as pd

TREE_KEY = ['statecd', 'unitcd', 'countycd', 'plot', 'subp', 'tree']
PLOT, SUBPLOT = TREE_KEY[:4] + ['invyr'], TREE_KEY[:5] + ['invyr']
SEED_CAP, SEED_YEAR_SHARE, SMALL_IN = 6, 0.40, 5.0
COLUMNS = ['st_seed_same_own', 'st_seed_all_own', 'st_seed_same_oth', 'st_seed_all_oth', 'st_micro_oth', 'st_age', 'st_stdsz', 'st_fldsz',
           'st_small_n_sub', 'st_small_dia_sub', 'st_small_same_n_sub', 'st_small_same_dia_sub', 'st_small_n_oth', 'st_small_dia_oth', 'st_small_same_n_oth', 'st_small_same_dia_oth']

SQL_VISITS = """
WITH bc AS (SELECT STATECD statecd, UNITCD unitcd, COUNTYCD countycd, PLOT plot, SUBP subp, INVYR invyr, COND_STATUS_CD cs,
                   coalesce(SUBPCOND_PROP, 0) sp, coalesce(MICRCOND_PROP, 0) mp, STDAGE, STDSZCD, FLDSZCD
            FROM main.base_subplot_cond WHERE SUBP <= 4)
SELECT statecd, unitcd, countycd, plot, subp, invyr,
       sum(CASE WHEN cs = 1 THEN mp ELSE 0 END) micro_forest,
       sum(sp * STDAGE) FILTER (WHERE cs = 1 AND STDAGE IS NOT NULL) / nullif(sum(sp) FILTER (WHERE cs = 1 AND STDAGE IS NOT NULL), 0) st_age,
       arg_max(STDSZCD, struct_pack(w := sp, v := STDSZCD)) FILTER (WHERE cs = 1 AND STDSZCD IS NOT NULL) st_stdsz,
       arg_max(FLDSZCD, struct_pack(w := sp, v := FLDSZCD)) FILTER (WHERE cs = 1 AND FLDSZCD IS NOT NULL) st_fldsz
FROM bc GROUP BY ALL"""
SQL_SEEDLINGS = f"""
SELECT STATECD statecd, UNITCD unitcd, COUNTYCD countycd, PLOT plot, SUBP subp, INVYR invyr, SPCD spcd, sum(least(TREECOUNT_CALC, {SEED_CAP})) seedlings
FROM main.SEEDLING WHERE TREECOUNT_CALC IS NOT NULL AND SUBP <= 4 GROUP BY ALL"""


def truth_tables(truth):
    """truth: the truth database's path, or an open connection -> (visits, seedlings).
    visits: one row per subplot visit: micro_forest (the forested share of its microplot), st_age, st_stdsz, st_fldsz, and counted (its
    seedlings are known). seedlings: one row per subplot visit and species that has any."""
    import duckdb
    con = duckdb.connect(truth, read_only=True) if isinstance(truth, str) else truth
    visits, seedlings = con.execute(SQL_VISITS).fetchdf(), con.execute(SQL_SEEDLINGS).fetchdf()
    assert not visits.duplicated(SUBPLOT).any() and not seedlings.duplicated(SUBPLOT + ['spcd']).any()
    forested = visits[visits.micro_forest > 0].merge(seedlings[SUBPLOT].drop_duplicates().assign(_any=1.0), on=SUBPLOT, how='left')
    by_year = forested.assign(_any=forested._any.fillna(0.0)).groupby(['statecd', 'invyr'])._any.mean().rename('_year_share').reset_index()
    visits = visits.merge(by_year, on=['statecd', 'invyr'], how='left')
    visits['counted'] = (visits.micro_forest > 0) & (visits._year_share >= SEED_YEAR_SHARE)
    return visits.drop(columns='_year_share'), seedlings


def stand_columns(slots, records, visits, seedlings):
    """slots: one row per tree and visit (TREE_KEY, invyr, spcd), any index; records: the measured records of the same plots (TREE_KEY,
    invyr, spcd, dia) -> the COLUMNS for every row of slots, in its order and with its index"""
    assert not slots.duplicated(TREE_KEY + ['invyr']).any(), 'a tree has two rows at one visit'
    out = slots[TREE_KEY + ['invyr', 'spcd']].reset_index(drop=True)
    same, total = lambda key: key + ['spcd'], lambda table, key, column: table.groupby(key, sort=False)[column].sum().reset_index()
    take = lambda table, key, column, name: out[key].merge(table.rename(columns={column: name}), on=key, how='left', validate='many_to_one')[name].fillna(0.0).to_numpy()

    # the stand, and whether the own microplot's seedlings are known
    own = out[SUBPLOT].merge(visits[SUBPLOT + ['counted', 'st_age', 'st_stdsz', 'st_fldsz']], on=SUBPLOT, how='left', validate='many_to_one')
    counted_own = own.counted.fillna(False).to_numpy(bool)
    for column in ('st_age', 'st_stdsz', 'st_fldsz'): out[column] = own[column].to_numpy(float)

    # seedlings: of counted microplots only
    known = seedlings.merge(visits.loc[visits.counted, SUBPLOT], on=SUBPLOT)
    plot_microplots = take(visits[visits.counted].groupby(PLOT, sort=False).size().rename('n').reset_index(), PLOT, 'n', '_n')
    others = plot_microplots - counted_own
    for which, key_of in (('same', same), ('all', lambda key: key)):
        on_subplot, on_plot = take(total(known, key_of(SUBPLOT), 'seedlings'), key_of(SUBPLOT), 'seedlings', '_s'), take(total(known, key_of(PLOT), 'seedlings'), key_of(PLOT), 'seedlings', '_p')
        out[f'st_seed_{which}_own'] = np.where(counted_own, on_subplot, np.nan)
        out[f'st_seed_{which}_oth'] = np.where(others > 0, (on_plot - np.where(counted_own, on_subplot, 0.0)) / np.maximum(others, 1), np.nan)
    out['st_micro_oth'] = others

    # the other trees under 5 in: the visit's measured records less the tree's own
    small = records.loc[records.dia.notna() & (records.dia < SMALL_IN), TREE_KEY + ['invyr', 'spcd', 'dia']].assign(_n=1.0)
    assert not small.duplicated(TREE_KEY + ['invyr']).any(), 'a tree has two records at one visit'
    mine = out[TREE_KEY + ['invyr']].merge(small[TREE_KEY + ['invyr', 'dia']], on=TREE_KEY + ['invyr'], how='left', validate='one_to_one').dia.to_numpy(float)
    my_n, my_dia = (~np.isnan(mine)).astype(float), np.nan_to_num(mine, nan=0.0)
    for which, key_of in (('small', lambda key: key), ('small_same', same)):
        n_subplot, dia_subplot = (take(total(small, key_of(SUBPLOT), column), key_of(SUBPLOT), column, '_x') for column in ('_n', 'dia'))
        n_plot, dia_plot = (take(total(small, key_of(PLOT), column), key_of(PLOT), column, '_x') for column in ('_n', 'dia'))
        for place, n, dia in (('sub', n_subplot - my_n, dia_subplot - my_dia), ('oth', n_plot - n_subplot, dia_plot - dia_subplot)):
            out[f'st_{which}_n_{place}'] = n
            out[f'st_{which}_dia_{place}'] = np.where(n > 0, dia / np.maximum(n, 1), np.nan)
    return out[COLUMNS].set_index(slots.index)


def selftest():
    import duckdb
    con = duckdb.connect()
    key = dict(STATECD=1, UNITCD=1, COUNTYCD=1, PLOT=1)
    # plot 1 at 2000: subplot 1 half forest (stand age 20, large) and half water; 2 all forest in two conditions (ages 10 and 40 by 0.25 and 0.75; small, medium); 3 nonforest; 4 forest
    conditions = pd.DataFrame([dict(SUBP=1, CONDID=1, COND_STATUS_CD=1, SUBPCOND_PROP=0.5, MICRCOND_PROP=1.0, STDAGE=20, STDSZCD=1, FLDSZCD=1),
                               dict(SUBP=1, CONDID=2, COND_STATUS_CD=3, SUBPCOND_PROP=0.5, MICRCOND_PROP=0.0, STDAGE=None, STDSZCD=None, FLDSZCD=None),
                               dict(SUBP=2, CONDID=1, COND_STATUS_CD=1, SUBPCOND_PROP=0.25, MICRCOND_PROP=0.0, STDAGE=10, STDSZCD=3, FLDSZCD=3),
                               dict(SUBP=2, CONDID=3, COND_STATUS_CD=1, SUBPCOND_PROP=0.75, MICRCOND_PROP=1.0, STDAGE=40, STDSZCD=2, FLDSZCD=2),
                               dict(SUBP=3, CONDID=2, COND_STATUS_CD=2, SUBPCOND_PROP=1.0, MICRCOND_PROP=1.0, STDAGE=None, STDSZCD=None, FLDSZCD=None),
                               dict(SUBP=4, CONDID=1, COND_STATUS_CD=1, SUBPCOND_PROP=1.0, MICRCOND_PROP=1.0, STDAGE=20, STDSZCD=1, FLDSZCD=1)]).assign(INVYR=2000, **key)
    # a state's year without seedling counts: state 2, 2000: three forested microplots, one record (33 % < 40 %)
    uncounted = pd.DataFrame([dict(STATECD=2, UNITCD=1, COUNTYCD=1, PLOT=1, SUBP=s, CONDID=1, COND_STATUS_CD=1, SUBPCOND_PROP=1.0, MICRCOND_PROP=1.0, STDAGE=5, STDSZCD=3, FLDSZCD=3, INVYR=2000) for s in (1, 2, 3)])
    base_subplot_cond = pd.concat([conditions, uncounted], ignore_index=True)
    # seedlings: subplot 1: 4 of species 131 and 9 of 802 (capped at 6); subplot 2: 131 in two conditions, 2 and 7 (2 + 6); subplot 4: none. State 2: one record
    SEEDLING = pd.DataFrame([dict(SUBP=1, CONDID=1, SPCD=131, TREECOUNT_CALC=4), dict(SUBP=1, CONDID=1, SPCD=802, TREECOUNT_CALC=9), dict(SUBP=2, CONDID=1, SPCD=131, TREECOUNT_CALC=2),
                             dict(SUBP=2, CONDID=3, SPCD=131, TREECOUNT_CALC=7)]).assign(INVYR=2000, **key)
    SEEDLING = pd.concat([SEEDLING, pd.DataFrame([dict(STATECD=2, UNITCD=1, COUNTYCD=1, PLOT=1, SUBP=1, CONDID=1, SPCD=131, TREECOUNT_CALC=3, INVYR=2000)])], ignore_index=True)
    con.register('b_', base_subplot_cond); con.register('s_', SEEDLING)
    con.execute('CREATE TABLE main.base_subplot_cond AS SELECT * FROM b_'); con.execute('CREATE TABLE main.SEEDLING AS SELECT * FROM s_')
    visits, seedlings = truth_tables(con)
    tree = lambda subp, number, spcd, dia, state=1: dict(statecd=state, unitcd=1, countycd=1, plot=1, subp=subp, tree=number, invyr=2000, spcd=spcd, dia=dia)
    # the records: subplot 1: a 131 of 2 in (tree 1), a 131 of 4 in (2), an 802 of 3 in (3), a 131 of 8 in (4); subplot 2: a 131 of 1 in (1); subplot 4: an 802 of 4.9 in (1)
    records = pd.DataFrame([tree(1, 1, 131, 2.0), tree(1, 2, 131, 4.0), tree(1, 3, 802, 3.0), tree(1, 4, 131, 8.0), tree(2, 1, 131, 1.0), tree(4, 1, 802, 4.9), tree(1, 1, 131, 2.0, state=2)])
    # the slots: the records' own, and a slot without a record (subplot 1, tree 9, a 131; subplot 3, tree 1, a 131)
    slots = pd.concat([records.drop(columns='dia'), pd.DataFrame([tree(1, 9, 131, None), tree(3, 1, 131, None)]).drop(columns='dia')], ignore_index=True)
    slots.index = np.arange(len(slots))[::-1] * 3                           # any index must come back as it is
    got = stand_columns(slots, records, visits, seedlings)
    assert list(got.index) == list(slots.index) and list(got.columns) == COLUMNS
    row = lambda subp, number, state=1: got[((slots.statecd == state) & (slots.subp == subp) & (slots.tree == number)).to_numpy()].iloc[0]
    close = lambda a, b: (np.isnan(a) and b is None) or (b is not None and np.isclose(a, b))
    checks = [
        # subplot 1, tree 1 (a 131): its microplot has 4 of its species and 4 + 6 in all; the others counted are subplots 2 and 4 (3 is not forest): (8 + 0) / 2
        (row(1, 1), dict(st_seed_same_own=4, st_seed_all_own=10, st_seed_same_oth=4, st_seed_all_oth=4, st_micro_oth=2, st_age=20, st_stdsz=1, st_fldsz=1,
                         st_small_n_sub=2, st_small_dia_sub=3.5, st_small_same_n_sub=1, st_small_same_dia_sub=4, st_small_n_oth=2, st_small_dia_oth=2.95, st_small_same_n_oth=1, st_small_same_dia_oth=1)),
        # the 8 in tree of subplot 1 is no small tree: all three small ones are its neighbours
        (row(1, 4), dict(st_small_n_sub=3, st_small_dia_sub=3.0, st_small_same_n_sub=2, st_small_same_dia_sub=3.0)),
        # the 802 of subplot 1: 6 seedlings of its species (9 capped), none on the others; its species' small trees elsewhere: the 4.9 in of subplot 4
        (row(1, 3), dict(st_seed_same_own=6, st_seed_same_oth=0, st_small_same_n_sub=0, st_small_same_dia_sub=None, st_small_same_n_oth=1, st_small_same_dia_oth=4.9)),
        # a slot without a record on subplot 1: nothing of its own to leave out
        (row(1, 9), dict(st_seed_same_own=4, st_small_n_sub=3, st_small_same_n_sub=2, st_small_same_dia_sub=3.0)),
        # subplot 2: the stand's age by the shares (0.25 x 10 + 0.75 x 40), the classes of the larger share; seedlings 2 + 6; others: subplots 1 and 4: (4 + 0) / 2
        (row(2, 1), dict(st_age=32.5, st_stdsz=2, st_fldsz=2, st_seed_same_own=8, st_seed_same_oth=2, st_seed_all_oth=5, st_small_n_sub=0, st_small_dia_sub=None, st_small_n_oth=4)),
        # subplot 3 is not forest: its own seedlings and its stand are unknown; the other three microplots are counted: (4 + 8 + 0) / 3
        (row(3, 1), dict(st_seed_same_own=None, st_seed_all_own=None, st_age=None, st_stdsz=None, st_seed_same_oth=4, st_micro_oth=3, st_small_n_sub=0, st_small_n_oth=5)),
        # a state's year without counts: unknown, the stand is there
        (row(1, 1, state=2), dict(st_seed_same_own=None, st_seed_same_oth=None, st_micro_oth=0, st_age=5, st_small_n_sub=0)),
    ]
    for got_row, want in checks:
        for column, value in want.items(): assert close(got_row[column], value), (column, got_row[column], value)
    print(f'selftest: seedlings (the cap, the conditions summed, a microplot without forest, a year without counts), the stand (weights, the larger share), the small trees (own left out, same species, the other subplots): {sum(len(w) for _, w in checks)} values PASS')


def check(frame, truth, n=3000):
    """n rows of the frame's seq.parquet recomputed by another route than stand_columns: one SQL statement per quantity, straight from
    the truth database's tables and the frame's own live records, no table of this module"""
    import duckdb
    con = duckdb.connect(); con.execute('SET threads = 2'); con.execute(f"ATTACH '{truth}' AS t (READ_ONLY)")
    seq, sv, pv = f"read_parquet('{frame}/seq.parquet')", 'statecd, unitcd, countycd, plot, subp, invyr', 'statecd, unitcd, countycd, plot, invyr'
    raw = 'STATECD statecd, UNITCD unitcd, COUNTYCD countycd, PLOT plot, SUBP subp, INVYR invyr'
    con.execute(f"CREATE TEMP TABLE s AS SELECT row_number() OVER () - 1 AS i, statecd, unitcd, countycd, plot, subp, tree, invyr, spcd, {', '.join(COLUMNS)} FROM {seq} USING SAMPLE reservoir({int(n)} ROWS) REPEATABLE (105)")
    con.execute(f"CREATE TEMP TABLE small AS SELECT statecd, unitcd, countycd, plot, subp, tree, invyr, spcd, dia FROM {seq} WHERE slot_kind = 'real' AND dia < {SMALL_IN}")
    con.execute(f"CREATE TEMP TABLE cond AS SELECT {raw}, COND_STATUS_CD cs, coalesce(SUBPCOND_PROP, 0) sp, coalesce(MICRCOND_PROP, 0) mp, STDAGE, STDSZCD, FLDSZCD FROM t.main.base_subplot_cond WHERE SUBP <= 4")
    con.execute(f"CREATE TEMP TABLE seed AS SELECT {raw}, SPCD spcd, least(TREECOUNT_CALC, {SEED_CAP}) c FROM t.main.SEEDLING WHERE TREECOUNT_CALC IS NOT NULL AND SUBP <= 4")
    # a microplot is counted: it has forest, and in its state and inventory year at least 40 % of the microplots with forest carry a seedling record
    con.execute(f"CREATE TEMP TABLE forest AS SELECT {sv} FROM cond GROUP BY {sv} HAVING sum(CASE WHEN cs = 1 THEN mp ELSE 0 END) > 0")
    con.execute(f"CREATE TEMP TABLE seeded AS SELECT DISTINCT {sv}, 1 AS has_record FROM seed")
    con.execute(f"CREATE TEMP TABLE year_share AS SELECT f.statecd, f.invyr, avg(CASE WHEN d.has_record IS NOT NULL THEN 1.0 ELSE 0.0 END) with_record FROM forest f LEFT JOIN seeded d USING ({sv}) GROUP BY f.statecd, f.invyr")
    con.execute(f"CREATE TEMP TABLE counted AS SELECT f.* FROM forest f JOIN year_share y USING (statecd, invyr) WHERE y.with_record >= {SEED_YEAR_SHARE}")
    at = lambda alias, key: ' AND '.join(f'{alias}.{c.strip()} = s.{c.strip()}' for c in key.split(','))
    seedlings = lambda species, where: f"(SELECT coalesce(sum(g.c), 0) FROM seed g JOIN counted c USING ({sv}) WHERE {at('g', pv)} AND {where}{' AND g.spcd = s.spcd' if species else ''})"
    trees = lambda what, species, where: f"(SELECT {what} FROM small m WHERE {at('m', pv)} AND {where}{' AND m.spcd = s.spcd' if species else ''})"
    klass = lambda column: f"(SELECT {column} FROM cond b WHERE {at('b', sv)} AND b.cs = 1 AND b.{column} IS NOT NULL ORDER BY b.sp DESC, b.{column} DESC LIMIT 1)"
    want = con.execute(f"""SELECT s.i,
        (SELECT count(*) FROM counted c WHERE {at('c', sv)}) own_counted,
        (SELECT count(*) FROM counted c WHERE {at('c', pv)} AND c.subp <> s.subp) st_micro_oth,
        {seedlings(True, 'g.subp = s.subp')} same_own, {seedlings(False, 'g.subp = s.subp')} all_own, {seedlings(True, 'g.subp <> s.subp')} same_oth, {seedlings(False, 'g.subp <> s.subp')} all_oth,
        (SELECT sum(b.sp * b.STDAGE) / nullif(sum(b.sp), 0) FROM cond b WHERE {at('b', sv)} AND b.cs = 1 AND b.STDAGE IS NOT NULL) st_age, {klass('STDSZCD')} st_stdsz, {klass('FLDSZCD')} st_fldsz,
        {trees('count(*)', False, 'm.subp = s.subp AND m.tree <> s.tree')} st_small_n_sub, {trees('avg(m.dia)', False, 'm.subp = s.subp AND m.tree <> s.tree')} st_small_dia_sub,
        {trees('count(*)', True, 'm.subp = s.subp AND m.tree <> s.tree')} st_small_same_n_sub, {trees('avg(m.dia)', True, 'm.subp = s.subp AND m.tree <> s.tree')} st_small_same_dia_sub,
        {trees('count(*)', False, 'm.subp <> s.subp')} st_small_n_oth, {trees('avg(m.dia)', False, 'm.subp <> s.subp')} st_small_dia_oth,
        {trees('count(*)', True, 'm.subp <> s.subp')} st_small_same_n_oth, {trees('avg(m.dia)', True, 'm.subp <> s.subp')} st_small_same_dia_oth
        FROM s ORDER BY s.i""").fetchdf()
    got = con.execute('SELECT * FROM s ORDER BY i').fetchdf()
    assert len(got) == len(want) == int(n) and (got.i.to_numpy() == want.i.to_numpy()).all()
    own, others = want.own_counted.to_numpy() > 0, want.st_micro_oth.to_numpy(float)
    for which in ('same', 'all'):
        want[f'st_seed_{which}_own'] = np.where(own, want[f'{which}_own'].to_numpy(float), np.nan)
        want[f'st_seed_{which}_oth'] = np.where(others > 0, want[f'{which}_oth'].to_numpy(float) / np.maximum(others, 1), np.nan)
    bad = {}
    for column in COLUMNS:
        a, b = got[column].to_numpy(float), want[column].to_numpy(float)
        differ = ~((np.isnan(a) & np.isnan(b)) | np.isclose(a, b, rtol=1e-9, atol=1e-9, equal_nan=False))
        if differ.any(): bad[column] = int(differ.sum())
        print(f'  {column:24s} known in {int((~np.isnan(a)).sum()):5d} of {len(a)} rows, {int(differ.sum())} differ')
    print(f'check: {len(got)} rows of {frame} recomputed by SQL, {len(COLUMNS)} columns:', 'all equal' if not bad else f'DIFFER {bad}')
    return not bad


def main():
    arguments = sys.argv[1:]
    if '--selftest' in arguments: return selftest()
    if '--check' in arguments:
        rest = [a for a in arguments if a != '--check']
        sys.exit(0 if check(rest[0], rest[1], int(rest[2]) if len(rest) > 2 else 3000) else 1)
    import pyarrow as pa, pyarrow.parquet as pq
    source, truth, target = arguments[:3]
    start = time.time()
    table = pq.read_table(f'{source}/seq.parquet')
    assert not set(COLUMNS) & set(table.column_names), 'FRAME_IN has the columns already'
    rows = table.select(TREE_KEY + ['invyr', 'spcd', 'slot_kind', 'dia', 'split']).to_pandas()
    visits, seedlings = truth_tables(truth)
    new = stand_columns(rows, rows.loc[rows.slot_kind == 'real', TREE_KEY + ['invyr', 'spcd', 'dia']], visits, seedlings)
    assert len(new) == table.num_rows
    for column in COLUMNS: table = table.append_column(column, pa.array(new[column].to_numpy(float), from_pandas=True))
    os.makedirs(target, exist_ok=True)
    pq.write_table(table, f'{target}/seq.parquet.tmp'); os.replace(f'{target}/seq.parquet.tmp', f'{target}/seq.parquet')
    for name in sorted(os.listdir(source)):                                # the frame's other files are the source's, copied (as nimiwae104_frame.py)
        if name != 'seq.parquet' and (name.endswith('.parquet') or name.endswith('.json')): shutil.copy2(f'{source}/{name}', f'{target}/{name}')
    fit = new[(rows.split == 'train').to_numpy()]
    facts = dict(rows=int(table.num_rows), seconds=round(time.time() - start, 1), frame=os.path.basename(os.path.normpath(source)), truth=os.path.basename(truth),
                 subplot_visits=int(len(visits)), counted_microplots=int(visits.counted.sum()), uncounted_state_years=sorted({(int(s), int(y)) for s, y in visits.loc[(visits.micro_forest > 0) & ~visits.counted, ['statecd', 'invyr']].drop_duplicates().to_numpy()}),
                 known={c: float(new[c].notna().mean()) for c in COLUMNS}, train_rows={c: dict(mean=float(fit[c].mean()), sd=float(fit[c].std()), max=float(fit[c].max())) for c in COLUMNS})
    json.dump(facts, open(f'{target}/d105_frame.json', 'w'), indent=1)
    print(json.dumps({k: v for k, v in facts.items() if k != 'train_rows'}, indent=1))


if __name__ == '__main__': main()
