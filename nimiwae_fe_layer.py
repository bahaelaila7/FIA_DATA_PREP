"""nimiwae_fe_layer.py — the Forest Explorer "NIMIWAE" trajectories source (DECISIONS.md D88). Light, local.

  python -I nimiwae_fe_layer.py --layer ../nimiwae_r8/out_d86/layer_ga --truth ../truth/fia_truth_r4.duckdb --out ../nimiwae_r8/fe_layer_ga/nimiwae_ga.duckdb

Input: nimiwae70_layer.py's lineages.parquet + meta.json (one row per lineage slot) and the curated truth DB (READ-ONLY: tree and visit
attributes, FIA biomass, the curated age axes, PLOT coordinates). Output: a new DuckDB with the tables Forest Explorer's trajectories layer
reads, in the same schema as the curated `tree_trajectories`, so the same charts draw it:
  rows        recorded visits ('real', measured DIA / HT kept) and every other in-span slot where the tree exists with posterior probability
              >= 0.5 ('nimiwae_pre' before the first record, 'nimiwae_gap' inside it, 'nimiwae_post' after it), DIA / HT the posterior median
              given existence (the curated table, like this one, marks a recorded end on the tree's last live record)
  age_calc    NIMIWAE total age (posterior median, exact grid); age_q10 / age_q90 kept; the curated age axes kept for comparison
  drybio_g    FIA's DRYBIO where the tree was recorded; elsewhere per-species allometry fitted on the region's recorded TRAIN + VAL trees
              (log biomass on log DIA and log HT, Duan smearing; species with < 50 records use their wood group): biomass_source says which
  fate        a recorded end keeps the curated fate; otherwise the posterior at the tree's last in-span slot: nimiwae_alive / nimiwae_died /
              nimiwae_cut (the most probable)
Point summaries per tree are for viewing; population products use posterior draws (D81)."""
import sys, os, json, argparse
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import numpy as np, pandas as pd, duckdb

K = ['statecd', 'unitcd', 'countycd', 'plot', 'subp', 'tree']
RECORDED_END = ('silvicultural_death', 'dead_disturbance', 'dead_natural', 'diverted_landuse', 'harvest_explicit', 'harvest_inferred')
EXIST = 0.5                       # a slot is drawn where P(exists) >= this
ALLO_MIN = 50                     # records a species needs for its own allometry
TREE_ATTR = ['species_symbol', 'spcd', 'spcd_changed', 'spgrpcd', 'major_spgrpcd', 'sftwd_hrdwd', 'epa_l3', 'epa_l4', 'ecosubcd', 'owngrpcd',
             'fortypcd', 'physclcd', 'reservcd', 'land_use', 'land_use_4way', 'is_planted']
VISIT_ATTR = ['cycle', 'cut_event_type', 'cut_pct_ba_removed', 'condid', 'subp_has_dstrb', 'invyr']
CURATED_AGES = ['age_totage', 'age_stdage', 'age_estage', 'age_model']


def allometry(rec):
    """per-species (else wood group) OLS of log biomass on log DIA [+ log HT], with Duan smearing; -> coefficient table"""
    rec = rec[(rec.dia > 0) & (rec.drybio_g > 0)].copy(); rec['ly'], rec['ld'] = np.log(rec.drybio_g), np.log(rec.dia)
    rows = []
    for level, col in (('species', 'species_symbol'), ('wood', 'sftwd_hrdwd')):
        for g, d in rec.groupby(col):
            for form, cols in (('dh', ['ld', 'lh']), ('d', ['ld'])):
                x = d.assign(lh=np.log(d.ht.where(d.ht > 0))).dropna(subset=cols)
                if len(x) < ALLO_MIN: continue
                X = np.column_stack([np.ones(len(x))] + [x[c].to_numpy() for c in cols]); y = x.ly.to_numpy()
                b, *_ = np.linalg.lstsq(X, y, rcond=None); r = y - X @ b
                rows.append(dict(level=level, group=str(g), form=form, n=len(x), b0=b[0], b_d=b[1], b_h=b[2] if form == 'dh' else 0.0,
                                 smear=float(np.mean(np.exp(r))), r2=float(1 - r.var() / y.var())))
    return pd.DataFrame(rows)


def predict_biomass(t, A):
    """biomass for rows of t (dia, ht, species_symbol, sftwd_hrdwd): species fit if present, else the wood group's; with HT if HT is known"""
    out = pd.Series(np.nan, index=t.index); src = pd.Series(None, index=t.index, dtype=object)
    for form in ('dh', 'd'):
        for level, col in (('species', 'species_symbol'), ('wood', 'sftwd_hrdwd')):
            a = A[(A.level == level) & (A.form == form)].set_index('group')
            need = out.isna() & t[col].astype(str).isin(a.index) & (t.dia > 0) & ((t.ht > 0) if form == 'dh' else True)
            if not need.any(): continue
            c = a.loc[t.loc[need, col].astype(str)]
            lh = np.log(t.loc[need, 'ht'].clip(lower=1e-6)).to_numpy() if form == 'dh' else 0.0
            out[need] = np.exp(c.b0.to_numpy() + c.b_d.to_numpy() * np.log(t.loc[need, 'dia']).to_numpy() + c.b_h.to_numpy() * lh) * c.smear.to_numpy()
            src[need] = f'allometry_{level}_{form}'
    return out, src


def build(a):
    L = pd.read_parquet(f'{a.layer}/lineages.parquet'); meta = json.load(open(f'{a.layer}/meta.json'))
    assert 'test' not in meta['splits'], 'TEST plots stay out (D88)'
    states = sorted(L.statecd.unique().tolist())
    con = duckdb.connect(a.truth, read_only=True)
    plots = L[['statecd', 'unitcd', 'countycd', 'plot']].drop_duplicates(); con.register('lp', plots)
    C = con.execute('select t.* from tree_trajectories t join lp using (statecd, unitcd, countycd, plot)').df()   # the layer's plots only (TRAIN + VAL)
    C['measdate'] = pd.to_datetime(C.measdate); L['measdate'] = pd.to_datetime(L.measdate)

    # rows: recorded visits, and slots where the tree exists
    L['kind'] = np.where(L.real > 0, 'real', np.where(L.slot_kind == 'pre', 'nimiwae_pre', np.where(L.slot_kind == 'gap', 'nimiwae_gap', 'nimiwae_post')))
    keep = (L.real > 0) | ((L.in_span > 0) & (L.pE >= EXIST) & L.lD.notna())
    R = L[keep].copy()
    rec = (R.real > 0)
    R['dia'] = np.where(rec & (R.mD > 0), np.exp(R.lD_obs), np.exp(R.lD))
    R['ht'] = np.where(rec & (R.mH > 0), np.exp(R.lH_obs), np.exp(R.lH))
    R['intro_type'] = R.kind; R['age_calc'] = R.age_q50; R['age_source'] = 'nimiwae'

    # fate: a recorded end keeps the curated fate; otherwise the posterior at the last in-span slot
    cf = C.sort_values(K + ['measdate']).groupby(K).terminal_fate.last().rename('cur_fate').reset_index()
    last = L[L.in_span > 0].sort_values(K + ['slot']).groupby(K).last().reset_index()[K + ['pE', 'pDie', 'pCut']]
    pf = last.assign(nim_fate=lambda d: np.select([(d.pDie >= d.pE) & (d.pDie >= d.pCut), (d.pCut >= d.pE) & (d.pCut > d.pDie)], ['nimiwae_died', 'nimiwae_cut'], 'nimiwae_alive'))
    F = pf[K + ['nim_fate']].merge(cf, on=K, how='left')
    F['terminal_fate'] = np.where(F.cur_fate.isin(RECORDED_END), F.cur_fate, F.nim_fate)
    R = R.merge(F[K + ['terminal_fate']], on=K, how='left')

    # attributes: per tree from the curated rows, per visit from the same plot visit, curated age axes by tree visit
    ta = C.sort_values(K + ['measdate']).groupby(K)[TREE_ATTR].first().reset_index()
    R = R.drop(columns=[c for c in TREE_ATTR if c in R], errors='ignore').merge(ta, on=K, how='left')
    va = C.sort_values(['statecd', 'unitcd', 'countycd', 'plot', 'measdate']).groupby(['statecd', 'unitcd', 'countycd', 'plot', 'measdate'])[VISIT_ATTR].first().reset_index()
    R = R.drop(columns=[c for c in VISIT_ATTR if c in R], errors='ignore').merge(va, on=['statecd', 'unitcd', 'countycd', 'plot', 'measdate'], how='left')
    ca = C[K + ['measdate'] + CURATED_AGES + ['drybio_g']].rename(columns={'drybio_g': 'drybio_fia'}).drop_duplicates(K + ['measdate'])
    R = R.drop(columns=[c for c in CURATED_AGES if c in R], errors='ignore').merge(ca, on=K + ['measdate'], how='left')

    # biomass: FIA's at recorded visits, allometry elsewhere (fitted on the layer's recorded trees)
    A = allometry(C[C.intro_type == 'real'][['species_symbol', 'sftwd_hrdwd', 'dia', 'ht', 'drybio_g']])
    fia = R.intro_type.eq('real') & R.drybio_fia.gt(0)
    R['drybio_g'] = np.where(fia, R.drybio_fia, np.nan); R['biomass_source'] = np.where(fia, 'fia', None)
    pb, ps = predict_biomass(R[~fia], A); R.loc[~fia, 'drybio_g'] = pb; R.loc[~fia, 'biomass_source'] = ps

    # bookkeeping the charts use
    R['plt_cn'] = R['statecd'].astype(int).astype(str) + '_' + R['unitcd'].astype(int).astype(str) + '_' + R['countycd'].astype(int).astype(str) + '_' + R['plot'].astype(int).astype(str)
    R = R.sort_values(K + ['measdate']).reset_index(drop=True)
    lastrow = R.groupby(K).measdate.transform('max') == R.measdate
    R['is_terminal'] = lastrow & ~R.terminal_fate.isin(['nimiwae_alive', 'alive_censored', 'alive'])
    R['ba'] = 0.005454 * R.dia ** 2
    cols = ['plt_cn'] + K + ['measdate', 'invyr', 'cycle', 'age_calc', 'age_q10', 'age_q90', 'age_source'] + CURATED_AGES + \
           ['dia', 'ht', 'ba', 'drybio_g', 'biomass_source', 'pE', 'intro_type', 'is_terminal', 'terminal_fate', 'age_known_bias', 'af_P'] + \
           [c for c in TREE_ATTR if c != 'species_symbol'] + ['species_symbol', 'cut_event_type', 'cut_pct_ba_removed', 'condid', 'subp_has_dstrb', 'split']
    T = R[cols].copy()
    T['measdate'] = pd.to_datetime(T.measdate).dt.date                                   # DATE, as in the curated table
    for c in ('cycle', 'invyr', 'condid', 'spcd', 'spgrpcd', 'major_spgrpcd', 'fortypcd', 'physclcd', 'reservcd'):
        if c in T: T[c] = pd.to_numeric(T[c], errors='coerce').round().astype('Int64')  # integers stay integers (a missing value must not turn them into floats)

    if os.path.exists(a.out):
        assert a.force, f'{a.out} exists (--force to replace it)'; os.remove(a.out)
    os.makedirs(os.path.dirname(os.path.abspath(a.out)), exist_ok=True)
    o = duckdb.connect(a.out)
    o.register('T', T); o.execute('create table tree_trajectories as select * from T')
    o.execute(f"attach '{a.truth}' as tr (read_only true)")
    o.execute(f"""create table PLOT as select p.* from tr.main.PLOT p join (select distinct statecd, unitcd, countycd, plot from tree_trajectories) k
                  on p.STATECD = k.statecd and p.UNITCD = k.unitcd and p.COUNTYCD = k.countycd and p.PLOT = k.plot""")
    o.register('A', A); o.execute('create table allometry as select * from A')
    info = dict(meta, source='nimiwae', exist_threshold=EXIST, recorded_end=list(RECORDED_END), truth=os.path.basename(a.truth),
                rows=len(T), trees=int(T[K].drop_duplicates().shape[0]), plots=int(T.plt_cn.nunique()),
                intro_type=T.intro_type.value_counts().to_dict(), fates=T.drop_duplicates(K).terminal_fate.value_counts().to_dict(),
                biomass_source=T.biomass_source.value_counts(dropna=False).to_dict())
    o.execute('create table layer_meta as select ? as json', [json.dumps(info, default=str)]); o.close()
    print(json.dumps({k: info[k] for k in ('plots', 'trees', 'rows', 'intro_type', 'fates', 'biomass_source')}, indent=1, default=str))
    return T, A


if __name__ == '__main__':
    ap = argparse.ArgumentParser(); ap.add_argument('--layer', required=True); ap.add_argument('--truth', required=True); ap.add_argument('--out', required=True)
    ap.add_argument('--force', action='store_true'); build(ap.parse_args())
