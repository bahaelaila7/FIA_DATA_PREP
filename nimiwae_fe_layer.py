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
ANCHOR_MIN, ANCHOR_MAX = 0.25, 4.0  # the FIA / allometry ratio that anchors a tree's imputed biomass to its own record, clipped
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
                if form == 'dh' and b[2] < 0: continue                                                   # taller never means lighter: the DIA-only form stands in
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


TG_DIST_MAX = 4                   # triple-goal size groups: visits before the first / after the last record, 4 = 4 or more
REF_CLS = [0, 5, 7, 10, 15, 999]  # triple-goal size groups: DIA class of the bounding record (the first for pre slots, the last for post slots)
D_CLS = [0, 5, 10, 15, 999]       # triple-goal age groups: DIA class at the first record


def _quantiles(ens, u):
    """the ensemble's quantile at levels u (ens: 1-d values, any order)"""
    e = np.sort(ens[np.isfinite(ens)])
    return np.interp(u, (np.arange(len(e)) + 0.5) / len(e), e) if len(e) else np.full(len(u), np.nan)


def _triple_goal(df, stat, draws, groups):
    """Shen & Louis (1998): within each group the values reproduce the pooled posterior draws' distribution and keep the order of `stat`
    (here the posterior median): rank r of n -> the ensemble's quantile at (r - 0.5) / n"""
    out = pd.Series(np.nan, index=df.index)
    for _, g in df.groupby(groups, dropna=False):                                                       # a missing key is a group of its own
        u = (g[stat].rank(method='average').to_numpy() - 0.5) / len(g)
        out[g.index] = _quantiles(g[draws].to_numpy().ravel(), u)
    return out


def rows_median(L):
    keep = (L.real > 0) | ((L.in_span > 0) & (L.pE >= EXIST) & L.lD.notna())
    R = L[keep].copy(); rec = R.real > 0
    R['dia'] = np.where(rec & (R.mD > 0), np.exp(R.lD_obs), np.exp(R.lD)).astype(float); R['ht'] = np.where(rec & (R.mH > 0), np.exp(R.lH_obs), np.exp(R.lH)).astype(float)
    R['age_calc'] = R.age_q50.astype(float)
    return R, None


def rows_draw(L):
    """(a) one coherent posterior lineage per tree: draw 0's existence, sizes, birth date and end"""
    keep = (L.real > 0) | ((L.in_span > 0) & (L.ex_d0 > 0) & (L.dia_d0 > 0))
    R = L[keep].copy(); rec = R.real > 0
    R['dia'] = np.where(rec & (R.mD > 0), np.exp(R.lD_obs), R.dia_d0).astype(float); R['ht'] = np.where(rec & (R.mH > 0), np.exp(R.lH_obs), R.ht_d0).astype(float)
    R['age_calc'] = R.age_d0.astype(float)
    nv = L.groupby(K).slot.transform('max') + 1
    t = L.assign(nv=nv).groupby(K).agg(end=('end_d0', 'first'), cause=('cause_d0', 'first'), nv=('nv', 'first')).reset_index()
    t['nim_fate'] = np.where(t.end < t.nv, np.where(t.cause == 1, 'nimiwae_cut', 'nimiwae_died'), 'nimiwae_alive')
    return R, t[K + ['nim_fate']]


def rows_tg(L, draws):
    """(b) triple-goal values on the median's rows: sizes at imputed visits by group (kind x wood x visits before the first / after the last
    record), made monotone within each tree and kept within its own records; heights follow through the draws' height-diameter slope; ages per
    tree at its first record (wood x planted-model x DIA class), later ages by elapsed time, never younger than breast height at its first row"""
    R, _ = rows_median(L)
    dobs = np.exp(L.lD_obs.where(L.mD > 0))                                                             # recorded DIA (NaN where the record has none)
    f = L[L.first_real].assign(_d=dobs).groupby(K).agg(f=('slot', 'first'), d_first=('_d', 'first'), a50_f=('age_q50', 'first')).reset_index()
    l_ = L[L.last_real].assign(_d=dobs).groupby(K).agg(l=('slot', 'first'), d_last=('_d', 'first')).reset_index()
    R = R.merge(f, on=K, how='left').merge(l_, on=K, how='left')
    imp = R.kind.isin(['nimiwae_pre', 'nimiwae_post'])
    R['dist'] = np.where(R.kind == 'nimiwae_pre', R.f - R.slot, np.where(R.kind == 'nimiwae_post', R.slot - R.l, 0)).clip(max=TG_DIST_MAX)
    R['wood'] = R.sftwd_hrdwd.fillna('U')                                                                # a missing wood type is its own group, never dropped
    ref = np.where(R.kind == 'nimiwae_pre', R.d_first, R.d_last); R['rcls'] = pd.cut(pd.Series(ref, index=R.index), REF_CLS, right=False, labels=False).fillna(-1)
    lcols = [f'_ld{j}' for j in range(draws)]
    for j in range(draws): R[lcols[j]] = np.log(R[f'dia_d{j}'].where(R[f'dia_d{j}'] > 0))
    R['tg_ld'] = np.nan
    R.loc[imp, 'tg_ld'] = _triple_goal(R[imp], 'lD', lcols, ['kind', 'wood', 'dist', 'rcls'])
    R.loc[imp, 'tg_ld'] = R.loc[imp, 'tg_ld'].fillna(R.loc[imp, 'lD'])                                   # a group without draws keeps the median
    pre = R.kind == 'nimiwae_pre'; post = R.kind == 'nimiwae_post'
    R.loc[pre, 'tg_ld'] = np.fmin(R.loc[pre, 'tg_ld'], np.log(R.loc[pre, 'd_first']))                    # below the first record (if it has a DIA)
    R.loc[post, 'tg_ld'] = np.fmax(R.loc[post, 'tg_ld'], np.log(R.loc[post, 'd_last']))                  # above the last record (if it has a DIA)
    R['tg_ld'] = R['tg_ld'].clip(lower=np.log(1.0))
    sp = R[pre].sort_values(K + ['slot'], ascending=[True] * len(K) + [False]); R.loc[sp.index, 'tg_ld'] = sp.groupby(K).tg_ld.cummin()   # earlier never larger
    so = R[post].sort_values(K + ['slot']); R.loc[so.index, 'tg_ld'] = so.groupby(K).tg_ld.cummax()                                      # later never smaller
    x = R[imp & (R.dia_d0 > 0) & (R.ht_d0 > 0)]                                                                                          # the draws' HT-DIA slope
    slope = {w: float(np.polyfit(np.log(g.dia_d0) - g.lD, np.log(g.ht_d0) - g.lH, 1)[0]) if len(g) > 30 else 0.5 for w, g in x.groupby('wood')}
    b = R.wood.map(slope).fillna(0.5)
    R.loc[imp, 'dia'] = np.exp(R.loc[imp, 'tg_ld']); R.loc[imp, 'ht'] = np.exp(R.loc[imp, 'lH'] + b[imp] * (R.loc[imp, 'tg_ld'] - R.loc[imp, 'lD']))
    hobs = np.exp(L.lH_obs.where(L.mH > 0))                                                              # heights: monotone within the tree and its recorded heights
    hb = L[L.first_real].assign(h_first=hobs)[K + ['h_first']].merge(L[L.last_real].assign(h_last=hobs)[K + ['h_last']], on=K)
    R = R.merge(hb, on=K, how='left'); pre = R.kind == 'nimiwae_pre'; post = R.kind == 'nimiwae_post'   # masks of the merged frame
    R.loc[pre, 'ht'] = np.fmin(R.loc[pre, 'ht'], R.loc[pre, 'h_first']); R.loc[post, 'ht'] = np.fmax(R.loc[post, 'ht'], R.loc[post, 'h_last'])
    sp = R[pre].sort_values(K + ['slot'], ascending=[True] * len(K) + [False]); R.loc[sp.index, 'ht'] = sp.groupby(K).ht.cummin()
    so = R[post].sort_values(K + ['slot']); R.loc[so.index, 'ht'] = so.groupby(K).ht.cummax()
    # ages: one value per tree at its first record
    fr = L[L.first_real].copy(); fr['wood'] = fr.sftwd_hrdwd.fillna('U')
    fr['dcls'] = pd.cut(np.exp(np.where(fr.mD > 0, fr.lD_obs, fr.lD)), D_CLS, right=False, labels=False)  # the first record's DIA, else its median
    acols = [f'age_d{j}' for j in range(draws)]
    fr['tg_af'] = _triple_goal(fr, 'age_q50', acols, ['wood', 'af_P', 'dcls']).fillna(fr.age_q50)
    R = R.merge(fr[K + ['tg_af']], on=K, how='left')
    first_row = R.groupby(K).age_q50.transform('min')                                                    # the tree's earliest drawn row (median ages are exact offsets)
    lo = (R.a50_f - first_row) + R.l0                                                                     # at its first row it must be past breast height
    R['tg_af'] = np.maximum(R.tg_af, lo.groupby([R[c] for c in K]).transform('max'))
    R['age_calc'] = R.tg_af + (R.age_q50 - R.a50_f)
    return R.drop(columns=lcols + ['wood', 'rcls']), None


def build(a):
    L = pd.read_parquet(f'{a.layer}/lineages.parquet'); meta = json.load(open(f'{a.layer}/meta.json'))
    assert 'test' not in meta['splits'], 'TEST plots stay out (D88)'
    con = duckdb.connect(a.truth, read_only=True)
    plots = L[['statecd', 'unitcd', 'countycd', 'plot']].drop_duplicates(); con.register('lp', plots)
    C = con.execute('select t.* from tree_trajectories t join lp using (statecd, unitcd, countycd, plot)').df()   # the layer's plots only (TRAIN + VAL)
    C['measdate'] = pd.to_datetime(C.measdate); L['measdate'] = pd.to_datetime(L.measdate)
    L['kind'] = np.where(L.real > 0, 'real', np.where(L.slot_kind == 'pre', 'nimiwae_pre', np.where(L.slot_kind == 'gap', 'nimiwae_gap', 'nimiwae_post')))
    ta = C.sort_values(K + ['measdate']).groupby(K)[TREE_ATTR].first().reset_index()
    L = L.drop(columns=[c for c in ('sftwd_hrdwd',) if c in L]).merge(ta[K + ['sftwd_hrdwd']], on=K, how='left')
    va = C.sort_values(['statecd', 'unitcd', 'countycd', 'plot', 'measdate']).groupby(['statecd', 'unitcd', 'countycd', 'plot', 'measdate'])[VISIT_ATTR].first().reset_index()
    ca = C[K + ['measdate'] + CURATED_AGES + ['drybio_g']].rename(columns={'drybio_g': 'drybio_fia'}).drop_duplicates(K + ['measdate'])
    cf = C.sort_values(K + ['measdate']).groupby(K).terminal_fate.last().rename('cur_fate').reset_index()
    last = L[L.in_span > 0].sort_values(K + ['slot']).drop_duplicates(K, keep='last')[K + ['pE', 'pDie', 'pCut']]   # the last in-span ROW (groupby.last mixes rows past NaNs)
    pf = last.assign(nim_fate=lambda d: np.select([(d.pDie >= d.pE) & (d.pDie >= d.pCut), (d.pCut >= d.pE) & (d.pCut > d.pDie)], ['nimiwae_died', 'nimiwae_cut'], 'nimiwae_alive'))[K + ['nim_fate']]
    A = allometry(C[C.intro_type == 'real'][['species_symbol', 'sftwd_hrdwd', 'dia', 'ht', 'drybio_g']])
    draws = int(meta.get('draws', 0)); reps = a.reps.split(',')
    assert draws > 0 or not ({'draw', 'tg'} & set(reps)), 'the draw and triple-goal sources need lineage draws (nimiwae70_layer.py --draws)'
    stem = a.out[:-len('.duckdb')] if a.out.endswith('.duckdb') else a.out
    for rep in reps:
        R, fate = {'median': lambda: rows_median(L), 'draw': lambda: rows_draw(L), 'tg': lambda: rows_tg(L, draws)}[rep]()
        F = (fate if fate is not None else pf).merge(cf, on=K, how='left')
        F['terminal_fate'] = np.where(F.cur_fate.isin(RECORDED_END), F.cur_fate, F.nim_fate)          # a recorded end keeps the curated fate
        R = R.drop(columns=[c for c in ('terminal_fate',) if c in R]).merge(F[K + ['terminal_fate']], on=K, how='left')
        R['intro_type'] = R.kind; R['age_source'] = f'nimiwae_{rep}'
        if 'd90_meas' in R: R.loc[R.d90_meas.fillna(False).astype(bool) & R.kind.eq('real'), 'intro_type'] = 'closure_record'   # D90: a sized closure, measured (not a curated live row)
        R = R.drop(columns=[c for c in TREE_ATTR if c in R], errors='ignore').merge(ta, on=K, how='left')
        R = R.drop(columns=[c for c in VISIT_ATTR if c in R], errors='ignore').merge(va, on=['statecd', 'unitcd', 'countycd', 'plot', 'measdate'], how='left')
        R = R.drop(columns=[c for c in CURATED_AGES + ['drybio_fia'] if c in R], errors='ignore').merge(ca, on=K + ['measdate'], how='left')
        # biomass: FIA's at recorded visits; elsewhere the species allometry anchored to the tree's own record (the FIA / allometry ratio at the
        # bounding record: the first for visits before it, the previous one after it), so the curve joins the records instead of jumping at them
        R = R.sort_values(K + ['measdate']).reset_index(drop=True)
        fia = R.intro_type.eq('real') & R.drybio_fia.gt(0)
        allo, asrc = predict_biomass(R, A)
        ratio = (R.drybio_fia / allo).where(fia); gk = [R[c] for c in K]
        rr = ratio.groupby(gk).ffill(); rr = rr.fillna(ratio.groupby(gk).bfill()).clip(ANCHOR_MIN, ANCHOR_MAX).fillna(1.0)
        R['drybio_g'] = np.where(fia, R.drybio_fia, allo * rr)
        # monotone against the tree's own records, as the sizes (the ratio clip can leave an imputed visit just above its record)
        rb = R.drybio_g.where(fia); fb = rb.groupby(gk).transform('first'); lb = rb.groupby(gk).transform('last')
        pre_b, post_b = R.intro_type.eq('nimiwae_pre'), R.intro_type.isin(['nimiwae_post', 'closure_record'])   # D90: a closure comes after the last FIA record
        R.loc[pre_b, 'drybio_g'] = np.fmin(R.loc[pre_b, 'drybio_g'], fb[pre_b]); R.loc[post_b, 'drybio_g'] = np.fmax(R.loc[post_b, 'drybio_g'], lb[post_b])
        sp = R[pre_b].iloc[::-1]; R.loc[sp.index, 'drybio_g'] = sp.groupby([sp[c] for c in K]).drybio_g.cummin()
        so = R[post_b]; R.loc[so.index, 'drybio_g'] = so.groupby([so[c] for c in K]).drybio_g.cummax()
        R['biomass_source'] = np.where(fia, 'fia', np.where(ratio.groupby(gk).transform('count') > 0, asrc + '_anchored', asrc))
        R['plt_cn'] = R['statecd'].astype(int).astype(str) + '_' + R['unitcd'].astype(int).astype(str) + '_' + R['countycd'].astype(int).astype(str) + '_' + R['plot'].astype(int).astype(str)
        R = R.sort_values(K + ['measdate']).reset_index(drop=True)
        lastrow = R.groupby(K).measdate.transform('max') == R.measdate
        R['is_terminal'] = lastrow                                                                          # every tree's last row, alive ones included (the curated rule: alive = open circle)
        R['ba'] = 0.005454 * R.dia ** 2
        cols = ['plt_cn'] + K + ['measdate', 'invyr', 'cycle', 'age_calc', 'age_q10', 'age_q90', 'age_source'] + CURATED_AGES + \
               ['dia', 'ht', 'ba', 'drybio_g', 'biomass_source', 'pE', 'intro_type', 'is_terminal', 'terminal_fate', 'age_known_bias', 'af_P'] + \
               [c for c in TREE_ATTR if c != 'species_symbol'] + ['species_symbol', 'cut_event_type', 'cut_pct_ba_removed', 'condid', 'subp_has_dstrb', 'split']
        T = R[cols].copy()
        T['measdate'] = pd.to_datetime(T.measdate).dt.date                                               # DATE, as in the curated table
        for c in ('cycle', 'invyr', 'condid', 'spcd', 'spgrpcd', 'major_spgrpcd', 'fortypcd', 'physclcd', 'reservcd'):
            if c in T: T[c] = pd.to_numeric(T[c], errors='coerce').round().astype('Int64')              # integers stay integers
        out = a.out if rep == 'median' else f'{stem}_{rep}.duckdb'
        if os.path.exists(out):
            assert a.force, f'{out} exists (--force to replace it)'; os.remove(out)
        os.makedirs(os.path.dirname(os.path.abspath(out)), exist_ok=True)
        o = duckdb.connect(out)
        o.register('T', T); o.execute('create table tree_trajectories as select * from T')
        o.execute(f"attach '{a.truth}' as tr (read_only true)")
        o.execute(f"""create table PLOT as select p.* from tr.main.PLOT p join (select distinct statecd, unitcd, countycd, plot from tree_trajectories) k
                      on p.STATECD = k.statecd and p.UNITCD = k.unitcd and p.COUNTYCD = k.countycd and p.PLOT = k.plot""")
        o.register('A', A); o.execute('create table allometry as select * from A')
        info = dict(meta, source=f'nimiwae_{rep}', representation=rep, exist_threshold=EXIST, recorded_end=list(RECORDED_END), truth=os.path.basename(a.truth),
                    rows=len(T), trees=int(T[K].drop_duplicates().shape[0]), plots=int(T.plt_cn.nunique()),
                    intro_type=T.intro_type.value_counts().to_dict(), fates=T.drop_duplicates(K).terminal_fate.value_counts().to_dict(),
                    biomass_source=T.biomass_source.value_counts(dropna=False).to_dict())
        o.execute('create table layer_meta as select ? as json', [json.dumps(info, default=str)]); o.close()
        print(rep, '->', out, json.dumps({k: info[k] for k in ('plots', 'trees', 'rows', 'intro_type', 'fates')}, default=str))


if __name__ == '__main__':
    ap = argparse.ArgumentParser(); ap.add_argument('--layer', required=True); ap.add_argument('--truth', required=True); ap.add_argument('--out', required=True)
    ap.add_argument('--reps', default='median,draw,tg', help='median (posterior median), draw (one coherent posterior lineage), tg (triple-goal); D88 am. 1')
    ap.add_argument('--force', action='store_true'); build(ap.parse_args())
