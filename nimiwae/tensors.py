"""Frame rows -> the model's tensors: one row per tree, MAX_SLOTS visits per row.

build_tensors(rows, vocabulary=None, frame=None) -> (batch, vocabulary, rows with tree_index / slot_index)

A batch is a dict of tensors [trees, slots, ...] (per visit) or [trees, ...] (per tree). Without a vocabulary one is made from the rows
(training) and `frame` sets its rules; with one, the vocabulary decides everything, the calibrated constants included.
Optional benchmark columns of the rows: hidden (a record is hidden), limit_in, lo_in, e_known, drop_false, rcd_override, end_hidden."""
import numpy as np, pandas as pd, torch
from . import records, calibration
from .rules import RULE_NAMES, frame_rules, check_rules
from .constants import (MAX_SLOTS, TREE_KEY, HALF_UNIT, NORMALISED_COLUMNS, TREATMENT_CODES, DISTURBANCE_CODES, COVARIATES, HAND_BUILT_NEIGHBOUR_COVARIATES,
                        DAMAGE_GROUPS, EVIDENCE, ABSENCE, CUT_FATES, SOIL_COLUMNS, NEIGHBOUR_FATE_GROUPS, NEIGHBOUR_FATE_COLUMNS, EVENT_YEAR_COLUMNS, DISC_CHANNELS, DISC_NORMAL_COLUMNS, STAND_SEEDLINGS, STAND_SIZE_CLASSES, STAND_SMALL_COUNTS, STAND_SMALL_DIAMETERS, STAND_COLUMNS,
                        N_EVENT_FEATURES, EVENT_FLAG_MIN_NEIGHBOURS, EVENT_FLAG_LOSS, CEILING_QUANTILE, CEILING_MIN_RECORDS, AGE_PRIOR_DEFAULT,
                        YEARS_TO_BREAST_HEIGHT, KNOWN_BIAS_DIA, RATE_FLOOR, COUPLING_MIN_YEARS, YEAR_CHANNEL)
from .records import VISIT_KEY

VOCABULARY_COLUMNS = ('spcd', 'spgrpcd', 'epa_l3', 'major_spgrpcd', 'fortypcd')
INTEGER_TENSORS = ('species', 'species_group', 'ecoregion', 'major_group', 'forest_type', 'site_class', 'physiography', 'reconcile_code', 'first_record',
                   'last_record', 'end_cause', 'moved', 'has_end', 'evidence', 'absence', 'cull_class')


def subset(batch, index):
    """the trees `index` of a batch"""
    return {name: tensor[index] for name, tensor in batch.items()}


# ---- per-visit channels made from frame columns (rows sorted by tree and date)

def _filled(rows, column):
    return rows[column].fillna(0).to_numpy(float)


def _first_slot(rows):
    return rows.groupby(TREE_KEY, sort=False).cumcount().to_numpy() == 0


def neighbour_fate_channels(rows):
    """D90: per tally level (below, at or above the subplot's) the share of counted neighbours by recorded outcome, then log1p(counted) / 3"""
    shares = [_filled(rows, f'nf_{g}_{level}') / np.maximum(_filled(rows, f'nf_n_{level}'), 1.0) for level in ('s', 't') for g in NEIGHBOUR_FATE_GROUPS]
    return shares + [np.log1p(_filled(rows, f'nf_n_{level}')) / 3 for level in ('s', 't')]


def disc_channels(rows):
    """D104: the climate at the plot over the interval ending at the slot (a first slot: the 12 months before it): the anomalies of
    temperature, precipitation and vapour pressure deficit, the driest year and the year of highest demand. No value (a plot off the
    raster): NaN here, 0 in the tensor"""
    return [rows[column].to_numpy(float) / by for column, by in DISC_CHANNELS.items()]


def stand_channels(rows):
    """D105: what the stand shows at the slot's visit, in the order of the constants. Not known: 0, and the flag beside it 1"""
    value = lambda column: rows[column].to_numpy(float)
    unknown = lambda x: np.isnan(x).astype(float)
    seedlings, age = [value(c) for c in STAND_SEEDLINGS], value('st_age')
    assert all((np.isnan(x) == np.isnan(seedlings[0])).all() for x in seedlings) and not np.isnan(value('st_micro_oth')).any(), 'the seedling columns are not known together'
    channels = [np.log1p(np.nan_to_num(x, nan=0.0)) for x in seedlings] + [unknown(seedlings[0]), value('st_micro_oth') / 3, np.log1p(np.nan_to_num(age, nan=0.0)) / 5, unknown(age)]
    for column, codes in STAND_SIZE_CLASSES.items():
        x = value(column)
        assert np.isin(x[~np.isnan(x)], codes).all(), f'{column}: a class outside {codes}'
        channels += [(x == code).astype(float) for code in codes] + [unknown(x)]
    counts, diameters = [value(c) for c in STAND_SMALL_COUNTS], [value(c) for c in STAND_SMALL_DIAMETERS]
    assert all(not np.isnan(n).any() and (np.isnan(d) == (n == 0)).all() for n, d in zip(counts, diameters)), 'a mean diameter of the small trees is missing exactly where there is none'
    return channels + [np.log1p(n) for n in counts] + [np.nan_to_num(d, nan=0.0) / 5 for d in diameters]


def event_year_channels(rows, years):
    """D92 am. 3: for the disturbance and the treatment year of the interval ending at the slot: recorded?, its position in the interval;
    and whether the disturbance was continuous. A tree's first slot has no interval: all 0."""
    previous = years.groupby([rows[c] for c in TREE_KEY], sort=False).shift(1).to_numpy(float)
    now = years.to_numpy(float)
    has_interval = ~np.isnan(previous) & (now > previous)

    def position(column):
        middle = rows[column].to_numpy(float) + 0.5 - 2000.0
        recorded = has_interval & ~np.isnan(middle)
        with np.errstate(invalid='ignore', divide='ignore'): share = np.clip((middle - previous) / (now - previous), 0.0, 1.0)
        return recorded.astype(float), np.where(recorded, share, 0.0)
    disturbed, disturbed_at = position('ev_d_yr')
    treated, treated_at = position('ev_t_yr')
    return [disturbed, disturbed_at, np.where(has_interval, _filled(rows, 'ev_d_cont'), 0.0), treated, treated_at]


def event_features(rows):
    """D96: the recorded events of the interval ending at each slot, all in [0, 1], all 0 where nothing is recorded: the subplot's area
    share of each treatment group and of each disturbance group but 60, then the neighbour-fate shares. Subplot records only, no year."""
    features = ([_filled(rows, f'trt_s{c}') for c in TREATMENT_CODES] + [_filled(rows, f'dst_s{c}') for c in DISTURBANCE_CODES if c != 60]
                + neighbour_fate_channels(rows)[:2 * len(NEIGHBOUR_FATE_GROUPS)])
    assert len(features) == N_EVENT_FEATURES
    first = _first_slot(rows)
    return [np.where(first, 0.0, np.clip(x, 0.0, 1.0)) for x in features]


def event_flag(rows):
    """D95: 1 where the interval ending at the slot holds a recorded event: a treatment or disturbance code (but 60) on the subplot, or
    enough of the subplot's other trees recorded dead or cut. A tree's first slot has no interval: 0."""
    coded = np.zeros(len(rows), bool)
    for column in [f'trt_s{c}' for c in TREATMENT_CODES] + [f'dst_s{c}' for c in DISTURBANCE_CODES if c != 60]: coded |= _filled(rows, column) > 0
    lost = sum(_filled(rows, c) for c in NEIGHBOUR_FATE_COLUMNS if not c.startswith('nf_n'))
    counted = _filled(rows, 'nf_n_s') + _filled(rows, 'nf_n_t')
    return ((coded | ((counted >= EVENT_FLAG_MIN_NEIGHBOURS) & (lost >= EVENT_FLAG_LOSS * counted))) & ~_first_slot(rows)).astype(float)


def before_move(rows):
    """D65 item 2: slots before the plot's microplot move, for a tree first recorded at or after it: their FALSE label is dropped"""
    if 'move_invyr' not in rows: return pd.Series(False, index=rows.index)
    visible = (rows.slot_kind == 'real') & ~(rows.hidden.fillna(False).astype(bool) if 'hidden' in rows else False)   # a hidden debut must not decide
    debut = rows.join(rows[visible].groupby(TREE_KEY).invyr.min().rename('_debut'), on=TREE_KEY)._debut.to_numpy(float)
    move = rows.move_invyr.to_numpy(float)
    return pd.Series((rows.invyr.to_numpy(float) < move) & (debut >= move), index=rows.index)


# ---- reference sizes (D97 am. 5)

def reference_sizes(species, group, dia, ht, has_dia, has_ht):
    """per species the CEILING_QUANTILE of its recorded DIA and HT; a species with too few records takes its group's, a group with too
    few the value over all -> dict(sp={code: [dia, ht]}, grp={code: [dia, ht]}, all=[dia, ht]) with only the entries that have enough"""
    out = dict(sp={}, grp={}, all=[None, None], q=CEILING_QUANTILE, min_n=CEILING_MIN_RECORDS)
    for j, (size, measured) in enumerate(((dia, has_dia), (ht, has_ht))):
        d = pd.DataFrame(dict(sp=species, grp=group, x=size))[np.asarray(measured, bool)]
        out['all'][j] = float(d.x.quantile(CEILING_QUANTILE))
        for level in ('sp', 'grp'):
            a = d.dropna(subset=[level]).groupby(level).x.agg(['size', lambda x: x.quantile(CEILING_QUANTILE)])
            a.columns = ['n', 'q']
            for code, row in a[a.n >= CEILING_MIN_RECORDS].iterrows(): out[level].setdefault(str(int(code)), [None, None])[j] = float(row.q)
    return out


def log_reference_size(reference, species, group):
    """[trees, 2] log reference (DIA, HT): the species' own, else its group's, else all"""
    out = np.zeros((len(species), 2))
    for i, (sp, grp) in enumerate(zip(species, group)):
        for j in (0, 1):
            value = (reference['sp'].get(str(int(sp))) or [None, None])[j] if not pd.isna(sp) else None
            if value is None: value = (reference['grp'].get(str(int(grp))) or [None, None])[j] if not pd.isna(grp) else None
            out[i, j] = np.log(value if value is not None else reference['all'][j])
    return out


# ---- the build

def _make_vocabulary(rows, frame):
    vocabulary = {c: {value: i + 1 for i, value in enumerate(sorted(rows[c].dropna().unique()))} for c in VOCABULARY_COLUMNS}
    vocabulary['_norm'] = {c: (float(rows[c].mean()), float(rows[c].std()) or 1.0) for c in NORMALISED_COLUMNS}
    on = {name: True for name, value in (frame or {}).items() if value}
    assert set(on) <= set(RULE_NAMES), f'unknown frame rule {on}'
    if on.get('disc'): vocabulary['_norm'].update({c: (float(rows[c].mean()), float(rows[c].std()) or 1.0) for c in DISC_NORMAL_COLUMNS})   # D104
    if on: vocabulary['frame'] = on                    # recorded only when on: older vocabularies stay identical
    return vocabulary


def _check_columns(rows, rules):
    has = lambda columns: set(columns) <= set(rows.columns)
    if rules.closures: assert has(['d90_meas', 'd90_cut', 'old_list', 's0_dia', 's0_ht', 'thr_subp']), 'D90 frame rule on a frame without its columns (nimiwae90_frame.py)'
    if rules.neighbour_fates: assert has(NEIGHBOUR_FATE_COLUMNS), 'neighbour fates on a frame without them (nimiwae90_frame.py)'
    if rules.event_features: assert has(NEIGHBOUR_FATE_COLUMNS + ['trt_s10', 'dst_s10']), 'the disturbance trigger needs the d90 frame (neighbour fates) and the subplot code shares'
    if rules.event_flag: assert has(NEIGHBOUR_FATE_COLUMNS + ['trt_s10', 'dst_s10']), 'the event flag needs the d90 frame (neighbour fates) and the subplot code shares'
    if rules.event_years: assert has(EVENT_YEAR_COLUMNS), 'event years on a frame without them (nimiwae92_frame.py)'
    if rules.disc_climate: assert has(list(DISC_CHANNELS) + list(DISC_NORMAL_COLUMNS) + ['dc_ok']), 'the climate at the plot on a frame without it (nimiwae104_frame.py)'
    if rules.stand_inputs: assert has(STAND_COLUMNS), 'what the stand shows on a frame without it (nimiwae105_frame.py)'
    if rules.subplot_level: assert records.CURRENT is not None, 'D91: set_record_table(original rows) before building with the subplot level'


def build_tensors(rows, vocabulary=None, frame=None):
    unsorted = rows.copy()
    unsorted['drop_false'] = (unsorted.drop_false.fillna(False).astype(bool) if 'drop_false' in unsorted else False) | before_move(unsorted)
    rows = unsorted.sort_values(TREE_KEY + ['measdate']).copy()
    new_vocabulary = vocabulary is None
    if new_vocabulary: vocabulary = _make_vocabulary(rows, frame)
    else: assert not frame, 'frame rules are fixed by the vocabulary (set vocabulary["frame"] for inference with another rule)'
    rules = frame_rules(vocabulary)
    check_rules(rules); _check_columns(rows, rules)

    # where each row sits: tree and slot
    by_tree = rows.groupby(TREE_KEY, sort=False)
    tree, slot = by_tree.ngroup().to_numpy(), by_tree.cumcount().to_numpy()
    assert slot.max() < MAX_SLOTS, f'more slots ({slot.max() + 1}) than MAX_SLOTS'
    n_trees, n_rows = int(tree.max()) + 1, len(rows)

    def grid(values, fill=0.0):
        """row values -> [trees, slots]"""
        out = np.full((n_trees, MAX_SLOTS), fill, np.float32)
        out[tree, slot] = np.nan_to_num(np.asarray(values, np.float64), nan=fill).astype(np.float32)
        return out

    def slot_of(mask, which):
        """per tree the first ('min') or last ('max') slot where mask holds; -1 where none"""
        out = np.full(n_trees, -1)
        found = pd.Series(slot[mask], index=tree[mask]).groupby(level=0).agg(which)
        out[found.index.to_numpy()] = found.to_numpy()
        return out
    per_tree_max = lambda values: pd.Series(np.asarray(values, float), index=tree).groupby(level=0).max().reindex(range(n_trees)).fillna(0).to_numpy()
    flag = lambda column: rows[column].fillna(False).to_numpy(bool) if column in rows else np.zeros(n_rows, bool)
    number = lambda column: rows[column].to_numpy(float) if column in rows else np.full(n_rows, np.nan)

    # the visible records and their sizes
    years = (pd.to_datetime(rows.measdate) - pd.Timestamp('2000-01-01')) / pd.Timedelta(days=1) / 365.25
    hidden, kind = flag('hidden'), rows.slot_kind.to_numpy()
    has_record = kind == 'real'
    dia, ht = rows.dia.to_numpy(float), rows.ht.to_numpy(float)
    if rules.closures:                                    # D90 item 1: a sized closure is a measurement
        closure = flag('d90_meas')
        has_record = has_record | closure
        dia, ht = np.where(closure, rows.s0_dia.to_numpy(float), dia), np.where(closure, rows.s0_ht.to_numpy(float), ht)
    recorded = has_record & ~hidden
    has_dia, has_ht = recorded & ~np.isnan(dia), recorded & ~np.isnan(ht)
    has_crown_ratio, has_crown_class = recorded & rows.cr.notna().to_numpy(), recorded & rows.cclcd.notna().to_numpy()
    first_record, last_record = slot_of(recorded, 'min'), slot_of(recorded, 'max')
    assert (first_record >= 0).all(), 'every tree needs a visible real record'
    first, last = first_record[tree], last_record[tree]

    # the tally limit of each slot and whether its spot was sampled
    reconcile = rows.rcd_override.to_numpy(float) if 'rcd_override' in rows else rows.rcd0.to_numpy(float)
    micro_limit = rows.thr_micro.to_numpy(float)
    limit = rows.limit_in.to_numpy(float) if 'limit_in' in rows else np.where(reconcile == 2, micro_limit, rows.thr_in.to_numpy(float))
    graduated = flag('d90_cut') if rules.closures else np.zeros(n_rows, bool)
    if rules.closures: limit = np.where(graduated, rows.thr_subp.to_numpy(float), limit)   # D90 item 2: a graduate would be tallied at subplot level
    at_micro_level = limit <= micro_limit + 1e-9
    lower_limit = number('lo_in')
    forest_subplot, forest_microplot = rows.forest_subpcond_prop.to_numpy(float), rows.forest_micrcond_prop.to_numpy(float)
    # D55 am. 6: a no-record visit's sampling is the forested share of the tree's tally area; 1 at records
    sampled_share = np.where(recorded, 1.0, np.clip(np.nan_to_num(np.where(at_micro_level, forest_microplot, forest_subplot), nan=0.0), 0.0, 1.0))
    sampled = sampled_share > 0

    # the end: the first slot at which the tree is gone, and its cause
    fate = rows.terminal_fate.fillna('').to_numpy(str)
    end_hidden = flag('end_hidden')
    date, first_date = pd.to_datetime(rows.measdate), pd.to_datetime(rows.s0_md)
    dated_ends = 'end_cause' in rows                      # D72 frames date every end, inferred removals too
    died = (date >= pd.to_datetime(rows.dead_md)).to_numpy() & ~end_hidden
    moved = (fate == 'censored_moved') & (date >= first_date).to_numpy() & ~end_hidden
    inferred_cut = np.isin(fate, ['harvest_inferred', 'disappeared_inferred_removal']) & (kind == 'post') & ~end_hidden & (not dated_ends)
    end_slot = slot_of(died | moved | (inferred_cut & (kind == 'post') & (slot == last + 1)), 'min')
    end = end_slot[tree]
    was_cut = (rows.end_cause.to_numpy(object) == 'cut') if dated_ends else (np.isin(fate, CUT_FATES) | (rows.dead_agent.to_numpy(float) == 80))
    tree_cut = pd.Series(np.where(was_cut, 1, 0), index=tree).groupby(level=0).max().reindex(range(n_trees)).fillna(0).to_numpy().astype(int)
    tree_moved = pd.Series(fate == 'censored_moved', index=tree).groupby(level=0).max().reindex(range(n_trees)).fillna(False).to_numpy(bool)

    # what each slot says about existence
    evidence = np.zeros(n_rows, int)
    evidence[(slot >= first) & (slot <= last)] = EVIDENCE['true_hard']          # debut to last visible record, gaps included
    evidence[hidden & flag('e_known')] = EVIDENCE['true_hard']
    clean_before_debut = ((slot < first) & at_micro_level & np.isin(reconcile, [1, 2]) & sampled & (np.nan_to_num(forest_microplot, nan=0) >= 1.0)
                          & ~flag('drop_false') & (kind == 'pre'))
    evidence[clean_before_debut] = EVIDENCE['false_soft']
    missed_before_debut = (slot == first - 1) & np.isin(reconcile, [3, 6, 7]) & sampled & ~hidden
    evidence[missed_before_debut] = EVIDENCE['true_soft']
    evidence[(end >= 0) & (slot >= end)] = EVIDENCE['false_hard']
    evidence[(fate == 'censored_shrank') & (date == first_date).to_numpy() & ~end_hidden] = EVIDENCE['true_soft']

    # how a slot without a record is read
    absence = np.full(n_rows, ABSENCE['cutoff'])
    absence[(slot > first) & (slot < last)] = ABSENCE['ignore']                 # gaps: the tree exists, no cutoff penalty
    absence[~sampled] = ABSENCE['ignore']
    after_last = slot > last
    uninformative_end = np.isin(fate, ['censored_procedural', 'censored_procedural_unrecorded', 'censored_shrank', 'censored_nonsampled']) | end_hidden
    absence[after_last & uninformative_end] = ABSENCE['ignore']
    if rules.closures: absence[graduated & after_last & sampled] = ABSENCE['cutoff']   # D90 item 2: no graduate found: below 5 in or gone
    absence[missed_before_debut] = ABSENCE['missed']
    # pre-debut visits with no information: a procedural change or a previously non-sampled area (8 / 9): all earlier visits; a missed
    # tally (3 / 6 / 7): every visit before the missed one
    absence[(slot < first) & np.isin(reconcile, [8, 9])] = ABSENCE['ignore']
    absence[(slot < first) & np.isin(reconcile, [3, 6, 7]) & (slot < first - 1)] = ABSENCE['ignore']
    absence[~np.isnan(lower_limit)] = ABSENCE['interval']

    # covariates of the visit
    own_basal_area, own_stems = np.where(has_record, _filled(rows, 'own_ba'), 0.0), np.where(has_record, _filled(rows, 'tpa'), 0.0)
    interval = years.groupby([rows[c] for c in TREE_KEY], sort=False).diff().fillna(5.0).to_numpy()
    own_codes = lambda columns: np.stack([_filled(rows, c) for c in columns], 1)
    treatments, disturbances = own_codes(('trtcd1', 'trtcd2', 'trtcd3')), own_codes(('dstrbcd1', 'dstrbcd2', 'dstrbcd3'))
    # D55 am. 7: the subplot's area share carrying each code group; legacy frames: the slot's own codes, 0 / 1
    code_share = lambda prefix, codes, c: _filled(rows, f'{prefix}{c}') if f'{prefix}{c}' in rows else ((codes >= c) & (codes < c + 10)).any(1).astype(float)
    covariate = dict(
        competition=np.log1p(np.clip(_filled(rows, 'sub_ba') - own_basal_area, 0, None)) / 5,
        stems=np.log1p(np.clip(_filled(rows, 'sub_tpa') - own_stems, 0, None)) / 8,
        temperature_anomaly=rows.tm_anom.to_numpy(float) / 0.5, precipitation_anomaly=rows.pp_anom.to_numpy(float) / 0.1, vapour_anomaly=rows.vp_anom.to_numpy(float) / 0.5,
        subplot_increment=rows.nb_inc_sub.to_numpy(float) * 10, has_subplot_increment=rows.nb_inc_sub.notna().to_numpy(float),
        plot_increment=rows.nb_inc_plt.to_numpy(float) * 10, has_plot_increment=rows.nb_inc_plt.notna().to_numpy(float),
        plot_neighbours=np.log1p(_filled(rows, 'nb_n_plt')) / 3,
        canopy=rows.canopy_pct.to_numpy(float) / 100, has_canopy=rows.canopy_pct.notna().to_numpy(float), year=years.to_numpy() / 20, interval=interval / 10,
        **{f'treatment_{c}': code_share('trt_s', treatments, c) for c in TREATMENT_CODES},
        **{f'disturbance_{c}': code_share('dst_s', disturbances, c) for c in DISTURBANCE_CODES})
    channels = [grid(np.zeros(n_rows) if rules.no_hand_inputs and c in HAND_BUILT_NEIGHBOUR_COVARIATES else covariate[c]) for c in COVARIATES]
    if rules.neighbour_fates: channels += [grid(x) for x in neighbour_fate_channels(rows)]
    if rules.event_years: channels += [grid(x) for x in event_year_channels(rows, years)]
    if rules.disc_climate: channels += [grid(x) for x in disc_channels(rows)]          # D104: after every other channel
    if rules.stand_inputs: channels += [grid(x) for x in stand_channels(rows)]         # D105: after those

    # damage, broken top and cull class, at visible records only (D54 am. 5)
    damage_codes = np.stack([number(c) for c in ('dmg1', 'dmg2', 'dmg3')], 1)
    has_damage = recorded & ~np.isnan(damage_codes[:, 0])
    damage_group = np.floor(np.nan_to_num(damage_codes, nan=0) / 10000).astype(int)
    damage = np.stack([((damage_group == g).any(1) & has_damage).astype(float) for g in DAMAGE_GROUPS], 1)
    actual_ht, tree_class = number('actualht'), number('treeclcd')
    has_broken_top = recorded & ~np.isnan(actual_ht) & ~np.isnan(ht)
    broken_top = (has_broken_top & (actual_ht < ht)).astype(float)
    has_cull_class = recorded & np.isin(tree_class, [2, 3, 4])
    cull_class = np.where(has_cull_class, np.clip(np.nan_to_num(tree_class, nan=2) - 2, 0, 2), 0)

    per_visit = dict(
        log_dia=grid(np.log(np.clip(np.nan_to_num(dia, nan=1.0), 0.05, None))), log_ht=grid(np.log(np.clip(np.nan_to_num(ht, nan=4.5), 1.0, None))),
        has_dia=grid(has_dia), has_ht=grid(has_ht), crown_ratio=grid(np.where(has_crown_ratio, rows.cr.to_numpy(float) / 100, 0)), has_crown_ratio=grid(has_crown_ratio),
        crown_class=grid(np.where(has_crown_class, rows.cclcd.to_numpy(float), 0)), has_crown_class=grid(has_crown_class), valid=grid(np.ones(n_rows)),
        hidden=grid(hidden), recorded=grid(recorded), sampled=grid(sampled), sampled_share=grid(sampled_share),
        log_tally_limit=grid(np.log(limit - HALF_UNIT)), log_lower_limit=grid(np.log(lower_limit - HALF_UNIT), -20.0), forest_microplot_share=grid(forest_microplot),
        log_existence_limit=grid(np.log(micro_limit - HALF_UNIT)),          # existence = qualifies at the smallest level
        evidence=grid(evidence), absence=grid(absence), covariates=np.stack(channels, -1),
        in_span=grid((slot >= slot_of(sampled, 'min')[tree]) & (slot <= slot_of(sampled, 'max')[tree])),   # completed only between the tree's sampled visits
        damage=np.stack([grid(damage[:, j]) for j in range(len(DAMAGE_GROUPS))], -1), has_damage=grid(has_damage), broken_top=grid(broken_top),
        has_broken_top=grid(has_broken_top), cull_class=grid(cull_class), has_cull_class=grid(has_cull_class))

    # per-tree statics
    first_rows = by_tree.head(1)
    if rules.reference_sizes and 'ceil_ref' not in vocabulary:              # D97 am. 5: from the fitting rows only
        assert new_vocabulary, 'the reference sizes are made with the vocabulary, from the fitting rows: this vocabulary has the rule but not the sizes'
        vocabulary['ceil_ref'] = reference_sizes(rows.spcd.to_numpy(float), rows.spgrpcd.to_numpy(float), dia, ht, has_dia, has_ht)
    code = lambda column: first_rows[column].map(vocabulary[column]).fillna(0).astype(int).to_numpy()

    def normalised(column):
        mean, sd = vocabulary['_norm'][column]
        return np.nan_to_num((first_rows[column].to_numpy(dtype=float) - mean) / sd, nan=0.0)
    aspect = np.deg2rad(first_rows.aspect.fillna(0).to_numpy(dtype=float))
    flat = first_rows.slope.fillna(0).to_numpy(dtype=float) < 5
    first_reconcile = pd.Series(reconcile, index=tree).groupby(level=0).first().reindex(range(n_trees)).to_numpy()
    revised = first_rows.sp_revised.fillna(False).astype(float).to_numpy() if 'sp_revised' in first_rows else np.zeros(n_trees)
    per_tree = dict(
        species_group=code('spgrpcd'), ecoregion=code('epa_l3'), major_group=code('major_spgrpcd'), forest_type=code('fortypcd'),
        site_class=np.clip(first_rows.siteclcd.fillna(0).to_numpy(dtype=float), 0, 7).astype(int),
        physiography=np.clip(first_rows.physclcd.fillna(0).to_numpy(dtype=float), 0, 49).astype(int),
        site_numbers=np.stack([first_rows.planted.fillna(False).astype(float).to_numpy(), normalised('sicond'), first_rows.sicond.isna().to_numpy(float),
                               normalised('slope'), np.where(flat, 0, np.sin(aspect)), np.where(flat, 0, np.cos(aspect)),
                               normalised('tm_n'), normalised('pp_n'), normalised('vp_n')], 1),
        # the tree's own record summaries (visible records only): they leak its survival, so only the encoder reads them (D55 am. 4)
        record_summaries=np.stack([revised, per_tree_max(has_damage), per_tree_max(damage.sum(1) > 0), per_tree_max(damage[:, 0]), per_tree_max(damage[:, 1]),
                                   per_tree_max(damage[:, 4]), per_tree_max(damage[:, 8]), per_tree_max(broken_top), per_tree_max(has_cull_class & (cull_class > 0))], 1),
        species=code('spcd'), reconcile_code=np.nan_to_num(first_reconcile, nan=0).clip(0, 9).astype(int), first_record=first_record, last_record=last_record,
        end_cause=tree_cut, moved=tree_moved.astype(int), has_end=(end_slot >= 0).astype(int))
    if rules.disc_climate:                                 # D104: the plot's normals, and 1 where the plot has no value
        per_tree['disc_normals'] = np.stack([normalised(c) for c in DISC_NORMAL_COLUMNS] + [1.0 - first_rows.dc_ok.fillna(False).astype(float).to_numpy()], 1)
    if rules.reference_sizes: per_tree['log_reference_size'] = log_reference_size(vocabulary['ceil_ref'], first_rows.spcd.to_numpy(float), first_rows.spgrpcd.to_numpy(float))
    if rules.event_features: per_visit['event_features'] = np.stack([grid(x) for x in event_features(rows)], -1)
    if rules.event_flag: per_visit['event_flag'] = grid(event_flag(rows))
    if rules.closures: per_visit['old_list'] = grid(flag('old_list'))        # D90 item 3: stand totals use one sapling list per visit
    batch = {name: torch.tensor(np.array(values), dtype=torch.long if name in INTEGER_TENSORS else torch.float32) for name, values in {**per_visit, **per_tree}.items()}

    if rules.subplot_level:                                # D91: the other trees' records per slot
        table = records.CURRENT
        index, count = table.neighbours(rows)
        neighbour_records = np.zeros((n_trees, MAX_SLOTS, index.shape[1]), np.int32)
        neighbour_records[tree, slot] = index
        batch.update(neighbour_records=torch.from_numpy(neighbour_records), neighbour_count=torch.tensor(grid(np.log1p(count) / 3)),
                     record_table_id=torch.full((n_trees,), table.table_id, dtype=torch.long))
        if rules.plot_level:                               # D93: the plot's other subplots
            table.build_plot_level()
            visit = rows[VISIT_KEY].merge(table.plot_visit_keys, on=VISIT_KEY, how='left')._plot_visit.fillna(0).to_numpy(np.int64)
            plot_visit = np.zeros((n_trees, MAX_SLOTS), np.int32)
            plot_visit[tree, slot] = visit
            batch.update(plot_visit=torch.from_numpy(plot_visit), plot_record_count=torch.tensor(grid(np.log1p(table.plot_count[visit]) / 3)),
                         species_code=torch.tensor(np.nan_to_num(first_rows.spcd.to_numpy(float), nan=-1).astype(np.int64)))

    rows = rows.assign(tree_index=tree, slot_index=slot)
    if '_soil' not in vocabulary: vocabulary['_soil'] = {c: (float(unsorted[c].mean()), float(unsorted[c].std()) or 1.0) for c in SOIL_COLUMNS}
    _add_age_inputs(batch, rows, vocabulary)
    calibration.apply_constants(batch, vocabulary)
    return batch, vocabulary, rows


def _add_age_inputs(batch, rows, vocabulary):
    """soil, the age prior of each tree and where it applies, and the D74 inputs; all from visible records"""
    tree, slot = rows.tree_index.to_numpy(), rows.slot_index.to_numpy()
    first_rows = rows.drop_duplicates('tree_index').sort_values('tree_index')
    n_trees = batch['valid'].shape[0]
    batch['soil'] = torch.tensor(np.stack([np.nan_to_num((first_rows[c].to_numpy(float) - vocabulary['_soil'][c][0]) / vocabulary['_soil'][c][1], nan=0.0)
                                           for c in SOIL_COLUMNS], 1), dtype=torch.float32)
    batch['years_to_breast_height'] = torch.tensor(first_rows.l0.to_numpy(float) if 'l0' in first_rows       # D78: per tree
                                                   else np.where(first_rows.sftwd_hrdwd.to_numpy() == 'S', YEARS_TO_BREAST_HEIGHT['S'], YEARS_TO_BREAST_HEIGHT['H']), dtype=torch.float32)
    # the age prior: at the first visible record that has one; without any: a wide default, anchored at the first visible record
    mean, sd = np.full(n_trees, AGE_PRIOR_DEFAULT[0], np.float32), np.full(n_trees, AGE_PRIOR_DEFAULT[1], np.float32)
    age_slot = batch['first_record'].clone()
    for name in ('has_age_prior', 'age_known_bias', 'age_prior_planted'): batch[name] = torch.zeros(n_trees)
    visible = (rows.slot_kind == 'real').to_numpy() & ~(rows.hidden.fillna(False).to_numpy(bool) if 'hidden' in rows else np.zeros(len(rows), bool))
    if 'af_mu' in rows:
        usable = visible & rows.af_mu.notna().to_numpy()
        planted_model = (rows.af_model.to_numpy(object) == 'P') if 'af_model' in rows else np.zeros(len(rows), bool)   # D79: which direct model gave the prior
        prior = pd.DataFrame(dict(t=tree[usable], p=slot[usable], m=rows.af_mu.to_numpy(float)[usable], s=rows.af_sd.to_numpy(float)[usable],
                                  pm=planted_model[usable], d=rows.dia.to_numpy(float)[usable])).sort_values(['t', 'p']).groupby('t').first()
        trees = torch.tensor(prior.index.to_numpy())
        mean[prior.index.to_numpy()], sd[prior.index.to_numpy()] = prior.m.to_numpy(), prior.s.to_numpy()
        age_slot[trees] = torch.tensor(prior.p.to_numpy(), dtype=age_slot.dtype)
        batch['has_age_prior'][trees] = 1.0
        batch['age_known_bias'][trees] = torch.tensor((prior.pm.astype(bool) & (prior.d >= KNOWN_BIAS_DIA)).to_numpy(), dtype=torch.float32)
        batch['age_prior_planted'][trees] = torch.tensor(prior.pm.astype(bool).to_numpy(), dtype=torch.float32)   # D85 am. 4
    batch['age_prior_mean'], batch['age_prior_sd'], batch['age_slot'] = torch.tensor(mean), torch.tensor(sd), age_slot

    with calibration.one_thread():                        # the same tensors in every process (see one_thread)
        n, T = batch['valid'].shape
        years = batch['covariates'][..., YEAR_CHANNEL] * 20.0
        measured = batch['has_dia'] > 0
        slots = torch.arange(T)[None].expand(n, -1)
        first = torch.where(measured, slots, torch.full_like(slots, T)).min(1).values
        last = torch.where(measured, slots, torch.full_like(slots, -1)).max(1).values
        first_i, last_i = first.clamp(max=T - 1)[:, None], last.clamp(min=0)[:, None]
        span = (years.gather(1, last_i) - years.gather(1, first_i))[:, 0]
        dia = torch.exp(batch['log_dia'])
        rate = (dia.gather(1, last_i) - dia.gather(1, first_i))[:, 0] / span.clamp(min=1e-6)
        batch['has_growth_rate'] = ((first < T) & (last > first) & (span >= COUPLING_MIN_YEARS)).float()
        batch['log_growth_rate'] = torch.log(rate.clamp(min=RATE_FLOOR)) * batch['has_growth_rate']
        at = batch['age_slot'][:, None]
        batch['dia_at_age_slot'] = torch.where(batch['has_dia'].gather(1, at)[:, 0] > 0, dia.gather(1, at)[:, 0], torch.zeros(n))
        batch['crown_class_at_age_slot'] = torch.where(batch['has_crown_class'].gather(1, at)[:, 0] > 0, batch['crown_class'].gather(1, at)[:, 0], torch.zeros(n)).long()
        batch['log_anchor_age'], batch['has_anchor'] = torch.zeros(n, T), torch.zeros(n, T)
        if 'anc_agedia' in rows:                          # D74: breast-height ages of linked site trees (fit plots only)
            age = rows.anc_agedia.to_numpy(float)
            usable = visible & np.isfinite(age) & (np.nan_to_num(age) > 0)
            batch['log_anchor_age'][tree[usable], slot[usable]] = torch.tensor(np.log(age[usable]), dtype=torch.float32)
            batch['has_anchor'][tree[usable], slot[usable]] = 1.0
        batch['height_method'] = torch.zeros(n, T, dtype=torch.long)
        if 'htcd' in rows:                                # D74: visual heights get their own scale; modelled heights are not observations
            method = rows.htcd.to_numpy(float)
            visual, modelled = np.isin(method, (2.0, 3.0)), method == 4.0
            batch['height_method'][tree[visual], slot[visual]] = 1
            batch['has_ht'][tree[modelled], slot[modelled]] = 0.0
        softwood = np.zeros(n, np.float32)
        if 'sftwd_hrdwd' in rows: softwood[tree] = (rows.sftwd_hrdwd.to_numpy(object) == 'S').astype(np.float32)
        batch['softwood'] = torch.tensor(softwood)
        calibration.reset_constants(batch)
