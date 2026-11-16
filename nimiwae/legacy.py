"""The names the code used before D99, for what was saved or written against them: old scripts, saved models, the reference."""

BATCH_KEYS = {    # old tensor name -> name in the package
    'lD': 'log_dia', 'lH': 'log_ht', 'mD': 'has_dia', 'mH': 'has_ht', 'cr': 'crown_ratio', 'mcr': 'has_crown_ratio', 'cc': 'crown_class', 'mcc': 'has_crown_class',
    'v': 'valid', 'hid': 'hidden', 'real': 'recorded', 'sampled': 'sampled', 'psamp': 'sampled_share', 'llim': 'log_tally_limit', 'llo': 'log_lower_limit',
    'fmp': 'forest_microplot_share', 'lex': 'log_existence_limit', 'ev': 'evidence', 'mode': 'absence', 'cov': 'covariates', 'in_span': 'in_span',
    'dmg': 'damage', 'm_dmg': 'has_damage', 'brk': 'broken_top', 'm_brk': 'has_broken_top', 'cl': 'cull_class', 'm_cl': 'has_cull_class',
    'sp': 'species_group', 'l3': 'ecoregion', 'maj': 'major_group', 'fty': 'forest_type', 'scl': 'site_class', 'phy': 'physiography', 'snum': 'site_numbers',
    'summ': 'record_summaries', 'spc': 'species', 'rcd': 'reconcile_code', 'f': 'first_record', 'l': 'last_record', 'cause': 'end_cause', 'moved': 'moved',
    'ndef': 'has_end', 'cref': 'log_reference_size', 'evf': 'event_features', 'evt': 'event_flag', 'old_list': 'old_list',
    'nbi': 'neighbour_records', 'nbc': 'neighbour_count', 'ctx_uid': 'record_table_id', 'pvi': 'plot_visit', 'pvc': 'plot_record_count', 'spcd_raw': 'species_code',
    'soil': 'soil', 'l0': 'years_to_breast_height', 'af_mu': 'age_prior_mean', 'af_sd': 'age_prior_sd', 'la': 'age_slot', 'af_has': 'has_age_prior',
    'age_known_bias': 'age_known_bias', 'af_P': 'age_prior_planted', 'has_rate': 'has_growth_rate', 'lrate': 'log_growth_rate', 'dia_la': 'dia_at_age_slot',
    'cc_la': 'crown_class_at_age_slot', 'anc_y': 'log_anchor_age', 'anc_m': 'has_anchor', 'htcls': 'height_method', 'af_shift': 'age_prior_shift',
    'af_sdf': 'age_prior_sd_factor', 'miss_keep': 'miss_keep', 'age_sl': 'age_lower_tail', 'softwood': 'softwood', 'miss_elig': 'miss_eligible',
    'miss_eps_t': 'miss_rate', 'miss_rho_t': 'repeat_miss_rate',
    'p_mD': 'hidden_dia_mask', 'p_lD': 'hidden_log_dia', 'p_var': 'hidden_dia_variance', 'p_mE': 'hidden_existence_mask', 'p_E': 'hidden_existence',
}
assert len(set(BATCH_KEYS.values())) == len(BATCH_KEYS), 'two old tensor names map to one new name'
ROW_COLUMNS = {'_tid': 'tree_index', '_pos': 'slot_index'}      # the columns the build adds to the frame rows

JOINT_KEYS = {'lw': 'log_weight', 'lw_dreg': 'log_weight_dreg', 'lpost': 'log_end_posterior', 'D': 'dia', 'H': 'ht', 'p1': 'exists', 'lsdisc': 'log_sd_dia',
              'z': 'z', 'born': 'born', 'g': 'severity', 'a': 'disturbance', 'r': 'effects'}     # the keys of model.joint's result

# parameters: old attribute -> attribute in the package (a prefix of the saved name)
_PARAMETERS = {
    'st_q.e': 'encoder_statics.embeddings', 'st_q.out': 'encoder_statics.output', 'st_p.e': 'prior_statics.embeddings', 'st_p.out': 'prior_statics.output',
    'ercd': 'reconcile_embedding', 'ecc': 'crown_class_embedding', 'qin': 'encoder_input', 'qtr': 'encoder', 'qout': 'encoder_head', 'prior': 'prior_head',
    'din': 'decoder_covariates', 'dz': 'decoder_latent', 'dtr': 'decoder', 'dout': 'decoder_head',
    'lsdisc': 'log_sd_dia', 'lsH': 'log_sd_ht', 'lscr': 'log_sd_crown_ratio', 'lrho': 'label_error', 'lsHc': 'log_sd_ht_method', 'flow': 'flow',
    **{f'{old}.{a}': f'{new}.{b}' for old, new in (('l2q', 'encoder_subplot'), ('l2p', 'decoder_subplot'))
       for a, b in (('phi', 'record_embedding'), ('inp', 'input'), ('tr', 'transformer'), ('out', 'output'), ('phip', 'plot_record_embedding'))},
    'grk': 'growth.rate', 'gra': 'growth.excess', 'grp': 'growth.shape', 'evs': 'growth.split', 'evc': 'growth.change',
    'cf_b': 'growth.blend', 'cf_f': 'growth.speed', 'cf_g': 'growth.fast', 'cf_h': 'growth.slow', 'cf_o': 'growth.readout',
    'cs_g': 'growth.curve', 'cs_e': 'growth.curve_offset', 'c_m': 'growth.mean', 'c_s': 'growth.spread', 'c_net': 'growth.effect_posterior',
    'h_c': 'growth.conditions', 'h_p': 'growth.scales', 'h_beta': 'growth.height_slope', 'h_ev': 'growth.response', 'h_b': 'growth.rate',
    'h_x': 'growth.cell', 'h_o': 'growth.readout',
    'g_w': 'growth.disturbance.weights', 'g_fx': 'growth.disturbance.effects', 'g_net': 'growth.disturbance.posterior',
}
_CELL = {'ct_x': 'start', 'ct_f': 'speed', 'ct_h': 'target', 'ct_o': 'readout'}       # under growth (cft, cftx) or growth.cell (the regime and ceiling cells)


def parameter_name(old, growth):
    """the package's name of a parameter saved under `old` by a model with growth form `growth`"""
    table = {**_PARAMETERS, **{k: ('growth.' if growth in ('cft', 'cftx') else 'growth.cell.') + v for k, v in _CELL.items()}}
    for prefix in sorted(table, key=len, reverse=True):
        if old == prefix or old.startswith(prefix + '.'): return table[prefix] + old[len(prefix):]
    raise KeyError(f'no new name for the saved parameter {old}')


def translate_state(state, growth):
    """a state dict saved before D99 -> the package's names; one to one"""
    new = {parameter_name(k, growth): v for k, v in state.items()}
    assert len(new) == len(state), 'two saved parameters map to one name'
    return new
