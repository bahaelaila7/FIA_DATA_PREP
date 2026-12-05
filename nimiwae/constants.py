"""Every fixed number and name list of the model, with the decision that set it (DECISIONS.md)."""
import math

# ---- sizes of the model
MAX_SLOTS = 8                 # visits per tree lineage
LATENT_DIM = 16               # z; z[0] is the age latent when the model has an age
MODEL_WIDTH = 64
CELL_STATE = 32               # D92: state of the growth cells
SPLINE_BINS = 8               # D97: bins of the species curve
TREE_PRIOR_STATE = 8          # D98: state of the population cell (hic)

# ---- observation model
EXISTENCE_STEEPNESS = 40.0    # soft step of "the latent diameter is at the limit" on log DIA
BIRTH_STEEPNESS = 2.0         # D70: per year; the breast-height step is about half a year wide
IMPOSSIBLE = -1e4             # log probability of what the evidence rules out
LABEL_ERROR_MAX = 0.05        # ceiling of the learned error rate of soft labels
HALF_UNIT = 0.05              # DIA is recorded to 0.1 in: a tally limit sits half a unit below its nominal value
BASAL_AREA_PER_IN2 = 0.005454  # ft2 per in2 (basal area = this x DIA^2)
ANCHOR_SD = 0.10              # D74: log-scale width of a ring-count breast-height age
HEIGHT_T_DF = 4.0             # D74: Student-t degrees of freedom of log HT residuals
RATE_FLOOR = 0.02             # D74: in / yr; an observed DIA change at or below it reads as this rate

# ---- keys and code lists
TREE_KEY = ['statecd', 'unitcd', 'countycd', 'plot', 'subp', 'tree']
SUBPLOT_KEY = TREE_KEY[:5]
NORMALISED_COLUMNS = ('sicond', 'slope', 'tm_n', 'pp_n', 'vp_n')
TREATMENT_CODES = [10, 20, 30, 40, 50]
DISTURBANCE_CODES = [10, 20, 30, 40, 50, 60, 70, 80, 90]
COVARIATES = (['competition', 'stems', 'temperature_anomaly', 'precipitation_anomaly', 'vapour_anomaly', 'subplot_increment', 'has_subplot_increment',
               'plot_increment', 'has_plot_increment', 'plot_neighbours', 'canopy', 'has_canopy', 'year', 'interval']
              + [f'treatment_{c}' for c in TREATMENT_CODES] + [f'disturbance_{c}' for c in DISTURBANCE_CODES])
HAND_BUILT_NEIGHBOUR_COVARIATES = ['competition', 'stems', 'subplot_increment', 'has_subplot_increment']   # D91: what `nohand` zeroes (the subplot level replaces them)
YEAR_CHANNEL, INTERVAL_CHANNEL = COVARIATES.index('year'), COVARIATES.index('interval')   # years since 2000 / 20; years since the previous slot / 10
CANOPY_CHANNEL, HAS_CANOPY_CHANNEL = COVARIATES.index('canopy'), COVARIATES.index('has_canopy')
DAMAGE_GROUPS = [1, 2, 3, 4, 5, 6, 7, 8, 9]   # DAMAGE_AGENT_CD // 10000: insect, disease, fire, animal, abiotic, competition, human, multi, other
N_RECORD_SUMMARIES = 9
EVIDENCE = {'none': 0, 'true_hard': 1, 'false_hard': 2, 'true_soft': 3, 'false_soft': 4}      # what a slot says about existence
ABSENCE = {'cutoff': 0, 'ignore': 1, 'missed': 2, 'interval': 3}                              # how a slot without a record is read
CUT_FATES = ('silvicultural_death', 'harvest_inferred', 'disappeared_inferred_removal')
SOIL_COLUMNS = [f'soil_{c}' for c in ('clay', 'sand', 'silt', 'soc', 'bd', 'ph', 'cec', 'depth_restriction', 'rock_frag', 'depth_bedrock')]

# D90 item 4: neighbour fates: counts of the subplot's other trees alive at the previous visit, by recorded outcome, below (s) and at or
# above (t) the subplot tally level
NEIGHBOUR_FATE_GROUPS = ['fire', 'wthr', 'biot', 'othr', 'cut']
NEIGHBOUR_FATE_COLUMNS = [f'nf_{g}_{level}' for level in ('s', 't') for g in NEIGHBOUR_FATE_GROUPS] + ['nf_n_s', 'nf_n_t']
# D92 am. 3: the recorded disturbance / treatment years (crew estimates, never a date) as the position of the year's middle in the interval
EVENT_YEAR_COLUMNS = ['ev_d_yr', 'ev_d_cont', 'ev_t_yr']
N_EVENT_YEAR_CHANNELS = 5
# D104: the climate at the plot (monthly PRISM rasters over the half-mile disc around the public coordinates; nimiwae104_frame.py), beside
# the ecoregion's. Per slot: frame column -> what it is divided by (a spread near 1 on the fitting rows). Per tree: the plot's normals,
# standardised on the fitting rows, and one number that says the plot has no value
DISC_CHANNELS = {'dc_tm_anom': 0.5, 'dc_pp_anom': 0.1, 'dc_vp_anom': 1.0, 'dc_pp_low': 0.2, 'dc_vp_high': 2.0}
DISC_NORMAL_COLUMNS = ('dc_tm_n', 'dc_pp_n', 'dc_vp_n', 'dc_tn_cold', 'dc_tx_warm', 'dc_pp_season')
N_DISC_CHANNELS, N_DISC_NORMALS = len(DISC_CHANNELS), len(DISC_NORMAL_COLUMNS) + 1
# D105: what the stand shows at a visit (nimiwae105_frame.py), per slot, after every other channel, at the registered scales. The seedlings
# counted on the plot's OTHER microplots, of the tree's species and of all (log1p of the mean a microplot), a flag "not known", how many
# microplots that is (over 3); the stand's age (log1p over 5) and its flag "not known"; its two size classes as flags, each with a flag
# "not known"; the other trees under 5 in on the subplot and on the plot's other subplots, of all species and of the tree's: log1p of how
# many, and their mean diameter in 5 in (0 where there is none: no such tree, which the count beside it says)
STAND_SEEDLINGS = ('st_seed_same_oth', 'st_seed_all_oth')
STAND_SIZE_CLASSES = {'st_stdsz': (1, 2, 3, 5), 'st_fldsz': (0, 1, 2, 3, 4, 5)}
STAND_SMALL_COUNTS = ('st_small_n_sub', 'st_small_same_n_sub', 'st_small_n_oth', 'st_small_same_n_oth')
STAND_SMALL_DIAMETERS = ('st_small_dia_sub', 'st_small_same_dia_sub', 'st_small_dia_oth', 'st_small_same_dia_oth')
STAND_COLUMNS = STAND_SEEDLINGS + ('st_micro_oth', 'st_age') + tuple(STAND_SIZE_CLASSES) + STAND_SMALL_COUNTS + STAND_SMALL_DIAMETERS
N_STAND_CHANNELS = len(STAND_SEEDLINGS) + 2 + 2 + sum(len(codes) + 1 for codes in STAND_SIZE_CLASSES.values()) + len(STAND_SMALL_COUNTS) + len(STAND_SMALL_DIAMETERS)   # 26
# D96: the recorded events of an interval: treatment shares, disturbance shares but code 60, neighbour-fate shares at both levels
N_EVENT_FEATURES = len(TREATMENT_CODES) + len(DISTURBANCE_CODES) - 1 + 2 * len(NEIGHBOUR_FATE_GROUPS)
EVENT_FLAG_MIN_NEIGHBOURS, EVENT_FLAG_LOSS = 4, 0.25   # D95: an event = at least 4 neighbours with an outcome, 25 % of them dead or cut

# D91 stage A: the records of the other trees a slot reads
RECORDS_PER_SUBPLOT_VISIT = 60    # the largest subplot visit in R4: none is truncated
RECORDS_PER_PLOT_VISIT = 128      # D93: records of the plot's other subplots
RECORD_FEATURES = ['live', 'closure', 'gone', 'cut', 'fire', 'weather', 'biotic', 'other', 'log_dia', 'log_ht', 'has_ht', 'crown_ratio', 'has_crown_ratio',
                   'softwood', 'small', 'increment', 'has_increment']

# ---- growth forms (the names are the command line's)
DISTURBANCE_BACKGROUND = -2.14    # D96: prior mean of the disturbance latent with no recorded event: P(disturbed) = 1.61 %
CEILING_QUANTILE, CEILING_MIN_RECORDS = 0.99, 200      # D97 am. 5: a species' reference size and the records it needs
CEILING_LOW, CEILING_HIGH, CEILING_SPREAD = 0.75, 2.0, 0.3   # the ceiling's mean as multiples of the reference; cap of the tree effect's spread
# D98 caps: tree-effect spread over the population rate; slowdown and fade per year; spread of the response strength and of the height offset
TREE_RATE_SPREAD, SLOWDOWN_MAX, FADE_MAX, RESPONSE_SPREAD, HEIGHT_SPREAD = 0.7, 0.1, 0.3, 0.3, 0.35
RESPONSE_STEP_MAX, RESPONSE_LOG_FACTOR_MAX, RELAXATION_MAX = 0.3, math.log(3.0), 2.0   # in / yr; factor within 1/3..3; per year
# D103 caps: the spread of a tree's level (log rate); the reading's noise (in: floor, range) and its departure (a share of the inches grown);
# the measured departure of an interval (log of measured over population rate) is read within +- this
LEVEL_SPREAD, READING_NOISE, READING_DEPARTURE, MEASURED_DEPARTURE_MAX = 1.5, (0.01, 1.0), 1.0, 3.0
MIN_DIAMETER, BACK_STEPS = 0.01, 3   # D103 am. 1: a path worked back from the first reading does not go below this (in); fixed-point steps that invert the forward step
N_HISTORY = 10                       # D103 am. 3: the inputs of the tree's measured history and its height before a slot (trh)
READING_TOLERANCE = (0.02, 0.06)     # FIA's tolerance of a diameter reading as the model has it (model.dia_log_sd): a share of the diameter, and inches
HEIGHT_INTERCEPT_RANGE, HEIGHT_SLOPE_MAX = (0.5, 4.5), 1.5   # log HT = intercept + slope log DIA

# ---- age (D70 - D85)
AGE_PRIOR_DEFAULT = (math.log(25.0), 0.8)       # trees with no usable record: wide, not a measurement
YEARS_TO_BREAST_HEIGHT = dict(S=2.0, H=5.0)     # frames without an `l0` column
KNOWN_BIAS_DIA = 15.0                            # D79: planted-model priors at DIA >= this are a known exception
COUPLING_MIN_DIA, COUPLING_MIN_YEARS = 5.0, 1.0  # D74: no coupling below 5 in; a rate needs measurements this far apart
COUPLING_WEST_RATIO = {4: 0.61, 5: 0.43}         # D74: strength for intermediate / overtopped trees relative to classes 1-3
SAPLING_COUPLING, SAPLING_RATE_RANGE = -0.1689, (0.02, 0.1518)   # D78: per log (in / yr); the rates it was calibrated on
MISS_DIA_RANGE, MISS_QUANTILE = (5.0, 7.0), 0.99  # D76: the largest plausible growth comes from trees this size
TAIL_MIN_ANCHORS = 200                            # D85: anchors below the prior median a tail width needs
SCORE_GRID = dict(G=61, zmax=3.6)                 # the age grid the cross-validation scores on
PRODUCT_GRID = dict(G=135, zmax=8.04)             # the products' grid: same spacing, wide enough for every held tree (D70 am. 18)

# ---- defaults of the networks
ARCHITECTURE_DEFAULT = dict(layers=2, d=64)                        # D82
FLOW_DEFAULT = dict(layers=6, hidden=64, bins=8, bound=5.0)        # D73
PRACTICE_AREA_RATIO = (24.0 ** 2 - 6.8 ** 2) / 6.8 ** 2            # D93: the subplot outside the microplot over the microplot
PRACTICE_BATCH = 64
