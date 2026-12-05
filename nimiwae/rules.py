"""The frame rules of a run: which optional inputs the tensors carry. A rule is fixed when the vocabulary is made (training) and saved
with it under vocabulary['frame'], so every later build of that run follows the same rules."""
from typing import NamedTuple

RULE_NAMES = ('d90', 'nbfate', 'pool', 'nohand', 'evyr', 'plotpool', 'evt', 'trig', 'ceil', 'hier', 'disc', 'stand')   # as saved and as on the command line


class FrameRules(NamedTuple):
    closures: bool          # d90: a sized closure is a measurement; the graduation cutoff on later slots
    neighbour_fates: bool   # nbfate (D90): the neighbour-fate channels join the covariates
    subplot_level: bool     # pool (D91): slots read the records of the other trees of their subplot
    no_hand_inputs: bool    # nohand (D91): the hand-built neighbour covariates are zeroed
    event_years: bool       # evyr (D92): the recorded event years join the covariates
    plot_level: bool        # plotpool (D93): slots also read the plot's other subplots
    event_flag: bool        # evt (D95): one flag per interval with a recorded event
    disturbance_trigger: bool   # trig (D96): the forms with a disturbance latent
    reference_sizes: bool   # ceil (D97): every tree carries its species' reference size
    tree_prior: bool        # hier (D98): the forms with a prior over trees
    disc_climate: bool      # disc (D104): the climate at the plot joins the covariates and the statics, beside the ecoregion's
    stand_inputs: bool      # stand (D105): what the stand shows at a visit joins the covariates: seedlings, the stand's age and size classes, the small trees

    @property
    def event_features(self):
        """the recorded events of every interval are built: the trigger's prior (D96) and the population's responses (D98) read them"""
        return self.disturbance_trigger or self.tree_prior


def frame_rules(vocabulary):
    """the rules of a vocabulary; all off when it has none (vocabularies from before D90)"""
    saved = (vocabulary or {}).get('frame', {})
    return FrameRules(*(bool(saved.get(name)) for name in RULE_NAMES))


def check_rules(rules):
    assert not (rules.no_hand_inputs and (rules.neighbour_fates or not rules.subplot_level)), \
        'nohand replaces the hand-built neighbour inputs by the subplot level: it needs pool and excludes nbfate'
    assert rules.subplot_level or not rules.plot_level, 'plot-level pooling feeds the subplot level: it needs pool'
