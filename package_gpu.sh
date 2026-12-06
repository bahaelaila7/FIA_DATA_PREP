#!/usr/bin/env bash
# Bundle what a GPU machine needs for the D70 cross-validation; it needs no database. Usage: bash package_gpu.sh DATA_DIR OUT.tar
# CODE_ONLY=1: the data stay out (under 1 MB instead of about 250 MB): for a machine that already holds this frame from a full bundle;
# unpacked over that folder, run.sh checks that data/seq.parquet is the frame the bundle was made for (data.md5) and stops if it is not.
set -euo pipefail
DATA=$1; OUT=$2; W=$(mktemp -d); mkdir -p "$W/nimiwae70/data"
cp nimiwae56.py nimiwae_flow.py nimiwae70.py nimiwae70_score.py nimiwae70_cv.py nimiwae70_cv_legacy.py nimiwae70_verify.py nimiwae70_flowcheck.py nimiwae70_gatepull.py nimiwae70_d85test.py nimiwae70_layer.py nimiwae90_check.py nimiwae_watch.py nimiwae98_turn.py nimiwae93_diag.py nimiwae109_flow.py nimiwae_golden.py nimiwae103_variant.py "$W/nimiwae70/"
mkdir -p "$W/nimiwae70/nimiwae_jax" && cp nimiwae_jax/*.py "$W/nimiwae70/nimiwae_jax/"
mkdir -p "$W/nimiwae70/nimiwae/jax" "$W/nimiwae70/tests" && cp nimiwae/*.py "$W/nimiwae70/nimiwae/" && cp nimiwae/jax/*.py "$W/nimiwae70/nimiwae/jax/" && cp tests/nimiwae_port_*.py tests/nimiwae_equivalence.py tests/nimiwae_d103.py tests/nimiwae_d104.py tests/nimiwae_d105.py tests/nimiwae_d107.py tests/nimiwae_d93_apart.py tests/nimiwae_d109.py "$W/nimiwae70/tests/"   # D99: the package the command runs, and its checks against the code of before
md5sum "$DATA/seq.parquet" | cut -d' ' -f1 > "$W/nimiwae70/data.md5"            # the frame this bundle's code, lines and checks are made for
if [ "${CODE_ONLY:-0}" = 1 ]; then rmdir "$W/nimiwae70/data"                    # nothing of data/ in the tar: unpacking leaves the machine's own in place
else cp "$DATA/seq.parquet" "$DATA/site_refs.parquet" "$DATA/site_refs_d70.parquet" "$DATA/planted_refs.parquet" "$DATA/ht_refs.parquet" "$W/nimiwae70/data/"; fi
[ -n "${LINES102:-}" ] && cp "$LINES102" "$W/nimiwae70/d102_lines.parquet"   # D102: the reference lines of the forecasting test, made in the open on this frame (--lines102)
cat > "$W/nimiwae70/requirements.txt" <<R
torch
# training (JAX is the default backend since D91; BACKEND=torch avoids it): pip install -U "jax[cuda12]" flax optax   (tested with jax 0.12.0.1, flax 0.12.12, optax 0.2.8)
numpy==2.4.6
pandas==3.0.3
pyarrow==24.0.0
R
cat > "$W/nimiwae70/run.sh" <<'R'
#!/usr/bin/env bash
# Cross-validation on the GPU machine. Usage: [D74=1] [Q=flow] [BACKEND=jax] [G1RESCORE=out/cv72] [GRIDRESCORE=out/cv74flow] bash run.sh [device]
#   default        Gaussian q, no D74, into out/cv72                       (Q=flow: out/cv72flow, D73)
#   D74=1          anchors + calibrated age-vigour coupling + HTCD heights, into out/cv74 (DECISIONS D74)
#   D74=1 D76=1    D74 plus the crew-miss rate (DECISIONS D76), into out/cv76 (with Q=flow: out/cv76flow, compared against cv74flow)
#   BACKEND=jax    train with nimiwae_jax (D75), score with the same PyTorch code; output folder gets _jax (e.g. out/cv74flow_jax)
#   G1RESCORE=DIR  no training: score DIR's saved age-on checkpoints on both G1 sets into DIR_g1 (cv72 vs cv74 on the same trees), then exit
#   POST=d76       no training: everything after cv76flow in one go (needs out/cv76flow and out/cv74flow, both finished): gatepull on both,
#                  eps x0.5 and x2 on cv76flow, cv74flow's grid completion (in parallel over the GPUs; finished pieces are skipped on a rerun),
#                  then the D76 verdict (out/cv76flow/d76_compare.json) and the summary with baselines and age_limits. Then copy both folders back.
#   PROBE=d82      the capacity / data probe (DECISIONS D82) on fold 0, age on: base, deep (4 + 4 layers), wide (width 128), all trees, 24 epochs,
#                  then the rule (out/d82_compare.json). The base configuration is D74 + flow, plus D76 when D76=1 (set it from D76's verdict).
#                  Build this bundle from the frame the next CV uses (d78). Resumable; finished arms are skipped.
#   PROBE=d86      capacity round 2 (DECISIONS D86) on fold 0, age on, every fit tree: alltrees (default network, the reference), deep (4 + 4 layers),
#                  wide (width 128), deepwide (both); Q=flow D74 D76 D85 (sigma_L per direct model), PyTorch, 48 epochs (checkpoints 24 / 36 / 48);
#                  then fold-0 gate pulls at 48 per arm (tag d86) and the rule (out/d86_compare.json). Build this bundle from d78. Resumable per epoch.
#   PROBE=d86x     extend D86's arms (out/d86_*, finished here, train_state.pt kept) from 48 to D86X_EPOCHS (default 60) epochs: the same setup
#                  continued exactly (Schedule-Free, past warmup), checkpoint scored, fold-0 gate pulls at that epoch, and a READING at it
#                  (out/d86_compare_e60.json; D86's verdict stays the epoch-48 rule). Arms: D86X_ARMS (default "alltrees deep wide deepwide").
#   LAYER=ga       no training (DECISIONS D88, D90): NIMIWAE completions of Georgia's TRAIN + VAL plots for the Forest Explorer layer, from
#                  the arm out/d91_compare.json adopted (else out/d91_ref; without a D91 comparison, the D90 verdict), epoch 60
#                  (LAYER_RUN / LAYER_EPOCH override), into out/layer_ga_d90
#                  (lineages.parquet + meta.json): one draw set per batch, K = LAYER_K (default 2000), the D90 closure / cutoff rule at inference.
#                  Then D90's product checks (out/layer_ga_d90/d90_check.json). Build this bundle from the d90 frame. Resumable per chunk.
#                  Copy out/layer_ga_d90 back; the FE tables are built locally (nimiwae_fe_layer.py).
#   POST=d90e1     no training (D90 am. 3): E1 of out/d90_frame and out/d90_nbfate at epoch 60 rescored with instance rows (scored + unused held
#                  plots, 3 scoring seeds), then the paired plot bootstrap of the difference (out/d90_e1.json).
#   PROBE=d91      DECISIONS D91 stage A on fold 0, D90's setup, 60 epochs, trained with JAX (needs jax[cuda12], flax, optax; the equivalence
#                  check runs first): ref (--d90 1 --nbfate 1: the adopted setup again, same backend), pool (--d90 1 --pool 1 --nohand 1) and
#                  pool_nf (--d90 1 --nbfate 1 --pool 1), into out/d91_{ref,pool,pool_nf}. Resumable per epoch. Then POST=d91.
#                  To stop cleanly: `touch out/STOP` (every arm finishes its epoch, saves and exits); remove out/STOP and rerun to resume.
#                  Scored checkpoints: CKPTS (default 12,24,36,48,60; the first D91 run used 24,36,48,60, and a resumed run keeps
#                  whatever was scored before).
#   POST=d91       no training: out/d91_ref, out/d91_pool, out/d91_pool_nf and out/d90_nbfate (the backend reading) rescored on all held plots with 3 scoring seeds
#                  (rows91_e60.parquet each), then the registered bars with paired plot bootstraps (out/d91_compare.json).
#   PROBE=d92      DECISIONS D92 on fold 0, D90's setup, JAX, 60 epochs: the growth laws crx (Chapman-Richards with a persistent regime and one
#                  change point per interval, am. 3), crx_yr (crx + the recorded event years as inputs), cr, cfc, and the cell with a split
#                  (cfcx, cfcx_yr; am. 5) (D92_ARMS picks; finished arms are skipped) on the frame
#                  rules of the arm D91 adopted (out/d91_compare.json; D92_BASE=pool|pool_nf|ref overrides), into out/d92_{cr,cfc}.
#                  One arm at a time unless P is set. Resumable per epoch; `touch out/STOP` stops cleanly. Then POST=d92.
#   PROBE=d95      DECISIONS D95 on fold 0, JAX, 60 epochs: growth forms whose constraint cannot be escaped, on the rules of the base d92_cft
#                  (D95_BASE overrides): crp and cfp (one regime per tree), cre and cfe (a new regime only at a recorded event). D95_ARMS picks.
#   POST=d95       no training: the base and the arms rescored (all held plots, 3 scoring seeds), then out/d95_compare.json: no harm against
#                  the base is the bar; `winner` is the run D94 goes on with (the base if no arm is without harm).
#   PROBE=d96      DECISIONS D96 on fold 0, JAX, 60 epochs: the tree-level disturbance latent on Chapman-Richards (crd) and on the time-true cell
#                  (cfd), on the rules of d92_cft (D96_BASE overrides). D96_ARMS picks.
#   POST=d96       no training: the controls (d92_cr for crd, d92_cft for cfd; D96_CR / D96_BASE override) and the arms rescored (the arms with
#                  the handle readings), then out/d96_compare.json: no harm against the control and the handle bar; `winner` is the form D94
#                  goes on with (none if no arm meets both: then `undecided` lists the arms that need a separate decision).
#   PROBE=d97      DECISIONS D97 on fold 0, JAX, 60 epochs: one ceiling per tree for life, on the rules of d92_cft (D97_BASE overrides): a learned
#                  curve per species (csk), Chapman-Richards (crk) and the cell with a ceiling (cfk), each with the disturbance trigger; then the
#                  same three without it (csa, cra, cfa). D97_ARMS picks (e.g. D97_ARMS="csk crk cfk").
#   POST=d97       no training: the controls (d92_cr for cs* / cr*, d92_cft for cf*; D97_CR / D97_BASE override) and the arms rescored (with the
#                  ceiling and handle readings), then out/d97_compare.json: `winner` is the form D94 goes on with (D96's if that is better,
#                  none if no arm meets its bars; `undecided` lists the arms that need a separate decision).
#   PROBE=d98      DECISIONS D98 on fold 0, JAX, 60 epochs: a prior over trees, on the rules of d92_cft (D98_BASE overrides): the population's
#                  rate with a capped tree effect (hir), and the same as a cell (hic). D98_ARMS picks.
#   POST=d98       no training: the control and the arms rescored (with the prior readings), then out/d98_compare.json: `winner` is the form
#                  D94 goes on with (none if no arm meets the bars; `undecided` lists an arm that misses the size bar only: a separate decision).
#   PROBE=d101     DECISIONS D101 on fold 0, JAX, 60 epochs, on the rules of d92_cft (D101_BASE overrides): the proposal in the prior's coordinates
#                  and variance limits that pass a gradient, for the control rebuilt (cft) and D98's two forms (hir, hic): out/d101b_<arm>. D101_ARMS picks.
#   POST=d101      no training: the base and the arms rescored, every checkpoint read by nimiwae98_turn.py (out/d101_turn.json: is each run
#                  a clean reading?), then out/d101_compare.json: d101b_cft against the base, the arms against d101b_cft; `adopt` goes on.
#   PROBE=d103     DECISIONS D103 on fold 0, JAX, 60 epochs, on the rules of d92_cft (D103_BASE overrides): a level per tree on a path that
#                  starts every interval at the last visible reading, with its own Student-t reading error. D103_ARM picks the form: trh
#                  (am. 3, the default: the tree's measured history as plain inputs of the rate, and before the first reading a step that
#                  reads the hidden slot; trained with the predictive term on practice copies, --pred 1, added here), trb (am. 2: tra
#                  without the free departure before the first reading), tra (am. 1: before the first reading the
#                  path runs backward from it, the population reads the subplot level) or trm (the first build): out/d103_<arm>.
#                  D103_D101=1 adds D101's switch. The form's checks (tests/nimiwae_d103.py) run first. Resumable per epoch. Then POST=d103.
#   PROBE=d104     DECISIONS D104 on fold 0, JAX, 60 epochs: the adopted setup (the base D104_BASE, default d92_cft: its frame rules, growth cft)
#                  with the climate at the plot beside the ecoregion's (--disc 1), into out/d104_cft. Needs the d104 frame (this bundle's
#                  data; the base and every earlier run read it as they read d92: the rows are the same). The rule's checks run first.
#                  D104_SEED=1 trains the same arm once more with another seed, into out/d104_cft_s1. Resumable per epoch.
#   POST=d104      no training: the base and out/d104_cft (and the second seed, where finished) rescored on the D91 ruler, every checkpoint
#                  read by nimiwae98_turn.py (out/d104_turn.json), the forecasting test of these runs (out/d104_forecast.json; D102's own
#                  file is not touched), then out/d104_compare.json: no harm, the gains, `verdict` and `adopt`.
#   POST=d103      no training: the base and out/d103_<arm> rescored on the D91 ruler, every checkpoint read by nimiwae98_turn.py
#                  (out/d103_<arm>_turn.json: a clean reading?), the forecasting test on every finished run (as POST=d102, with the D103
#                  runs; paired against d92_cr), then out/d103_<arm>_compare.json: T1, T2, the accuracy bars against the base and `adopt`.
#                  D103_FREE_OFF=1 (am. 2; no training): out/d103_tra is first copied to out/d103_tra0 with its free departure switched
#                  off (nimiwae103_variant.py) and that copy is what is scored: out/d103_tra0_compare.json. A reading, not a candidate.
#   POST=d102      DECISIONS D102, no training: the forecasting test (a tree's last record hidden, forecast from its earlier ones) on the
#                  epoch-60 models in out/ (D102_RUNS picks; runs that are not there are skipped), then out/d102_compare.json: every run
#                  against the open reference lines this bundle carries (d102_lines.parquet). Finished runs are kept. D102_EPOCH reads
#                  another checkpoint (out/d102_e<epoch>_compare.json); D102_REF names the run the others are paired against.
#   PROBE=d94      DECISIONS D94 on fold 0, JAX: D101's adopted run, else D98's winner, else D97's, else D96's, else D95's (else what D92 adopted, else d91_pool; D94_BASE=<run folder> overrides) trained again with three
#                  times the draws, two ways: k96 (K = 96, 60 epochs) and e180 (K = 32, 180 epochs, checkpoints 60 / 120 / 180). D94_ARMS picks.
#   POST=d94       no training: the base run and both arms on the D93 ruler, then out/d94_compare.json (which setting D93 uses) and
#                  out/d94_noise.json (e180 at epoch 60 against the base: the same setup trained twice).
#   PROBE=d105     DECISIONS D105 on fold 0, JAX, 60 epochs, on the setup of the base run (D105_BASE, default d92_cft; its rules, growth law and K
#                  from its own q.json): stand (the frame rule --stand 1: what the stand shows at a visit as plain inputs of every slot) into
#                  out/d105_stand, and all (the rule with D93's plot level and predictive score) into out/d105_all. D105_ARMS picks. The data
#                  must be the d105 frame (nimiwae105_frame.py); the rule's checks (tests/nimiwae_d105.py) run first. Resumable per epoch.
#   POST=d105      no training: the base and the arms on the D93 ruler, then D93's bars (out/d105_compare.json). D105_ARMS=finished compares the
#                  arms that are trained to the end (the queue's step).
#                  D105_ARMS="stand_s1" (D107): the arm stand once more with another seed (--seed 1), into out/d105_stand_s1.
#   POST=d107      DECISIONS D107, no training: an arm trained twice against the base trained twice. D107_BASES (default d92_cft,d93_s1) and
#                  D107_ARMS (default d105_stand,d105_stand_s1), each "SEED0,SEED1" run folders under out: the four on the D93 ruler (runs
#                  already scored are kept), then the two-seed reading (out/d107_<arm>_compare.json; tests/nimiwae_d107.py runs first).
#                  D107_APART="ARM,ARM.." (D93 am. 8): the came-apart rule on these arms first (its file: D107_APART_NAME); an arm of which a training came apart is
#                  not_adopted without a comparison (out/d93_remedy_apart_compare.json says why) and the step ends there.
#   POST=d93diag   DECISIONS D93 am. 6, no training, CPU: why the training with the predictive score comes apart. nimiwae93_diag.py on every
#                  saved checkpoint of d92_cft (the control), d93_pred and d93_pp_pred (out/d93_diag_turn.json, the lines in
#                  out/d93_diag.log), then nimiwae98_turn.py on the same runs (out/d93_pred_turn.json, out/d93_pp_pred_turn.json).
#   POST=d93r      DECISIONS D93 am. 8, no training: the first look at the remedy's arms (D93R_ARMS, default "pnw pd101"; seed 0). The rule
#                  for a training that came apart (out/d93_remedy_apart_compare.json; tests/nimiwae_d93_apart.py runs first), the D93
#                  ruler and D93's one-seed table on the arms trained to the end (out/d93_remedy_compare.json: a reading, D107 decides),
#                  nimiwae98_turn.py on every arm (out/d93_<arm>_turn.json) and nimiwae93_diag.py on the arms that held
#                  (out/d93_remedy_diag_turn.json). Then PROBE=d93 with D93_ARMS="pnw_s1" / "pd101_s1" and POST=d107.
#   PROBE=d109     DECISIONS D109 on fold 0, JAX, 60 epochs, on the setup of the base run (D109_BASE, default d92_cft): the package against
#                  trainings that come apart. D109_ARMS names the arms, one training each: "pkg" (the latent's prior fixed at N(0, 1),
#                  DReG at the draw's known origin, a clip per side: --prior01 1 --origin 1 --clip2 1) into out/d109_pkg; "pred" (the
#                  package with the predictive term, --pred 1) into out/d109_pred; "pkg_s1" / "pred_s1" the same with --seed 1, only
#                  where the first training held. An arm that leaves parts out is named by letters (p prior, o origin, c clip; "oc" is
#                  the package without the fixed prior; "oc_pred", "oc_s1" as above). The step asks rule 1 (D93 am. 8) first: an arm of
#                  which a training came apart is not trained again. A training that stops at a loss that is not finite (exit 76,
#                  nonfinite.json) is a result: the step ends with exit 0 and says so.
#   POST=d109      no training: the first look at D109's arms (D109_ARMS, default "pkg pred"; both seeds where they are there): rule 1
#                  (out/d109_apart_compare.json), what a stopped training wrote (out/<run>_nonfinite_turn.json, e.g.
#                  out/d109_pred_nonfinite_turn.json, and the flow at the weights it kept: out/<run>_nonfinite_flow_turn.json), the
#                  latent's place by checkpoint beside the base (out/<run>_turn.json) and the flow of every run read
#                  (out/d109_arms_flow_turn.json). Then POST=d107.
#   POST=d109m     DECISIONS D109, no training, CPU: how extreme is a trained flow, and how large is each side's gradient
#                  (nimiwae109_flow.py on the saved checkpoints of D109M_RUNS, default d92_cft d93_s1 d105_stand d93_pred d93_pp_pred
#                  d93_pd101): out/d109_flow_turn.json, the lines in out/d109_flow.log. Limits on the flow are set from this reading.
#   PROBE=d93      DECISIONS D93 on fold 0, JAX, 60 epochs: plot-level pooling (pp), the predictive score on practice copies of microplot
#                  lineages (pred) and both (pp_pred), on the setup of the base run: D93_BASE=<run folder under out>, default the D92 verdict
#                  (out/d92_compare.json) or, without one, d91_pool. The base's rules and growth law are read from its own q.json. D93_ARMS picks.
#                  D93_ARMS="pp pred pp_pred s1" adds s1 (am. 4): the base's own setup once more with another seed, into out/d93_s1.
#                  POST=d93 with D93_ARMS=finished compares the arms that are trained to the end (the queue's step).
#                  D93_ARMS="pnw" / "pd101" (am. 8, the remedy's arms): the predictive score with no gradient through the draws' weights
#                  (--pred 1 --prednw 1), and the score as built with D101's switch (--pred 1 --d101 1), into out/d93_pnw, out/d93_pd101.
#                  D93_ARMS="pnw_s1" / "pd101_s1": the same once more with --seed 1, only where the first training held (am. 8, rule 1:
#                  an arm that came apart gets no second training; the step then ends without one).
#   POST=d93       no training: the base run and the D93 arms scored with the D93 ruler (the fold's held plots AND the VAL plots, 3 scoring
#                  seeds, the design check, sharpness), then the bars (out/d93_compare.json). RULER=<run folder> applies the ruler to one run.
#                  Where out/d93_s1 is finished: the same ruler on it, and what it differs by from the base (out/d93_seed_compare.json).
#   POST=d92       no training: out/d92_cr, out/d92_cfc and the D91 base run rescored (all held plots, 3 scoring seeds), then the bars
#                  (out/d92_compare.json).
#   PROBE=d90      DECISIONS D90 on fold 0, D86's setup (Q=flow D74 D76 D85, every fit tree, default network, PyTorch), 60 epochs (checkpoints
#                  24 / 36 / 48 / 60): arm frame (--d90 1) and arm nbfate (--d90 1 --nbfate 1), into out/d90_{frame,nbfate}; then the bars against
#                  out/d86_alltrees (it must be here, scored at 60) into out/d90_compare.json. Build this bundle from the d90 frame. Resumable per epoch.
#   PROBE=d89      the MAR arm (DECISIONS D89) on fold 0: alltrees (default network) and deep (4 + 4 layers) with --censor mar, otherwise
#                  D86's setup (Q=flow D74 D76 D85, every fit tree, PyTorch), 60 epochs (checkpoints 24 / 36 / 48 / 60), into out/d89_{alltrees,deep}.
#                  The comparison with D86's known-rule arms is scored where the checkpoints are copied back. Resumable per epoch.
#   XCHECK=d78     no training: rescore out/cv76flow and out/cv74flow (copied here, finished) on THIS bundle's frame, which must be d78, with the
#                  same checkpoints: how much the new frame alone (l0 table, planted prior) moves the D76 gate-pull check. Tagged d78 (the D76
#                  verdict's untagged files are never touched), then both runs' gatepull files side by side. Build this bundle from d78.
#   DUMP=d84       no training (DECISIONS D84): the residual gate pulls of out/cv76flow on THIS bundle's frame (d78): every pulled tree plus
#                  controls with their empty-visit history (gatepull --dump, tagged d78dump), then the pre-registered prediction (--analyse-dump).
#                  Its counts must equal XCHECK's (both are printed). One GPU process; it can share the GPU with a running probe.
#   TEST=d85       no training (DECISIONS D85): out/cv76flow's checkpoints rescored on THIS bundle's frame (d78) with the lower tail and / or
#                  correlated misses (variants base, tail, rho, both, in parallel), then the comparison and the pre-registered expectations
#                  (out/d85test/summary.json). Resumable per variant and fold.
#   GRIDRESCORE=DIR  no training: D77 grid completion of DIR's last age-on checkpoints (DIR/f*_age1/scores_grid.json; runs from now on score it themselves), then exit
# Order for D74: G1RESCORE=out/cv72 bash run.sh cuda; D74=1 bash run.sh cuda; python -I nimiwae70_cv.py --out out/cv74 --compare out/cv72_g1
# Order for D76: Q=flow D74=1 D76=1 bash run.sh cuda; then for R in out/cv76flow out/cv74flow: python -I nimiwae70_gatepull.py --data data --run $R --device cuda;
#   python -I nimiwae70_gatepull.py --data data --run out/cv76flow --device cuda --eps-scale 0.5 (and 2: reported, not bars);
#   python -I nimiwae70_cv.py --out out/cv76flow --d76-base out/cv74flow (every D76 bar, into out/cv76flow/d76_compare.json)
#   D77 (reported): GRIDRESCORE=out/cv74flow bash run.sh cuda before the comparison, so it shows grid completion deltas too
# Any run: python -I nimiwae70_cv.py --out DIR --summary --data data prints G1 against the lookup baselines (D77)
# Runs P at a time (P=5), CPU threads shared out, runs spread over GPUs. Finished runs are skipped, so it can be restarted. Copy the out dir back.
set -uo pipefail
if [ -f data.md5 ]; then                                                  # the frame under this code is the one it was packed for (a code-only bundle brings none)
  [ -f data/seq.parquet ] || { echo "no data here (data/seq.parquet): this bundle carries code only; unpack it over the folder of a full bundle of the same frame"; exit 1; }
  [ "$(md5sum data/seq.parquet | cut -d' ' -f1)" = "$(cat data.md5)" ] || { echo "data/seq.parquet is not the frame this bundle was packed for (data.md5): unpack it over the right folder, or use a full bundle"; exit 1; }
fi
D=${1:-cuda}; Q=${Q:-gauss}; D74=${D74:-0}; D76=${D76:-0}; BK=${BACKEND:-jax}; G1R=${G1RESCORE:-}; GRR=${GRIDRESCORE:-}; POST=${POST:-}; PROBE=${PROBE:-}; XCHECK=${XCHECK:-}; DUMP=${DUMP:-}; TEST=${TEST:-}; LAYER=${LAYER:-}; P=${P:-5}; FOLDS=${FOLDS:-0 1 2 3 4}; N=$(nproc); T=$(( N / P > 0 ? N / P : 1 )); G=$(nvidia-smi -L 2>/dev/null | wc -l); G=$(( G > 0 ? G : 1 ))
[ -n "$PROBE" ] && { Q=flow; D74=1; }                                     # D82: the probe's base is always D74 + flow (D76 from the env)
CK=${CKPTS:-12,24,36,48,60}                                                        # scored checkpoints of new probes (D91 on); earlier probes keep their own lists
case "$PROBE" in d86|d86x|d89|d90) D76=1; BK=torch;; d91|d92|d93|d94|d95|d96|d97|d98|d101|d103|d104|d105|d109) D76=1;; esac             # D86-D90 ran on PyTorch; D91 trains with JAX (the default since D91 am. 1)
[ -n "$POST$LAYER$XCHECK$DUMP$TEST$G1R$GRR${RULER:-}" ] && BK=torch                          # no training in these modes: scoring is PyTorch, JAX is not needed
case "$Q" in gauss|flow) ;; *) echo "Q must be gauss or flow, not $Q"; exit 1;; esac
case "$D74$D76" in 00) O=out/cv72;; 10) O=out/cv74;; 11) O=out/cv76;; *) echo "D74 / D76 must be 0 or 1, and D76 needs D74=1 (got D74=$D74 D76=$D76)"; exit 1;; esac
[ "$Q" = flow ] && O=${O}flow
case "$BK" in torch) ;; jax) O=${O}_jax; export XLA_PYTHON_CLIENT_PREALLOCATE=false
  mkdir -p out; export JAX_COMPILATION_CACHE_DIR=${JAX_COMPILATION_CACHE_DIR:-$PWD/out/.jax_cache}   # D100: compiled programs are kept between starts (the check below, a resume, an arm run again),
  export JAX_PERSISTENT_CACHE_MIN_COMPILE_TIME_SECS=${JAX_PERSISTENT_CACHE_MIN_COMPILE_TIME_SECS:-0}       # the small ones too
  python -I tests/nimiwae_equivalence.py data . | tee out/equivalence.log | tail -1 || exit 1;;   # the JAX model must match PyTorch on this machine first (D99: the package's); every configuration's numbers stay in out/equivalence.log
  *) echo "BACKEND must be torch or jax, not $BK"; exit 1;; esac
python -I nimiwae70_verify.py data | tail -1 || exit 1
python -I tests/nimiwae_port_tensors.py data . | tail -1 || exit 1     # D99: the verifier checks the code of before D99; the package must equal it on this frame
python -I tests/nimiwae_port_model.py data . | tail -1 || exit 1
python -I nimiwae70_cv.py --selftest || exit 1
if [ -n "$TEST" ]; then
  [ "$TEST" = d85 ] || { echo "TEST must be d85, not $TEST"; exit 1; }
  python -I -c "import sys, pyarrow.parquet as pq; sys.exit(0 if 'l0' in pq.read_schema('data/seq.parquet').names else 1)" || { echo "this bundle's data is not a d78 frame: build it from d78"; exit 1; }
  for f in 0 1 2 3 4; do [ -f "out/cv76flow/f${f}_age1/model_e36.pt" ] || { echo "missing out/cv76flow/f${f}_age1/model_e36.pt (copy the finished run here)"; exit 1; }; done
  mkdir -p out/d85test
  printf '%s\n' base tail rho both | xargs -P 4 -L 1 --process-slot-var=SLOT bash -c \
    'CUDA_VISIBLE_DEVICES=$((SLOT % '"$G"')) python -I nimiwae70_d85test.py --data data --run out/cv76flow --variant $0 --out out/d85test --device '"$D"' --threads '"$T"' > out/d85test/$0.log 2>&1' \
    || { echo "a variant FAILED: see out/d85test/*.log; rerun TEST=d85 (finished folds are kept)"; exit 1; }
  python -I nimiwae70_d85test.py --summarise out/d85test || { echo "the summary FAILED"; exit 1; }
  echo "done: copy out/d85test back"
  exit 0
fi
if [ -n "$DUMP" ]; then
  [ "$DUMP" = d84 ] || { echo "DUMP must be d84, not $DUMP"; exit 1; }
  python -I -c "import sys, pyarrow.parquet as pq; sys.exit(0 if 'l0' in pq.read_schema('data/seq.parquet').names else 1)" || { echo "this bundle's data is not a d78 frame: build it from d78"; exit 1; }
  r=out/cv76flow; for f in 0 1 2 3 4; do [ -f "$r/f${f}_age1/model_e36.pt" ] || { echo "missing $r/f${f}_age1/model_e36.pt (copy the finished run here)"; exit 1; }; done
  if [ -f "$r/gatepull_e36_d78dump_dump.parquet" ]; then echo "have $r/gatepull_e36_d78dump_dump.parquet"
  else
    echo "dumping the gate pulls of $r on the d78 frame (about 40 min)"
    python -I nimiwae70_gatepull.py --data data --run "$r" --epoch 36 --tag d78dump --dump --device "$D" --threads "$T" > "$r/gatepull_e36_d78dump.log" 2>&1 \
      || { echo "the dump FAILED: see $r/gatepull_e36_d78dump.log"; exit 1; }
  fi
  python -I nimiwae70_gatepull.py --analyse-dump "$r/gatepull_e36_d78dump_dump.parquet" || { echo "the analysis FAILED"; exit 1; }
  python -I nimiwae70_gatepull.py --report "$r" || { echo "the report FAILED"; exit 1; }
  echo "done: copy $r/gatepull_e36_d78dump.json, $r/gatepull_e36_d78dump_dump.parquet and $r/gatepull_e36_d78dump_dump_analysis.json back"
  exit 0
fi
if [ -n "$XCHECK" ]; then
  [ "$XCHECK" = d78 ] || { echo "XCHECK must be d78, not $XCHECK"; exit 1; }
  python -I -c "import sys, pyarrow.parquet as pq; sys.exit(0 if 'l0' in pq.read_schema('data/seq.parquet').names else 1)" || { echo "this bundle's data is not a d78 frame: build it from d78"; exit 1; }
  for r in out/cv76flow out/cv74flow; do for f in 0 1 2 3 4; do [ -f "$r/f${f}_age1/model_e36.pt" ] || { echo "missing $r/f${f}_age1/model_e36.pt (copy the finished run here)"; exit 1; }; done; done
  pids=(); i=0
  for r in out/cv76flow out/cv74flow; do
    if [ -f "$r/gatepull_e36_d78.json" ]; then echo "have $r/gatepull_e36_d78.json"; continue; fi
    echo "gatepull on the d78 frame -> $r/gatepull_e36_d78.json"
    CUDA_VISIBLE_DEVICES=$(( i % G )) python -I nimiwae70_gatepull.py --data data --run "$r" --epoch 36 --tag d78 --device "$D" --threads "$T" > "$r/gatepull_e36_d78.log" 2>&1 &
    pids+=($!); i=$(( i + 1 ))
  done
  rc=0; for p in ${pids[@]+"${pids[@]}"}; do wait "$p" || rc=1; done
  [ "$rc" -eq 0 ] || { echo "a gatepull FAILED: see out/cv7*flow/gatepull_e36_d78.log; rerun XCHECK=d78"; exit 1; }
  for r in out/cv76flow out/cv74flow; do python -I nimiwae70_gatepull.py --report "$r" || { echo "the report FAILED"; exit 1; }; done
  echo "done: copy out/cv76flow/gatepull_e36_d78.json and out/cv74flow/gatepull_e36_d78.json back"
  exit 0
fi
if [ -n "$LAYER" ]; then
  [ "$LAYER" = ga ] || { echo "LAYER must be ga, not $LAYER"; exit 1; }
  python -I -c "import sys, pyarrow.parquet as pq; sys.exit(0 if 'd90_cut' in pq.read_schema('data/seq.parquet').names else 1)" || { echo "this bundle's data is not the d90 frame: build it from d90"; exit 1; }
  if [ -z "${LAYER_RUN:-}" ]; then                                       # D90 am. 2: the arm the D90 comparison chose (run PROBE=d90 first)
    LAYER_RUN=$(python -I -c "
import json, os
if os.path.exists('out/d91_compare.json'):                      # D91: the adopted arm, else its reference (the adopted D90 setup, JAX-trained)
    c = json.load(open('out/d91_compare.json'))
    print('' if c.get('undecided') and not c.get('adopt') else 'out/' + (c.get('adopt') or 'd91_ref'))   # D91 am. 4: an inconclusive arm needs a separate decision
elif os.path.exists('out/d90_compare.json'):
    print('out/d90_nbfate' if json.load(open('out/d90_compare.json'))['verdict']['nbfate_adopt'] else 'out/d90_frame')
")
    [ -n "$LAYER_RUN" ] || { echo "no D91 / D90 comparison (run POST=d91 first), or D91 left an arm inconclusive (see 'undecided' in out/d91_compare.json): set LAYER_RUN=out/<run>"; exit 1; }
  fi
  LR=$LAYER_RUN; LE=${LAYER_EPOCH:-60}; LK=${LAYER_K:-2000}; LO=out/layer_ga_d90
  [ -f "$LR/f0_age1/model_e$LE.pt" ] || { echo "missing $LR/f0_age1/model_e$LE.pt (the model the layer uses; LAYER_RUN / LAYER_EPOCH to choose another)"; exit 1; }
  echo "NIMIWAE layer for Georgia (TRAIN + VAL, D90): $LR epoch $LE, K $LK -> $LO"
  python -I nimiwae70_layer.py --data data --run "$LR" --epoch "$LE" --states 13 --splits train,val --out "$LO" --k "$LK" --d90-frame 1 --device "$D" --threads "$N" \
    || { echo "the layer FAILED: rerun LAYER=ga (finished chunks are kept)"; exit 1; }
  python -I nimiwae90_check.py --layer "$LO" --data data | tail -40 || { echo "a D90 product check FAILED: see $LO/d90_check.json (copy $LO back anyway)"; exit 1; }
  echo "done: copy $LO back"
  exit 0
fi
if [ -n "${RULER:-}" ]; then                                             # D93: the ruler on any finished run
  [ -f "out/$RULER/f0_age1/model_e60.pt" ] || { echo "missing out/$RULER/f0_age1/model_e60.pt"; exit 1; }
  python -I nimiwae70_cv.py --data data --fold 0 --rescore93 "out/$RULER" --device "$D" --threads "$N" || { echo "the ruler FAILED on out/$RULER"; exit 1; }
  echo "done: out/$RULER/f0_age1/{rows93,design93}_e60.parquet and ruler93_e60.json"; exit 0
fi
adopted92() { python -I -c "
import json, os
w = json.load(open('out/d101_compare.json')).get('adopt') if os.path.exists('out/d101_compare.json') else None     # D101's adopted run goes on, else D98's winner, D97's, D96's, D95's (then D94, then D93)
w = w or (json.load(open('out/d98_compare.json')).get('winner') if os.path.exists('out/d98_compare.json') else None)
w = w or (json.load(open('out/d97_compare.json')).get('winner') if os.path.exists('out/d97_compare.json') else None)
w = w or (json.load(open('out/d96_compare.json')).get('winner') if os.path.exists('out/d96_compare.json') else None)
w = w or (json.load(open('out/d95_compare.json')).get('winner') if os.path.exists('out/d95_compare.json') else None)
c = json.load(open('out/d92_compare.json')) if os.path.exists('out/d92_compare.json') else None
print(w or (c.get('adopt') if c else None) or 'd91_pool')"; }
flags_of() { python -I -c "
import json
q = json.load(open('out/$1/f0_age1/q.json')); fr = q.get('frame', {})
assert q.get('q') == 'flow' and q.get('d74') and q.get('d76') and q.get('backend') == 'jax' and fr.get('pool'), 'the base must be a JAX flow run with D74, D76 and the subplot level: ' + json.dumps(q)
print(' '.join(f'--{k} 1' for k in ('d90', 'nbfate', 'pool', 'nohand', 'evyr', 'evt', 'trig', 'plotpool', 'disc', 'stand') if fr.get(k)) + (' --growth ' + q['growth'] if q.get('growth') else '') + (' --pred 1' if q.get('pred') else '') + (' --prednw 1' if q.get('prednw') else '') + (' --d101 1' if q.get('d101') else '') + ''.join(f' --{k} 1' for k in ('prior01', 'origin', 'clip2') if q.get(k)))"; }
finite_checkpoints() { python -I -c "
import os, sys, torch
keep = []
for e in sys.argv[2].split(','):
    p = f'out/{sys.argv[1]}/f0_age1/model_e{e}.pt'
    if os.path.exists(p) and all(bool(torch.isfinite(t).all()) for t in torch.load(p, map_location='cpu', weights_only=False)['state'].values() if torch.is_tensor(t) and t.is_floating_point()): keep.append(e)
print(','.join(keep))" "$1" "$2"; }                                        # RUN EPOCHS -> the epochs whose saved model is there and finite
next_of() { python -I nimiwae70_cv.py --out out --apart --arms "$1" --compare-epoch "$3" --cmp-name "${4:-d93_remedy_apart_compare.json}" > /dev/null || return 1    # ARMS ARM EPOCH [FILE] -> what comes next for ARM (D93 am. 8) | why; the rule's file is out/FILE
  python -I -c "import json, sys; a = json.load(open('out/' + sys.argv[2]))['arms'][sys.argv[1]]; print(a['next'], '|', a.get('why', ''))" "$2" "${4:-d93_remedy_apart_compare.json}"; }
RUNS102_ALL="d91_pool d92_cr d92_cft d95_crp d95_cfp d97_cfa d98_hir d98_hic d101b_cft d101b_hir d101b_hic d103_trm d103_tra d103_tra0 d103_trb d103_trh"   # the runs the forecasting test reads when they are there
if [ "$PROBE" = d104 ] || [ "$POST" = d104 ]; then                       # D104: the climate at the plot beside the ecoregion's, on the base's setup
  BASE104=${D104_BASE:-d92_cft}
  [ -f "out/$BASE104/f0_age1/model_e60.pt" ] || { echo "missing out/$BASE104/f0_age1/model_e60.pt (the D104 base; D104_BASE=<run folder> to name another)"; exit 1; }
  python -I -c "import sys, pyarrow.parquet as pq; sys.exit(0 if 'dc_tm_anom' in pq.read_schema('data/seq.parquet').names else 1)" || { echo "this bundle's data is not the d104 frame (the climate at the plot: nimiwae104_frame.py)"; exit 1; }
  FR104=$(python -I -c "
import json
q = json.load(open('out/$BASE104/f0_age1/q.json')); fr = q.get('frame', {})
assert q.get('q') == 'flow' and q.get('d74') and q.get('d76') and q.get('d85') and q.get('backend') == 'jax' and q.get('growth') == 'cft' and fr.get('pool') and not any(fr.get(k) for k in ('evt', 'trig', 'ceil', 'hier', 'disc')) and not q.get('d101') and not q.get('pred') and not q.get('k'), 'the D104 base must be the adopted setup (JAX, flow, D74, D76, D85, the subplot level, growth cft, K 32) without the climate at the plot: ' + json.dumps(q)
print(' '.join(f'--{k} 1' for k in ('d90', 'nbfate', 'pool', 'nohand', 'evyr', 'plotpool') if fr.get(k)))") || { echo "cannot read the base run's setup (out/$BASE104/f0_age1/q.json), or it is not the adopted one"; exit 1; }
  case "${D104_SEED:-0}" in 0) RUN104=d104_cft; SEED104="";; 1) RUN104=d104_cft_s1; SEED104="--seed 1";; *) echo "D104_SEED must be 0 or 1, not ${D104_SEED}"; exit 1;; esac
fi
if [ "$PROBE" = d104 ]; then
  python -I tests/nimiwae_d104.py data . | tail -8 || { echo "the rule's checks FAILED (tests/nimiwae_d104.py)"; exit 1; }
  echo "D104 on fold 0 (JAX): growth cft with --disc 1 on the frame rules of $BASE104 ($FR104 $SEED104), 60 epochs, into out/$RUN104"
  python -I nimiwae70_cv.py --data data --out out/$RUN104 --fold 0 --age 1 --q flow --d74 1 --d76 1 --d85 1 --trees 0 --ckpts "$CK" --backend jax --device "$D" --threads "$N" --growth cft --disc 1 $FR104 $SEED104 || { echo "the run stopped or FAILED: see out/$RUN104/f0_age1/run.log; rerun PROBE=d104 (finished epochs are kept)"; exit 1; }
  echo "done training: now POST=d104 bash run.sh $D"
  exit 0
fi
if [ "$POST" = d104 ]; then
  [ -f out/d104_cft/f0_age1/model_e60.pt ] || { echo "out/d104_cft is not finished (out/d104_cft/f0_age1/model_e60.pt): PROBE=d104 first"; exit 1; }
  ARMS104=d104_cft; [ -f out/d104_cft_s1/f0_age1/model_e60.pt ] && ARMS104="d104_cft d104_cft_s1"      # the second seed, where it is finished
  for r in $BASE104 $ARMS104; do                                         # the D91 ruler; runs already rescored are kept
    python -I nimiwae70_cv.py --data data --fold 0 --rescore91 "out/$r" --device "$D" --threads "$N" || { echo "a rescore FAILED; rerun POST=d104 (finished runs are kept)"; exit 1; }
  done
  python -I nimiwae98_turn.py data out --runs $BASE104 $ARMS104 --plots 40 --big 512 --samples held-aside --threads "$N" --clean $ARMS104 --json out/d104_turn.json || { echo "the checkpoint readings FAILED (nimiwae98_turn.py)"; exit 1; }
  if [ -f d102_lines.parquet ]; then                                     # R3, reported: the forecasting test, into a file of its own (out/d102_compare.json stays)
    for r in $BASE104 $ARMS104; do
      python -I nimiwae70_cv.py --data data --fold 0 --rescore102 "out/$r" --device "$D" --threads "$N" || { echo "the forecasting test FAILED on out/$r; rerun POST=d104 (finished runs are kept)"; exit 1; }
    done
    python -I nimiwae70_cv.py --out out --compare102 --lines d102_lines.parquet --arms "$(echo $BASE104 $ARMS104 | tr ' ' ',')" --ref102 "$BASE104" --cmp-name d104_forecast.json | tail -20 || { echo "the forecasting comparison FAILED"; exit 1; }
  else echo "this bundle carries no reference lines (d102_lines.parquet): the forecasting test (reported, no bar) is left out"; fi
  python -I nimiwae70_cv.py --out out --compare104 --ref104 "$BASE104" | tail -200 || { echo "the D104 comparison FAILED"; exit 1; }
  echo "done: out/d104_compare.json and out/d104_turn.json (the watcher serves them), out/d104_forecast.json"
  exit 0
fi
if [ "$PROBE" = d103 ] || [ "$POST" = d103 ]; then                       # D103: a tree's rate through the measurements, on the base's frame rules
  BASE103=${D103_BASE:-d92_cft}
  [ -f "out/$BASE103/f0_age1/model_e60.pt" ] || { echo "missing out/$BASE103/f0_age1/model_e60.pt (the D103 base; D103_BASE=<run folder> to name another)"; exit 1; }
  FR103=$(python -I -c "
import json
q = json.load(open('out/$BASE103/f0_age1/q.json')); fr = q.get('frame', {})
assert q.get('q') == 'flow' and q.get('d74') and q.get('d76') and q.get('backend') == 'jax' and fr.get('pool') and not any(fr.get(k) for k in ('evt', 'trig', 'ceil', 'hier')) and not q.get('d101'), 'the D103 base must be a JAX flow run with D74, D76 and the subplot level: ' + json.dumps(q)
print(' '.join(f'--{k} 1' for k in ('d90', 'nbfate', 'pool', 'nohand', 'evyr', 'plotpool') if fr.get(k)))") || { echo "cannot read the base run's setup (out/$BASE103/f0_age1/q.json)"; exit 1; }
  ARM103=${D103_ARM:-trh}; [ "${D103_FREE_OFF:-0}" = 1 ] && ARM103=tra    # the free departure is tra's
  case "$ARM103" in trh|trb|tra|trm) ;; *) echo "unknown D103 form $ARM103 (trh, trb, tra, trm)"; exit 1;; esac
  RUN103=d103_$ARM103
fi
if [ "$PROBE" = d103 ]; then
  python -I -c "import sys, pyarrow.parquet as pq; n = pq.read_schema('data/seq.parquet').names; sys.exit(0 if 'd90_cut' in n and 'nf_n_s' in n else 1)" || { echo "this bundle's data is not the d90 / d92 frame (the event features need the neighbour fates)"; exit 1; }
  python -I tests/nimiwae_d103.py data . "$ARM103" | tail -9 || { echo "the form's checks FAILED (tests/nimiwae_d103.py)"; exit 1; }
  SW103=""; [ "${D103_D101:-0}" = 1 ] && SW103="--d101 1"
  [ "$ARM103" = trh ] && SW103="$SW103 --pred 1"                         # am. 3: its step before the first reading is taught on practice copies
  echo "D103 on fold 0 (JAX): growth $ARM103 on the frame rules of $BASE103 ($FR103 $SW103), 60 epochs, into out/$RUN103"
  python -I nimiwae70_cv.py --data data --out out/$RUN103 --fold 0 --age 1 --q flow --d74 1 --d76 1 --d85 1 --trees 0 --ckpts "$CK" --backend jax --device "$D" --threads "$N" --growth "$ARM103" $FR103 $SW103 || { echo "the run stopped or FAILED: see out/$RUN103/f0_age1/run.log; rerun PROBE=d103 (finished epochs are kept)"; exit 1; }
  echo "done training: now POST=d103 bash run.sh $D"
  exit 0
fi
if [ "$POST" = d103 ]; then
  [ -f out/$RUN103/f0_age1/model_e60.pt ] || { echo "out/$RUN103 is not finished (out/$RUN103/f0_age1/model_e60.pt): PROBE=d103 first (D103_ARM=tra or trm reads an earlier run)"; exit 1; }
  if [ "${D103_FREE_OFF:-0}" = 1 ]; then                                 # am. 2: the trained tra with its free departure switched off, scored as a run of its own
    python -I nimiwae103_variant.py out/$RUN103 out/${RUN103}0 || { echo "the copy with the free departure off FAILED (nimiwae103_variant.py)"; exit 1; }
    RUN103=${RUN103}0
  fi
  [ -f d102_lines.parquet ] || { echo "this bundle carries no reference lines (d102_lines.parquet): pack it with LINES102=<file>"; exit 1; }
  for r in out/$BASE103 out/$RUN103; do                                  # the D91 ruler; runs already rescored are kept
    python -I nimiwae70_cv.py --data data --fold 0 --rescore91 "$r" --device "$D" --threads "$N" || { echo "a rescore FAILED; rerun POST=d103 (finished runs are kept)"; exit 1; }
  done
  python -I nimiwae98_turn.py data out --runs $BASE103 $RUN103 --plots 40 --big 512 --samples held-aside --threads "$N" --clean $RUN103 --json out/${RUN103}_turn.json || { echo "the checkpoint readings FAILED (nimiwae98_turn.py)"; exit 1; }
  DONE102=""
  for r in ${D102_RUNS:-$RUNS102_ALL}; do                                # the forecasting test; finished runs are kept
    [ -f "out/$r/f0_age1/model_e60.pt" ] || { echo "skipped: out/$r/f0_age1/model_e60.pt is not there"; continue; }
    python -I nimiwae70_cv.py --data data --fold 0 --rescore102 "out/$r" --device "$D" --threads "$N" || { echo "the forecasting test FAILED on out/$r; rerun POST=d103 (finished runs are kept)"; exit 1; }
    DONE102="$DONE102,$r"
  done
  python -I nimiwae70_cv.py --out out --compare102 --lines d102_lines.parquet --arms "${DONE102#,}" --ref102 d92_cr | tail -60 || { echo "the D102 comparison FAILED"; exit 1; }
  python -I nimiwae70_cv.py --out out --compare103 --ref103 "$BASE103" --arms "$RUN103" | tail -150 || { echo "the D103 comparison FAILED"; exit 1; }
  echo "done: out/${RUN103}_compare.json (the first run's: out/d103_compare.json), out/${RUN103}_turn.json and out/d102_compare.json (the watcher serves them)"
  exit 0
fi
if [ "$POST" = d102 ]; then                                               # D102: the forecasting test on the finished runs; no training
  [ -f d102_lines.parquet ] || { echo "this bundle carries no reference lines (d102_lines.parquet): pack it with LINES102=<file>"; exit 1; }
  RUNS102=${D102_RUNS:-$RUNS102_ALL}; E102=${D102_EPOCH:-60}; REF102=${D102_REF:-d92_cft}
  DONE102=""
  for r in $RUNS102; do
    [ -f "out/$r/f0_age1/model_e$E102.pt" ] || { echo "skipped: out/$r/f0_age1/model_e$E102.pt is not there"; continue; }
    python -I nimiwae70_cv.py --data data --fold 0 --rescore102 "out/$r" --compare-epoch "$E102" --device "$D" --threads "$N" || { echo "the forecasting test FAILED on out/$r; rerun POST=d102 (finished runs are kept)"; exit 1; }
    DONE102="$DONE102,$r"
  done
  [ -n "$DONE102" ] || { echo "none of the runs ($RUNS102) is in out/"; exit 1; }
  python -I nimiwae70_cv.py --out out --compare102 --lines d102_lines.parquet --arms "${DONE102#,}" --compare-epoch "$E102" --ref102 "$REF102" | tail -60 || { echo "the D102 comparison FAILED"; exit 1; }
  echo "done: out/d102_compare.json (another epoch: out/d102_e<epoch>_compare.json; the watcher serves it)"
  exit 0
fi
if [ "$PROBE" = d101 ] || [ "$POST" = d101 ]; then                       # D101: the proposal in the prior's coordinates, smooth variance limits; on the base's frame rules. The runs are out/d101b_* (am. 2: out/d101_cft is the failed first run and is not touched)
  BASE101=${D101_BASE:-d92_cft}
  [ -f "out/$BASE101/f0_age1/model_e60.pt" ] || { echo "missing out/$BASE101/f0_age1/model_e60.pt (the D101 base; D101_BASE=<run folder> to name another)"; exit 1; }
  FR101=$(python -I -c "
import json
q = json.load(open('out/$BASE101/f0_age1/q.json')); fr = q.get('frame', {})
assert q.get('q') == 'flow' and q.get('d74') and q.get('d76') and q.get('backend') == 'jax' and fr.get('pool') and not any(fr.get(k) for k in ('evt', 'trig', 'ceil', 'hier')) and not q.get('d101'), 'the D101 base must be a JAX flow run with D74, D76 and the subplot level, of before D101: ' + json.dumps(q)
print(' '.join(f'--{k} 1' for k in ('d90', 'nbfate', 'pool', 'nohand', 'evyr', 'plotpool') if fr.get(k)))") || { echo "cannot read the base run's setup (out/$BASE101/f0_age1/q.json)"; exit 1; }
  ARMS101=${D101_ARMS:-cft hir hic}
  for x in $ARMS101; do case "$x" in cft|hir|hic) ;; *) echo "unknown D101 arm $x (cft, hir, hic)"; exit 1;; esac; done
fi
if [ "$PROBE" = d101 ]; then
  python -I -c "import sys, pyarrow.parquet as pq; n = pq.read_schema('data/seq.parquet').names; sys.exit(0 if 'd90_cut' in n and 'nf_n_s' in n else 1)" || { echo "this bundle's data is not the d90 / d92 frame (the event features need the neighbour fates)"; exit 1; }
  echo "D101 on fold 0 (JAX): arms $ARMS101 with --d101 1 on the frame rules of $BASE101 ($FR101), 60 epochs; one at a time"
  for x in $ARMS101; do echo "$x --growth $x $FR101"; done > out/.d101_arms
  cat out/.d101_arms | xargs -P 1 -L 1 bash -c 'python -I nimiwae70_cv.py --data data --out out/d101b_$0 --fold 0 --age 1 --q flow --d74 1 --d76 1 --d85 1 --d101 1 --trees 0 --ckpts '"$CK"' --backend jax --device '"$D"' --threads '"$N"' "$@"' || { echo "an arm stopped or FAILED: see out/d101b_*/f0_age1/run.log; rerun PROBE=d101 (finished epochs are kept)"; exit 1; }
  echo "done training: now POST=d101 bash run.sh $D"
  exit 0
fi
if [ "$POST" = d101 ]; then
  RUNS101=""; NAMES101=""; for x in $ARMS101; do [ -f "out/d101b_$x/f0_age1/model_e60.pt" ] && RUNS101="$RUNS101 out/d101b_$x" && NAMES101="$NAMES101 d101b_$x"; done   # the arms trained so far
  [ -n "$RUNS101" ] || { echo "no D101 arm is finished (out/d101b_*/f0_age1/model_e60.pt)"; exit 1; }
  for r in out/$BASE101 $RUNS101; do                                     # one at a time; runs already rescored are kept
    python -I nimiwae70_cv.py --data data --fold 0 --rescore91 "$r" --device "$D" --threads "$N" || { echo "a rescore FAILED; rerun POST=d101 (finished runs are kept)"; exit 1; }
  done
  python -I nimiwae98_turn.py data out --runs $BASE101 $NAMES101 --plots 40 --big 512 --samples held-aside --threads "$N" --clean $NAMES101 --json out/d101_turn.json || { echo "the checkpoint readings FAILED (nimiwae98_turn.py)"; exit 1; }
  python -I nimiwae70_cv.py --out out --compare101 --ref101 "$BASE101" | tail -250 || { echo "the D101 comparison FAILED"; exit 1; }
  echo "done: copy out/d101b_* (the arm folders, out/d101_turn.json and out/d101_compare.json) back"
  exit 0
fi
if [ "$PROBE" = d98 ] || [ "$POST" = d98 ]; then                         # D98: a prior over trees, on the base's frame rules
  BASE98=${D98_BASE:-d92_cft}
  [ -f "out/$BASE98/f0_age1/model_e60.pt" ] || { echo "missing out/$BASE98/f0_age1/model_e60.pt (the D98 base and control; D98_BASE=<run folder> to name another)"; exit 1; }
  FR98=$(python -I -c "
import json
q = json.load(open('out/$BASE98/f0_age1/q.json')); fr = q.get('frame', {})
assert q.get('q') == 'flow' and q.get('d74') and q.get('d76') and q.get('backend') == 'jax' and fr.get('pool') and not any(fr.get(k) for k in ('evt', 'trig', 'ceil', 'hier')), 'the D98 base must be a JAX flow run with D74, D76 and the subplot level: ' + json.dumps(q)
print(' '.join(f'--{k} 1' for k in ('d90', 'nbfate', 'pool', 'nohand', 'evyr', 'plotpool') if fr.get(k)))") || { echo "cannot read the base run's setup (out/$BASE98/f0_age1/q.json)"; exit 1; }
  ARMS98=${D98_ARMS:-hir hic}
  for x in $ARMS98; do case "$x" in hir|hic) ;; *) echo "unknown D98 arm $x (hir, hic)"; exit 1;; esac; done
fi
if [ "$PROBE" = d98 ]; then
  python -I -c "import sys, pyarrow.parquet as pq; n = pq.read_schema('data/seq.parquet').names; sys.exit(0 if 'd90_cut' in n and 'nf_n_s' in n else 1)" || { echo "this bundle's data is not the d90 / d92 frame (the event features need the neighbour fates)"; exit 1; }
  echo "D98 on fold 0 (JAX): arms $ARMS98 on the frame rules of $BASE98 ($FR98), 60 epochs; one at a time"
  for x in $ARMS98; do echo "$x --growth $x $FR98"; done > out/.d98_arms
  cat out/.d98_arms | xargs -P 1 -L 1 bash -c 'python -I nimiwae70_cv.py --data data --out out/d98_$0 --fold 0 --age 1 --q flow --d74 1 --d76 1 --d85 1 --trees 0 --ckpts '"$CK"' --backend jax --device '"$D"' --threads '"$N"' "$@"' || { echo "an arm stopped or FAILED: see out/d98_*/f0_age1/run.log; rerun PROBE=d98 (finished epochs are kept)"; exit 1; }
  echo "done training: now POST=d98 bash run.sh $D"
  exit 0
fi
if [ "$POST" = d98 ]; then
  RUNS98=""; for x in $ARMS98; do [ -f "out/d98_$x/f0_age1/model_e60.pt" ] && RUNS98="$RUNS98 out/d98_$x"; done   # the arms trained so far
  [ -n "$RUNS98" ] || { echo "no D98 arm is finished (out/d98_*/f0_age1/model_e60.pt)"; exit 1; }
  for r in out/$BASE98 $RUNS98; do                                       # one at a time; runs already rescored are kept
    python -I nimiwae70_cv.py --data data --fold 0 --rescore91 "$r" --device "$D" --threads "$N" || { echo "a rescore FAILED; rerun POST=d98 (finished runs are kept)"; exit 1; }
  done
  python -I nimiwae70_cv.py --out out --compare98 --ref98 "$BASE98" | tail -250 || { echo "the D98 comparison FAILED"; exit 1; }
  echo "done: copy out/d98_* (the arm folders and out/d98_compare.json) back"
  exit 0
fi
if [ "$PROBE" = d97 ] || [ "$POST" = d97 ]; then                         # D97: one ceiling per tree, on the base's frame rules
  BASE97=${D97_BASE:-d92_cft}; CR97=${D97_CR:-d92_cr}
  [ -f "out/$BASE97/f0_age1/model_e60.pt" ] || { echo "missing out/$BASE97/f0_age1/model_e60.pt (the D97 base, and the control of cfk / cfa; D97_BASE=<run folder> to name another)"; exit 1; }
  FR97=$(python -I -c "
import json
q = json.load(open('out/$BASE97/f0_age1/q.json')); fr = q.get('frame', {})
assert q.get('q') == 'flow' and q.get('d74') and q.get('d76') and q.get('backend') == 'jax' and fr.get('pool') and not fr.get('evt') and not fr.get('trig'), 'the D97 base must be a JAX flow run with D74, D76 and the subplot level: ' + json.dumps(q)
print(' '.join(f'--{k} 1' for k in ('d90', 'nbfate', 'pool', 'nohand', 'evyr', 'plotpool') if fr.get(k)))") || { echo "cannot read the base run's setup (out/$BASE97/f0_age1/q.json)"; exit 1; }
  ARMS97=${D97_ARMS:-csk crk cfk csa cra cfa}
  for x in $ARMS97; do case "$x" in csk|crk|cfk|csa|cra|cfa) ;; *) echo "unknown D97 arm $x (csk, crk, cfk, csa, cra, cfa)"; exit 1;; esac; done
fi
if [ "$PROBE" = d97 ]; then
  python -I -c "import sys, pyarrow.parquet as pq; n = pq.read_schema('data/seq.parquet').names; sys.exit(0 if 'd90_cut' in n and 'nf_n_s' in n else 1)" || { echo "this bundle's data is not the d90 / d92 frame (the trigger's prior needs the neighbour fates)"; exit 1; }
  echo "D97 on fold 0 (JAX): arms $ARMS97 on the frame rules of $BASE97 ($FR97), 60 epochs; one at a time"
  for x in $ARMS97; do case "$x" in *k) echo "$x --growth $x --trig 1 $FR97";; *) echo "$x --growth $x $FR97";; esac; done > out/.d97_arms
  cat out/.d97_arms | xargs -P 1 -L 1 bash -c 'python -I nimiwae70_cv.py --data data --out out/d97_$0 --fold 0 --age 1 --q flow --d74 1 --d76 1 --d85 1 --trees 0 --ckpts '"$CK"' --backend jax --device '"$D"' --threads '"$N"' "$@"' || { echo "an arm stopped or FAILED: see out/d97_*/f0_age1/run.log; rerun PROBE=d97 (finished epochs are kept)"; exit 1; }
  echo "done training: now POST=d97 bash run.sh $D"
  exit 0
fi
if [ "$POST" = d97 ]; then
  RUNS97=""; for x in $ARMS97; do [ -f "out/d97_$x/f0_age1/model_e60.pt" ] && RUNS97="$RUNS97 out/d97_$x"; done   # the arms trained so far (the comparison takes those that are there)
  [ -n "$RUNS97" ] || { echo "no D97 arm is finished (out/d97_*/f0_age1/model_e60.pt)"; exit 1; }
  CTL97=""; case "$RUNS97" in *d97_cs*|*d97_cr*) [ -f "out/$CR97/f0_age1/model_e60.pt" ] || { echo "missing out/$CR97/f0_age1/model_e60.pt (the control of the cs / cr arms; D97_CR=<run folder> to name another)"; exit 1; }; CTL97="out/$CR97";; esac
  case "$RUNS97" in *d97_cf*) CTL97="$CTL97 out/$BASE97";; esac
  for r in $CTL97 $RUNS97; do                                            # one at a time; runs already rescored are kept
    python -I nimiwae70_cv.py --data data --fold 0 --rescore91 "$r" --device "$D" --threads "$N" || { echo "a rescore FAILED; rerun POST=d97 (finished runs are kept)"; exit 1; }
  done
  python -I nimiwae70_cv.py --out out --compare97 --ref97-cr "$CR97" --ref97-cf "$BASE97" | tail -250 || { echo "the D97 comparison FAILED"; exit 1; }
  echo "done: copy out/d97_* (the arm folders and out/d97_compare.json) back"
  exit 0
fi
if [ "$PROBE" = d96 ] || [ "$POST" = d96 ]; then                         # D96: the tree-level disturbance latent, on the base's frame rules
  BASE96=${D96_BASE:-d92_cft}; CR96=${D96_CR:-d92_cr}
  [ -f "out/$BASE96/f0_age1/model_e60.pt" ] || { echo "missing out/$BASE96/f0_age1/model_e60.pt (the D96 base, and cfd's control; D96_BASE=<run folder> to name another)"; exit 1; }
  FR96=$(python -I -c "
import json
q = json.load(open('out/$BASE96/f0_age1/q.json')); fr = q.get('frame', {})
assert q.get('q') == 'flow' and q.get('d74') and q.get('d76') and q.get('backend') == 'jax' and fr.get('pool') and not fr.get('evt') and not fr.get('trig'), 'the D96 base must be a JAX flow run with D74, D76 and the subplot level: ' + json.dumps(q)
print(' '.join(f'--{k} 1' for k in ('d90', 'nbfate', 'pool', 'nohand', 'evyr', 'plotpool') if fr.get(k)))") || { echo "cannot read the base run's setup (out/$BASE96/f0_age1/q.json)"; exit 1; }
  ARMS96=${D96_ARMS:-crd cfd}
  for x in $ARMS96; do case "$x" in crd|cfd) ;; *) echo "unknown D96 arm $x (crd, cfd)"; exit 1;; esac; done
fi
if [ "$PROBE" = d96 ]; then
  python -I -c "import sys, pyarrow.parquet as pq; n = pq.read_schema('data/seq.parquet').names; sys.exit(0 if 'd90_cut' in n and 'nf_n_s' in n else 1)" || { echo "this bundle's data is not the d90 / d92 frame (the trigger's prior needs the neighbour fates)"; exit 1; }
  echo "D96 on fold 0 (JAX): arms $ARMS96 on the frame rules of $BASE96 ($FR96), 60 epochs; one at a time"
  for x in $ARMS96; do echo "$x --growth $x --trig 1 $FR96"; done > out/.d96_arms
  cat out/.d96_arms | xargs -P 1 -L 1 bash -c 'python -I nimiwae70_cv.py --data data --out out/d96_$0 --fold 0 --age 1 --q flow --d74 1 --d76 1 --d85 1 --trees 0 --ckpts '"$CK"' --backend jax --device '"$D"' --threads '"$N"' "$@"' || { echo "an arm stopped or FAILED: see out/d96_*/f0_age1/run.log; rerun PROBE=d96 (finished epochs are kept)"; exit 1; }
  echo "done training: now POST=d96 bash run.sh $D"
  exit 0
fi
if [ "$POST" = d96 ]; then
  RUNS96=""; for x in $ARMS96; do [ -f "out/d96_$x/f0_age1/model_e60.pt" ] || { echo "missing out/d96_$x/f0_age1/model_e60.pt (D96_ARMS=\"...\" to compare fewer arms)"; exit 1; }; RUNS96="$RUNS96 out/d96_$x"; done
  CTL96="out/$BASE96"; case " $ARMS96 " in *" crd "*) [ -f "out/$CR96/f0_age1/model_e60.pt" ] || { echo "missing out/$CR96/f0_age1/model_e60.pt (crd's control; D96_CR=<run folder> to name another)"; exit 1; }; CTL96="out/$CR96 $CTL96";; esac
  for r in $CTL96 $RUNS96; do                                            # one at a time; runs already rescored are kept
    python -I nimiwae70_cv.py --data data --fold 0 --rescore91 "$r" --device "$D" --threads "$N" || { echo "a rescore FAILED; rerun POST=d96 (finished runs are kept)"; exit 1; }
  done
  python -I nimiwae70_cv.py --out out --compare96 --ref96-cr "$CR96" --ref96-cf "$BASE96" | tail -200 || { echo "the D96 comparison FAILED"; exit 1; }
  echo "done: copy out/d96_* (the arm folders and out/d96_compare.json) back"
  exit 0
fi
if [ "$PROBE" = d95 ] || [ "$POST" = d95 ]; then                         # D95: constrained growth forms on the base's frame rules
  BASE95=${D95_BASE:-d92_cft}
  [ -f "out/$BASE95/f0_age1/model_e60.pt" ] || { echo "missing out/$BASE95/f0_age1/model_e60.pt (the D95 base and control; D95_BASE=<run folder> to name another)"; exit 1; }
  FR95=$(python -I -c "
import json
q = json.load(open('out/$BASE95/f0_age1/q.json')); fr = q.get('frame', {})
assert q.get('q') == 'flow' and q.get('d74') and q.get('d76') and q.get('backend') == 'jax' and fr.get('pool') and not fr.get('evt'), 'the D95 base must be a JAX flow run with D74, D76 and the subplot level: ' + json.dumps(q)
print(' '.join(f'--{k} 1' for k in ('d90', 'nbfate', 'pool', 'nohand', 'evyr', 'plotpool') if fr.get(k)))") || { echo "cannot read the base run's setup (out/$BASE95/f0_age1/q.json)"; exit 1; }
  ARMS95=${D95_ARMS:-crp cfp cre cfe}
fi
if [ "$PROBE" = d95 ]; then
  python -I -c "import sys, pyarrow.parquet as pq; n = pq.read_schema('data/seq.parquet').names; sys.exit(0 if 'd90_cut' in n and 'nf_n_s' in n else 1)" || { echo "this bundle's data is not the d90 / d92 frame (the event flag needs the neighbour fates)"; exit 1; }
  echo "D95 on fold 0 (JAX): arms $ARMS95 on the frame rules of $BASE95 ($FR95), 60 epochs; one at a time"
  for x in $ARMS95; do case "$x" in crp|cfp) echo "$x --growth $x $FR95";; cre|cfe) echo "$x --growth $x --evt 1 $FR95";;
    *) echo "unknown D95 arm $x (crp, cfp, cre, cfe)" >&2; exit 1;; esac; done > out/.d95_arms || exit 1
  cat out/.d95_arms | xargs -P 1 -L 1 bash -c 'python -I nimiwae70_cv.py --data data --out out/d95_$0 --fold 0 --age 1 --q flow --d74 1 --d76 1 --d85 1 --trees 0 --ckpts '"$CK"' --backend jax --device '"$D"' --threads '"$N"' "$@"' || { echo "an arm stopped or FAILED: see out/d95_*/f0_age1/run.log; rerun PROBE=d95 (finished epochs are kept)"; exit 1; }
  echo "done training: now POST=d95 bash run.sh $D"
  exit 0
fi
if [ "$POST" = d95 ]; then
  RUNS95=""; for x in $ARMS95; do [ -f "out/d95_$x/f0_age1/model_e60.pt" ] || { echo "missing out/d95_$x/f0_age1/model_e60.pt (D95_ARMS=\"...\" to compare fewer arms)"; exit 1; }; RUNS95="$RUNS95 out/d95_$x"; done
  for r in out/$BASE95 $RUNS95; do                                       # one at a time
    python -I nimiwae70_cv.py --data data --fold 0 --rescore91 "$r" --device "$D" --threads "$N" || { echo "a rescore FAILED; rerun POST=d95 (finished runs are kept)"; exit 1; }
  done
  python -I nimiwae70_cv.py --out out --compare95 --ref95 "$BASE95" | tail -150 || { echo "the D95 comparison FAILED"; exit 1; }
  echo "done: copy out/d95_* (the arm folders and out/d95_compare.json) and out/$BASE95/f0_age1/rows91_e60.parquet back"
  exit 0
fi
if [ "$PROBE" = d94 ] || [ "$POST" = d94 ]; then                         # D94: three times the draws, as K = 96 or as 180 epochs
  BASE94=${D94_BASE:-$(adopted92)}
  [ -f "out/$BASE94/f0_age1/model_e60.pt" ] || { echo "missing out/$BASE94/f0_age1/model_e60.pt (the D94 base run; D94_BASE=<run folder> to name another)"; exit 1; }
  BF94=$(flags_of "$BASE94") || { echo "cannot read the base run's setup (out/$BASE94/f0_age1/q.json)"; exit 1; }
  ARMS94=${D94_ARMS:-k96 e180}
fi
if [ "$PROBE" = d94 ]; then
  echo "D94 on fold 0 (JAX): arms $ARMS94 on the setup of $BASE94 ($BF94); one at a time"
  for x in $ARMS94; do case "$x" in k96) echo "k96 --k 96 --ckpts $CK $BF94";; e180) echo "e180 --ckpts 60,120,180 $BF94";;
    *) echo "unknown D94 arm $x (k96, e180)" >&2; exit 1;; esac; done > out/.d94_arms || exit 1
  cat out/.d94_arms | xargs -P 1 -L 1 bash -c 'python -I nimiwae70_cv.py --data data --out out/d94_$0 --fold 0 --age 1 --q flow --d74 1 --d76 1 --d85 1 --trees 0 --backend jax --device '"$D"' --threads '"$N"' "$@"' || { echo "an arm stopped or FAILED: see out/d94_*/f0_age1/run.log; rerun PROBE=d94 (finished epochs are kept)"; exit 1; }
  echo "done training: now POST=d94 bash run.sh $D"
  exit 0
fi
if [ "$POST" = d94 ]; then
  SPEC94=""; for x in e180 k96; do case " $ARMS94 " in *" $x "*) e=60; [ "$x" = e180 ] && e=180
      [ -f "out/d94_$x/f0_age1/model_e$e.pt" ] || { echo "missing out/d94_$x/f0_age1/model_e$e.pt (D94_ARMS=\"...\" to compare fewer arms)"; exit 1; }; SPEC94="$SPEC94${SPEC94:+,}d94_$x@$e";; esac; done
  rs() { python -I nimiwae70_cv.py --data data --fold 0 --rescore93 "$1" --compare-epoch "$2" --device "$D" --threads "$N" || { echo "a rescore FAILED ($1 at epoch $2); rerun POST=d94 (finished runs are kept)"; exit 1; }; }
  rs "out/$BASE94" 60
  case " $ARMS94 " in *" k96 "*) rs out/d94_k96 60;; esac
  case " $ARMS94 " in *" e180 "*) rs out/d94_e180 180; rs out/d94_e180 60;; esac
  python -I nimiwae70_cv.py --out out --compare93 --ref93 "$BASE94" --arms "$SPEC94" --cmp-name d94_compare.json | tail -150 || { echo "the D94 comparison FAILED"; exit 1; }
  case " $ARMS94 " in *" e180 "*) python -I nimiwae70_cv.py --out out --compare93 --ref93 "$BASE94" --arms d94_e180@60 --cmp-name d94_noise.json > /dev/null || { echo "the retraining-noise reading FAILED"; exit 1; }
    echo "retraining noise (e180 at epoch 60 against the base): out/d94_noise.json";; esac
  echo "done: copy out/d94_* (the arm folders, d94_compare.json, d94_noise.json) and out/$BASE94/f0_age1/{rows93,design93}_e60.parquet, ruler93_e60.json back"
  exit 0
fi
if [ "$PROBE" = d93 ] || [ "$POST" = d93 ] || [ "$POST" = d93r ]; then   # D93: the base run (its rules, growth law and K from its own record)
  # the base: what D94 accepted (its arm, at that arm's last epoch), else what D92 adopted, else d91_pool
  BASE93=${D93_BASE:-$(python -I -c "
import json, os
c = json.load(open('out/d94_compare.json')) if os.path.exists('out/d94_compare.json') else None
print(c['adopt'] if c and c.get('adopt') else '')")}
  [ -n "$BASE93" ] || BASE93=$(adopted92)
  EP93=${D93_EPOCHS:-$(python -I -c "
import json, os
c = json.load(open('out/d94_compare.json')) if os.path.exists('out/d94_compare.json') else {}
print(c.get('arm_epochs', {}).get('$BASE93', 60))")}
  K93=$(python -I -c "import json; print(json.load(open('out/$BASE93/f0_age1/q.json')).get('k', 32))") || { echo "cannot read out/$BASE93/f0_age1/q.json"; exit 1; }
  CK93=$(python -I -c "print(','.join(str(e) for e in range(60, $EP93 + 1, 60)) if $EP93 > 60 else '$CK')")
  [ -f "out/$BASE93/f0_age1/model_e$EP93.pt" ] || { echo "missing out/$BASE93/f0_age1/model_e$EP93.pt (the D93 base run; D93_BASE=<run folder> and D93_EPOCHS to name another)"; exit 1; }
  BF93=$(flags_of "$BASE93") || { echo "cannot read the base run's setup (out/$BASE93/f0_age1/q.json)"; exit 1; }
  BF93="$BF93 --k $K93"
  ARMS93=${D93_ARMS:-pp pred pp_pred}
  [ "$ARMS93" != finished ] || ARMS93="- $(for x in pp pred pp_pred; do [ -f "out/d93_$x/f0_age1/model_e$EP93.pt" ] && printf '%s ' $x; done)"   # am. 4, for POST: the arms that are trained to the end (none: the base's ruler and the second seed alone)
  case "$BF93" in *"--plotpool 1"*|*"--pred 1"*) echo "the base run $BASE93 already has a D93 change ($BF93): name a base without one (D93_BASE)"; exit 1;; esac
fi
if [ "$PROBE" = d93 ]; then
  python -I -c "import sys, pyarrow.parquet as pq; sys.exit(0 if 'd90_cut' in pq.read_schema('data/seq.parquet').names else 1)" || { echo "this bundle's data is not the d90 / d92 frame"; exit 1; }
  echo "D93 on fold 0 (JAX): arms $ARMS93 on the setup of $BASE93 ($BF93), $EP93 epochs (checkpoints $CK93); ${P93:=${P_D93:-1}} at a time"
  for x in $ARMS93; do case "$x" in pp) echo "pp --plotpool 1 $BF93";; pred) echo "pred --pred 1 $BF93";; pp_pred) echo "pp_pred --plotpool 1 --pred 1 $BF93";;
    s1) echo "s1 --seed 1 $BF93";;                                        # am. 4: the base's own setup once more, another seed (not an arm of the walk)
    pnw|pd101)                                                             # am. 8: the remedy's arms; am. 10: the rule is asked first (a queue that starts again tries a failed step again)
      nx=$(next_of "d93_pnw,d93_pd101" "d93_$x" "$EP93") || { echo "cannot read the state of out/d93_$x (nimiwae70_cv.py --apart)" >&2; exit 1; }
      case "$nx" in train_seed_0*) if [ "$x" = pnw ]; then echo "pnw --pred 1 --prednw 1 $BF93"; else echo "pd101 --pred 1 --d101 1 $BF93"; fi;;
        not_adopted*) echo "D93 am. 8: d93_$x is not_adopted, it is not trained again:${nx#*|}" >&2;;
        *) echo "out/d93_$x is trained to the end already" >&2;; esac;;
    pnw_s1|pd101_s1) a=${x%_s1}                                           # am. 8: once more with another seed, only where the first training held
      nx=$(next_of "d93_pnw,d93_pd101" "d93_$a" "$EP93") || { echo "cannot read the state of out/d93_$a (nimiwae70_cv.py --apart)" >&2; exit 1; }
      case "$nx" in train_seed_1*) if [ "$a" = pnw ]; then echo "$x --pred 1 --prednw 1 --seed 1 $BF93"; else echo "$x --pred 1 --d101 1 --seed 1 $BF93"; fi;;
        not_adopted*) echo "D93 am. 8: d93_$a is not_adopted, no second training:${nx#*|}" >&2;;
        compare107*) echo "out/d93_$x is trained to the end already" >&2;;
        *) echo "out/d93_$a is not trained to the end: PROBE=d93 with D93_ARMS=\"$a\" first" >&2; exit 1;; esac;;
    *) echo "unknown D93 arm $x (pp, pred, pp_pred, s1, pnw, pd101, pnw_s1, pd101_s1)" >&2; exit 1;; esac; done > out/.d93_arms || exit 1
  [ -s out/.d93_arms ] || { echo "nothing to train"; exit 0; }
  cat out/.d93_arms | xargs -P "$P93" -L 1 --process-slot-var=SLOT bash -c \
    'CUDA_VISIBLE_DEVICES=$((SLOT % '"$G"')) python -I nimiwae70_cv.py --data data --out out/d93_$0 --fold 0 --age 1 --q flow --d74 1 --d76 1 --d85 1 --trees 0 --ckpts '"$CK93"' --backend jax --device '"$D"' --threads '"$N"' "$@"; rc=$?; [ $rc -ne 76 ] || { echo "D109: the training out/d93_$0 came apart (a loss that is not finite; out/d93_$0/f0_age1/nonfinite.json): a result, it is not trained again"; exit 0; }; exit $rc' \
    || { echo "an arm stopped or FAILED: see out/d93_*/f0_age1/run.log; rerun PROBE=d93 (finished epochs are kept)"; exit 1; }
  echo "done training: now POST=d93 bash run.sh $D"
  exit 0
fi
if [ "$POST" = d93 ]; then
  RUNS93=""; SPEC93=""; for x in pp pred pp_pred; do case " $ARMS93 " in *" $x "*)
      [ -f "out/d93_$x/f0_age1/model_e$EP93.pt" ] || { echo "missing out/d93_$x/f0_age1/model_e$EP93.pt (D93_ARMS=\"...\" to compare fewer arms)"; exit 1; }; RUNS93="$RUNS93 out/d93_$x"; SPEC93="$SPEC93${SPEC93:+,}d93_$x";; esac; done
  for r in out/$BASE93 $RUNS93; do                                       # one at a time
    python -I nimiwae70_cv.py --data data --fold 0 --rescore93 "$r" --compare-epoch "$EP93" --device "$D" --threads "$N" || { echo "a rescore FAILED; rerun POST=d93 (finished runs are kept)"; exit 1; }
  done
  if [ -n "$SPEC93" ]; then
    python -I nimiwae70_cv.py --out out --compare93 --ref93 "$BASE93" --arms "$SPEC93" --compare-epoch "$EP93" | tail -150 || { echo "the D93 comparison FAILED"; exit 1; }
  fi
  if [ -f "out/d93_s1/f0_age1/model_e$EP93.pt" ]; then                    # am. 4: the base trained once more with another seed, on the same ruler: what two trainings differ by
    python -I nimiwae70_cv.py --data data --fold 0 --rescore93 out/d93_s1 --compare-epoch "$EP93" --device "$D" --threads "$N" || { echo "the rescore of out/d93_s1 FAILED; rerun POST=d93 (finished runs are kept)"; exit 1; }
    python -I nimiwae70_cv.py --out out --compare93 --ref93 "$BASE93" --arms d93_s1 --compare-epoch "$EP93" --cmp-name d93_seed_compare.json | tail -60 || { echo "the comparison of the second seed FAILED"; exit 1; }
  fi
  echo "done: copy out/d93_* (the arm folders, out/d93_compare.json, out/d93_seed_compare.json) and out/$BASE93/f0_age1/{rows93,design93}_e60.parquet, ruler93_e60.json back"
  exit 0
fi
if [ "$POST" = d93r ]; then                                               # D93 am. 8: the first look at the remedy's arms (their first training), no training here
  ARMS93R=${D93R_ARMS:-pnw pd101}; LIST93R=$(for x in $ARMS93R; do printf 'd93_%s\n' "$x"; done | paste -sd, -)
  python -I tests/nimiwae_d93_apart.py . | tail -12 || { echo "the checks of the came-apart rule FAILED (tests/nimiwae_d93_apart.py)"; exit 1; }
  python -I nimiwae70_cv.py --out out --apart --arms "$LIST93R" --compare-epoch "$EP93" | tail -120 || { echo "the came-apart rule FAILED (nimiwae70_cv.py --apart)"; exit 1; }
  FIN93R=""; HELD93R=""; READ93R=""; PENDING93R=""
  for x in $ARMS93R; do
    st=$(python -I -c "import json, sys; print(json.load(open('out/d93_remedy_apart_compare.json'))['arms'][sys.argv[1]]['seed_0']['state'])" "d93_$x") || { echo "cannot read out/d93_remedy_apart_compare.json"; exit 1; }
    case "$st" in held) HELD93R="$HELD93R d93_$x"; FIN93R="$FIN93R d93_$x"; READ93R="$READ93R d93_$x";;
      came_apart) READ93R="$READ93R d93_$x"; [ -f "out/d93_$x/f0_age1/model_e$EP93.pt" ] && FIN93R="$FIN93R d93_$x";;
      *) PENDING93R="$PENDING93R d93_$x($st)";; esac; done
  echo "D93 am. 8, the first look: held:${HELD93R:- none}; trained to the end:${FIN93R:- none}; no reading yet:${PENDING93R:- none}"
  if [ -n "$FIN93R" ]; then                                               # the D93 ruler and D93's one-seed table: a reading (D107 decides, with two trainings a side)
    for r in $BASE93 $FIN93R; do
      python -I nimiwae70_cv.py --data data --fold 0 --rescore93 "out/$r" --compare-epoch "$EP93" --device "$D" --threads "$N" || { echo "a rescore FAILED; rerun POST=d93r (finished runs are kept)"; exit 1; }
    done
    python -I nimiwae70_cv.py --out out --compare93 --ref93 "$BASE93" --arms "$(echo $FIN93R | tr ' ' ',')" --compare-epoch "$EP93" --cmp-name d93_remedy_compare.json | tail -150 || { echo "the one-seed table FAILED"; exit 1; }
  fi
  for r in $READ93R; do                                                   # the latent's place and the bound at every saved, finite checkpoint, beside the base
    E=$(finite_checkpoints "$r" "$CK93") || { echo "cannot read the checkpoints of out/$r"; exit 1; }
    [ -n "$E" ] || { echo "out/$r: no saved, finite checkpoint among $CK93: not read"; continue; }
    python -I nimiwae98_turn.py data out --runs "$BASE93" "$r" --epochs "$E" --plots 40 --big 512 --samples held-aside --threads "$N" --json "out/${r}_turn.json" || { echo "the checkpoint readings FAILED on out/$r (nimiwae98_turn.py)"; exit 1; }
  done
  if [ -n "$HELD93R" ]; then                                              # the diagnosis of am. 6 once more, on the arms that held (the base was read at POST=d93diag, on the same samples)
    set -- $HELD93R; set -o pipefail
    python -I nimiwae93_diag.py data out --runs $HELD93R --epochs "$CK93" --weight-from "$1" --threads "$N" ${D93DIAG_ARGS:-} --json out/d93_remedy_diag_turn.json 2>&1 | tee out/d93_remedy_diag.log || { echo "the diagnosis FAILED (nimiwae93_diag.py): see out/d93_remedy_diag.log"; exit 1; }
  fi
  [ -z "$PENDING93R" ] || { echo "not trained to the end, no reading:$PENDING93R: PROBE=d93 with D93_ARMS=\"...\" first, then POST=d93r again"; exit 1; }
  echo "done: out/d93_remedy_apart_compare.json, out/d93_remedy_compare.json, out/d93_<arm>_turn.json, out/d93_remedy_diag_turn.json (the watcher serves them)"
  exit 0
fi
if [ "$PROBE" = d109 ] || [ "$POST" = d109 ] || [ "$POST" = d109m ]; then   # D109: the package against trainings that come apart, on the base's setup
  BASE109=${D109_BASE:-d92_cft}
  EP109=${D109_EPOCHS:-60}                                                # 60 as every run since D91; another number only for a short trial, with CKPTS
  [ "${CK##*,}" = "$EP109" ] || { echo "the last checkpoint ($CK) is not epoch $EP109 (CKPTS and D109_EPOCHS must agree)"; exit 1; }
fi
if [ "$POST" = d109m ]; then                                              # how extreme is a trained flow, and how large is each side's gradient (CPU, saved checkpoints)
  python -I nimiwae109_flow.py --selftest | tail -1 || { echo "the measurement's self-test FAILED (nimiwae109_flow.py --selftest)"; exit 1; }
  set -o pipefail
  python -I nimiwae109_flow.py data out --runs ${D109M_RUNS:-d92_cft d93_s1 d105_stand d93_pred d93_pp_pred d93_pd101} --epochs "$CK" --threads "$N" ${D109M_ARGS:-} --json out/d109_flow_turn.json 2>&1 | tee out/d109_flow.log \
    || { echo "the measurement FAILED (nimiwae109_flow.py): see out/d109_flow.log"; exit 1; }
  echo "done: out/d109_flow_turn.json (the watcher serves it), the lines in out/d109_flow.log"
  exit 0
fi
if [ "$PROBE" = d109 ]; then
  [ -f "out/$BASE109/f0_age1/model_e$EP109.pt" ] || { echo "missing out/$BASE109/f0_age1/model_e$EP109.pt (the D109 base; D109_BASE=<run folder> to name another)"; exit 1; }
  BF109=$(flags_of "$BASE109") || { echo "cannot read the base run's setup (out/$BASE109/f0_age1/q.json)"; exit 1; }
  K109=$(python -I -c "import json; print(json.load(open('out/$BASE109/f0_age1/q.json')).get('k', 32))") || { echo "cannot read out/$BASE109/f0_age1/q.json"; exit 1; }
  BF109="$BF109 --k $K109"
  case "$BF109" in *"--pred 1"*|*"--d101 1"*|*"--prior01 1"*|*"--origin 1"*|*"--clip2 1"*) echo "the base run $BASE109 already has a change of D93, D101 or D109 ($BF109): name a base without one (D109_BASE)"; exit 1;; esac
  JAX_PLATFORMS=cpu python -I tests/nimiwae_d109.py . | tail -12 || { echo "the checks of D109's parts FAILED (tests/nimiwae_d109.py)"; exit 1; }     # on the CPU, where they were verified: they check the arithmetic, in float64 and bitwise, not the card
  for x in ${D109_ARMS:-pkg}; do
    a=${x%_s1}; SEED109=""; [ "$a" = "$x" ] || SEED109="--seed 1"
    PRED109=""; case "$a" in pred) a=pkg; PRED109="--pred 1";; *_pred) a=${a%_pred}; PRED109="--pred 1";; esac
    [ "$a" = pkg ] && a=poc
    SW109=""; rest=$a; [ -n "$rest" ] || { echo "unknown D109 arm $x"; exit 1; }
    while [ -n "$rest" ]; do
      case "${rest:0:1}" in p) SW109="$SW109 --prior01 1";; o) SW109="$SW109 --origin 1";; c) SW109="$SW109 --clip2 1";;
        *) echo "unknown D109 arm $x (pkg, pred, or letters of p (prior), o (origin), c (clip); then _pred, then _s1)"; exit 1;; esac
      rest=${rest:1}; done
    first=d109_${x%_s1}                                                   # the arm's seed-0 run folder: rule 1 is asked of it and of its _s1 (the file is this step's own; POST=d109 writes the arms' together)
    nx=$(next_of "$first" "$first" "$EP109" .d109_next.json) || { echo "cannot read the state of out/$first (nimiwae70_cv.py --apart)"; exit 1; }
    case "$nx" in not_adopted*) echo "D109: $first is not_adopted (rule 1 of D93 am. 8), out/d109_$x is not trained:${nx#*|}"; continue;; esac
    if [ -n "$SEED109" ]; then case "$nx" in train_seed_1*) ;; train_seed_0*) echo "out/$first is not trained to the end: PROBE=d109 with D109_ARMS=\"${x%_s1}\" first"; exit 1;; *) echo "out/d109_$x is trained to the end already"; continue;; esac
    else case "$nx" in train_seed_0*) ;; *) echo "out/d109_$x is trained to the end already"; continue;; esac; fi
    echo "D109 on fold 0 (JAX): the setup of $BASE109 ($BF109) with$SW109 $PRED109 $SEED109, $EP109 epochs, into out/d109_$x"
    python -I nimiwae70_cv.py --data data --out out/d109_$x --fold 0 --age 1 --q flow --d74 1 --d76 1 --d85 1 --trees 0 --ckpts "$CK" --backend jax --device "$D" --threads "$N" $SW109 $PRED109 $SEED109 $BF109; rc=$?
    case $rc in 0) ;;
      76) echo "D109: the training out/d109_$x came apart (a loss that is not finite; out/d109_$x/f0_age1/nonfinite.json says what was not finite): a result, it is not trained again";;
      *) echo "the arm $x stopped or FAILED (exit $rc): see out/d109_$x/f0_age1/run.log; rerun PROBE=d109 (finished epochs are kept)"; exit 1;; esac
  done
  echo "done training: now POST=d109 bash run.sh $D"
  exit 0
fi
if [ "$POST" = d109 ]; then                                               # the first look at D109's arms, no training
  ARMS109=${D109_ARMS:-pkg pred}; LIST109=$(for x in $ARMS109; do printf 'd109_%s\n' "${x%_s1}"; done | sort -u | paste -sd, -)
  python -I tests/nimiwae_d93_apart.py . | tail -12 || { echo "the checks of the came-apart rule FAILED (tests/nimiwae_d93_apart.py)"; exit 1; }
  python -I nimiwae70_cv.py --out out --apart --arms "$LIST109" --compare-epoch "$EP109" --cmp-name d109_apart_compare.json | tail -80 || { echo "the came-apart rule FAILED (nimiwae70_cv.py --apart)"; exit 1; }
  READ109=""; SEEN109=""; PENDING109=""
  for first in $(echo "$LIST109" | tr ',' ' '); do for r in $first ${first}_s1; do
    [ -f "out/$r/f0_age1/run.log" ] || continue
    SEEN109="$SEEN109 $r"
    st=$(python -I -c "import json, sys; print(json.load(open('out/d109_apart_compare.json'))['arms'][sys.argv[1]]['seed_1' if sys.argv[2].endswith('_s1') else 'seed_0']['state'])" "$first" "$r") || { echo "cannot read out/d109_apart_compare.json"; exit 1; }
    case "$st" in held|came_apart) ;; *) PENDING109="$PENDING109 $r($st)"; continue;; esac      # a training that stopped for another reason is read when it has been trained on
    if [ -f "out/$r/f0_age1/nonfinite.json" ]; then                        # what a stopped training wrote, and the flow at the weights it kept
      cp "out/$r/f0_age1/nonfinite.json" "out/${r}_nonfinite_turn.json"; echo "--- out/$r stopped at a loss that is not finite:"; cat "out/$r/f0_age1/nonfinite.json"; echo
      if [ -f "out/$r/f0_age1/model_nonfinite.pt" ]; then
        python -I nimiwae109_flow.py data out --file "out/$r/f0_age1/model_nonfinite.pt" --threads "$N" ${D109M_ARGS:-} --json "out/${r}_nonfinite_flow_turn.json" || { echo "the flow's reading at the kept weights FAILED on out/$r (nimiwae109_flow.py)"; exit 1; }
      fi
    fi
    E=$(finite_checkpoints "$r" "$CK") || { echo "cannot read the checkpoints of out/$r"; exit 1; }
    [ -n "$E" ] || { echo "out/$r: no saved, finite checkpoint among $CK: not read"; continue; }
    READ109="$READ109 $r"
    if [ "out/${r}_turn.json" -nt "out/$r/f0_age1/run.log" ]; then echo "out/${r}_turn.json is there and newer than the run's log: kept"; continue; fi      # the second look does not read the first's runs again
    python -I nimiwae98_turn.py data out --runs "$BASE109" "$r" --epochs "$E" --plots 40 --big 512 --samples held-aside --threads "$N" --json "out/${r}_turn.json" || { echo "the checkpoint readings FAILED on out/$r (nimiwae98_turn.py)"; exit 1; }
  done; done
  [ -n "$SEEN109" ] || { echo "no run of D109's arms is there yet (PROBE=d109 first)"; exit 1; }
  if [ -n "$READ109" ]; then
    python -I nimiwae109_flow.py data out --runs $READ109 --epochs "$CK" --threads "$N" ${D109M_ARGS:-} --json out/d109_arms_flow_turn.json 2>&1 | tee out/d109_arms_flow.log || { echo "the flow's reading FAILED (nimiwae109_flow.py): see out/d109_arms_flow.log"; exit 1; }
  else echo "no run of D109's arms has a saved, finite checkpoint ($SEEN109): the rule's file and what the stopped trainings wrote are the reading"; fi
  [ -z "$PENDING109" ] || { echo "not trained to the end, no reading:$PENDING109: PROBE=d109 with D109_ARMS=\"...\" first, then POST=d109 again"; exit 1; }
  echo "done: out/d109_apart_compare.json, out/<run>_turn.json for$READ109, out/d109_arms_flow_turn.json, out/<run>_nonfinite*_turn.json where a training stopped (the watcher serves them)"
  exit 0
fi
if [ "$POST" = d107 ]; then                                               # D107: an arm trained twice against the base trained twice, on the D93 ruler
  BASES107=${D107_BASES:-d92_cft,d93_s1}; ARMS107=${D107_ARMS:-d105_stand,d105_stand_s1}; EP107=${D107_EPOCHS:-60}
  NAME107=${D107_NAME:-d107_${ARMS107%%,*}_compare.json}
  if [ -n "${D107_APART:-}" ]; then                                       # D93 am. 8: an arm of which a training came apart is not compared (rules 1 and 2)
    NX107=$(next_of "$D107_APART" "${ARMS107%%,*}" "$EP107" "${D107_APART_NAME:-d93_remedy_apart_compare.json}") || { echo "the came-apart rule FAILED (nimiwae70_cv.py --apart)"; exit 1; }
    case "$NX107" in not_adopted*) echo "D93 am. 8: ${ARMS107%%,*} is not_adopted without a comparison:${NX107#*|} (out/${D107_APART_NAME:-d93_remedy_apart_compare.json})"; exit 0;;
      compare107*) ;; *) echo "${ARMS107%%,*}: ${NX107%% *} first (a training is not finished)"; exit 1;; esac
  fi
  python -I tests/nimiwae_d107.py . | tail -10 || { echo "the checks of the two-seed reading FAILED (tests/nimiwae_d107.py)"; exit 1; }
  for r in $(echo "$BASES107,$ARMS107" | tr ',' ' '); do                  # one at a time; runs already scored are kept
    [ -f "out/$r/f0_age1/model_e$EP107.pt" ] || { echo "missing out/$r/f0_age1/model_e$EP107.pt (D107_BASES / D107_ARMS: \"SEED0,SEED1\" run folders that are trained to the end)"; exit 1; }
    python -I nimiwae70_cv.py --data data --fold 0 --rescore93 "out/$r" --compare-epoch "$EP107" --device "$D" --threads "$N" || { echo "a rescore FAILED; rerun POST=d107 (finished runs are kept)"; exit 1; }
  done
  python -I nimiwae70_cv.py --out out --compare107 --bases "$BASES107" --arms "$ARMS107" --compare-epoch "$EP107" --cmp-name "$NAME107" | tail -150 || { echo "the D107 comparison FAILED"; exit 1; }
  echo "done: out/$NAME107 (the watcher serves it)"
  exit 0
fi
if [ "$POST" = d93diag ]; then                                            # D93 am. 6: why the training with the predictive score comes apart (CPU, saved checkpoints only)
  RUNS93D=${D93DIAG_RUNS:-d92_cft d93_pred d93_pp_pred}; EPS93D=${D93DIAG_EPOCHS:-12,24,36,48,60}; FROM93D=${D93DIAG_WEIGHT:-d93_pred}
  [ -f "out/$FROM93D/f0_age1/run.log" ] || { echo "missing out/$FROM93D/f0_age1/run.log (the run trained with the predictive score; D93DIAG_WEIGHT=<run folder> to name another)"; exit 1; }
  python -I nimiwae93_diag.py --selftest || { echo "the self-test of nimiwae93_diag.py FAILED"; exit 1; }
  set -o pipefail
  python -I nimiwae93_diag.py data out --runs $RUNS93D --epochs "$EPS93D" --weight-from "$FROM93D" --threads "$N" ${D93DIAG_ARGS:-} --json out/d93_diag_turn.json 2>&1 | tee out/d93_diag.log || { echo "the diagnosis FAILED (nimiwae93_diag.py): see out/d93_diag.log"; exit 1; }
  for r in $RUNS93D; do                                                   # the latent's scale and the bound of every checkpoint that is saved and finite (D98 am. 3's reading)
    [ "$r" = "${RUNS93D%% *}" ] && continue                               # the first run is the control: it is read beside each of the others
    E=$(finite_checkpoints "$r" "$EPS93D") || { echo "cannot read the checkpoints of out/$r"; exit 1; }
    [ -n "$E" ] || { echo "out/$r: no saved, finite checkpoint among $EPS93D: not read"; continue; }
    python -I nimiwae98_turn.py data out --runs ${RUNS93D%% *} $r --epochs "$E" --plots 40 --big 512 --samples held-aside --threads "$N" --json "out/${r}_turn.json" || { echo "the checkpoint readings FAILED on out/$r (nimiwae98_turn.py)"; exit 1; }
  done
  echo "done: out/d93_diag_turn.json, out/d93_diag.log and out/<run>_turn.json (the watcher serves the JSON files)"
  exit 0
fi
if [ "$PROBE" = d105 ] || [ "$POST" = d105 ]; then                       # D105: what the stand shows at a visit as plain inputs of every slot, on the base's setup
  BASE105=${D105_BASE:-d92_cft}
  EP105=${D105_EPOCHS:-60}                                                # 60 as every run since D91; another number only for a short trial, with CKPTS
  [ "${CK##*,}" = "$EP105" ] || { echo "the last checkpoint ($CK) is not epoch $EP105 (CKPTS and D105_EPOCHS must agree)"; exit 1; }
  [ -f "out/$BASE105/f0_age1/model_e$EP105.pt" ] || { echo "missing out/$BASE105/f0_age1/model_e$EP105.pt (the D105 base; D105_BASE=<run folder> to name another)"; exit 1; }
  python -I -c "import sys, pyarrow.parquet as pq; sys.exit(0 if 'st_age' in pq.read_schema('data/seq.parquet').names else 1)" || { echo "this bundle's data is not the d105 frame (what the stand shows: nimiwae105_frame.py)"; exit 1; }
  BF105=$(flags_of "$BASE105") || { echo "cannot read the base run's setup (out/$BASE105/f0_age1/q.json)"; exit 1; }
  K105=$(python -I -c "import json; print(json.load(open('out/$BASE105/f0_age1/q.json')).get('k', 32))") || { echo "cannot read out/$BASE105/f0_age1/q.json"; exit 1; }
  BF105="$BF105 --k $K105"
  case "$BF105" in *"--stand 1"*|*"--plotpool 1"*|*"--pred 1"*) echo "the base run $BASE105 already has a change under test here ($BF105): name a base without one (D105_BASE)"; exit 1;; esac
  ARMS105=${D105_ARMS:-stand all}
  [ "$ARMS105" != finished ] || ARMS105="- $(for x in stand all; do [ -f "out/d105_$x/f0_age1/model_e$EP105.pt" ] && printf '%s ' $x; done)"   # for POST: the arms that are trained to the end
fi
if [ "$PROBE" = d105 ]; then
  python -I tests/nimiwae_d105.py data . | tail -8 || { echo "the rule's checks FAILED (tests/nimiwae_d105.py)"; exit 1; }
  for x in $ARMS105; do                                                   # one at a time
    case "$x" in stand) A105="--stand 1";; all) A105="--stand 1 --plotpool 1 --pred 1";; stand_s1) A105="--stand 1 --seed 1";;   # stand_s1 (D107): the arm stand, another seed
      *) echo "unknown D105 arm $x (stand, all, stand_s1)"; exit 1;; esac
    echo "D105 on fold 0 (JAX): the setup of $BASE105 ($BF105) with $A105, $EP105 epochs, into out/d105_$x"
    python -I nimiwae70_cv.py --data data --out out/d105_$x --fold 0 --age 1 --q flow --d74 1 --d76 1 --d85 1 --trees 0 --ckpts "$CK" --backend jax --device "$D" --threads "$N" $A105 $BF105 || { echo "the run stopped or FAILED: see out/d105_$x/f0_age1/run.log; rerun PROBE=d105 (finished epochs are kept)"; exit 1; }
  done
  echo "done training: now POST=d105 bash run.sh $D"
  exit 0
fi
if [ "$POST" = d105 ]; then
  RUNS105=""; SPEC105=""; for x in stand all; do case " $ARMS105 " in *" $x "*)
      [ -f "out/d105_$x/f0_age1/model_e$EP105.pt" ] || { echo "missing out/d105_$x/f0_age1/model_e$EP105.pt (D105_ARMS=\"...\" to compare fewer arms, D105_ARMS=finished for those that are trained)"; exit 1; }; RUNS105="$RUNS105 out/d105_$x"; SPEC105="$SPEC105${SPEC105:+,}d105_$x";; esac; done
  [ -n "$SPEC105" ] || { echo "no D105 arm is trained to the end (out/d105_stand, out/d105_all): nothing to compare"; exit 1; }
  for r in out/$BASE105 $RUNS105; do                                     # the D93 ruler, one at a time; runs already scored are kept
    python -I nimiwae70_cv.py --data data --fold 0 --rescore93 "$r" --compare-epoch "$EP105" --device "$D" --threads "$N" || { echo "a rescore FAILED; rerun POST=d105 (finished runs are kept)"; exit 1; }
  done
  python -I nimiwae70_cv.py --out out --compare93 --ref93 "$BASE105" --arms "$SPEC105" --compare-epoch "$EP105" --cmp-name d105_compare.json | tail -150 || { echo "the D105 comparison FAILED"; exit 1; }
  echo "done: copy out/d105_* (the arm folders, out/d105_compare.json) and out/$BASE105/f0_age1/{rows93,design93}_e$EP105.parquet, ruler93_e$EP105.json back"
  exit 0
fi
if [ "$PROBE" = d92 ] || [ "$POST" = d92 ]; then                         # D92: the base = the arm D91 adopted (its frame rules and its run as the reference)
  BASE=${D92_BASE:-$(python -I -c "
import json, os
c = json.load(open('out/d91_compare.json')) if os.path.exists('out/d91_compare.json') else None
print('' if c is None or (c.get('undecided') and not c.get('adopt')) else (c.get('adopt') or 'd91_ref').replace('d91_', ''))")}
  case "$BASE" in pool) BF="--d90 1 --pool 1 --nohand 1";; pool_nf) BF="--d90 1 --nbfate 1 --pool 1";; ref) BF="--d90 1 --nbfate 1";;
    *) echo "D92 needs its base: run POST=d91 first (out/d91_compare.json); if D91 left an arm inconclusive ('undecided' there), set D92_BASE=pool|pool_nf|ref"; exit 1;; esac
  [ -f "out/d91_$BASE/f0_age1/model_e60.pt" ] || { echo "missing out/d91_$BASE/f0_age1/model_e60.pt (the D92 reference run)"; exit 1; }
  ARMS92=${D92_ARMS:-crx crx_yr cr cfc cft cftx cftx_yr cfcx cfcx_yr}     # am. 3 / 5 / 8 / 10: the nine arms; D92_ARMS="crx cr" runs or compares fewer (finished arms are skipped anyway)
fi
if [ "$PROBE" = d92 ]; then
  python -I -c "import sys, pyarrow.parquet as pq; sys.exit(0 if 'd90_cut' in pq.read_schema('data/seq.parquet').names else 1)" || { echo "this bundle's data is not the d90 frame"; exit 1; }
  python -I -c "import sys, pyarrow.parquet as pq; sys.exit(0 if 'ev_d_yr' in pq.read_schema('data/seq.parquet').names else 1)" || { echo "this bundle's data is not the d92 frame (no event years): build it from d92"; exit 1; }
  echo "D92 on fold 0 (JAX): arms $ARMS92 on the frame rules of d91_$BASE ($BF), 60 epochs; ${P92:=${P_D92:-1}} at a time"
  for x in $ARMS92; do case "$x" in crx) echo "crx --growth crx $BF";; crx_yr) echo "crx_yr --growth crx --evyr 1 $BF";; cr) echo "cr --growth cr $BF";; cfc) echo "cfc --growth cfc $BF";;
    cfcx) echo "cfcx --growth cfcx $BF";; cfcx_yr) echo "cfcx_yr --growth cfcx --evyr 1 $BF";; cft) echo "cft --growth cft $BF";;
    cftx) echo "cftx --growth cftx $BF";; cftx_yr) echo "cftx_yr --growth cftx --evyr 1 $BF";;
    *) echo "unknown D92 arm $x (crx, crx_yr, cr, cfc, cft, cftx, cftx_yr, cfcx, cfcx_yr)" >&2; exit 1;; esac; done > out/.d92_arms || exit 1
  cat out/.d92_arms | xargs -P "$P92" -L 1 --process-slot-var=SLOT bash -c \
    'CUDA_VISIBLE_DEVICES=$((SLOT % '"$G"')) python -I nimiwae70_cv.py --data data --out out/d92_$0 --fold 0 --age 1 --q flow --d74 1 --d76 1 --d85 1 --trees 0 --ckpts '"$CK"' --backend jax --device '"$D"' --threads '"$N"' "$@"' \
    || { echo "an arm stopped or FAILED: see out/d92_*/f0_age1/run.log; rerun PROBE=d92 (finished epochs are kept)"; exit 1; }
  echo "done training: now POST=d92 bash run.sh $D"
  exit 0
fi
if [ "$POST" = d92 ]; then
  RUNS92=""; for x in $ARMS92; do [ -f "out/d92_$x/f0_age1/model_e60.pt" ] || { echo "missing out/d92_$x/f0_age1/model_e60.pt (D92_ARMS=\"...\" to compare fewer arms)"; exit 1; }; RUNS92="$RUNS92 out/d92_$x"; done
  for r in out/d91_$BASE $RUNS92; do                       # one at a time: the scoring peak is not measured under shared memory
    python -I nimiwae70_cv.py --data data --fold 0 --rescore91 "$r" --device "$D" --threads "$N" || { echo "a rescore FAILED; rerun POST=d92 (finished runs are kept)"; exit 1; }
  done
  python -I nimiwae70_cv.py --out out --compare92 --ref92 "d91_$BASE" | tail -120 || { echo "the D92 comparison FAILED"; exit 1; }
  echo "done: copy out/d92_* (the arm folders and out/d92_compare.json) and out/d91_$BASE/f0_age1/rows91_e60.parquet back"
  exit 0
fi
if [ "$PROBE" = d91 ]; then
  python -I -c "import sys, pyarrow.parquet as pq; sys.exit(0 if 'd90_cut' in pq.read_schema('data/seq.parquet').names else 1)" || { echo "this bundle's data is not the d90 frame"; exit 1; }
  echo "D91 stage A on fold 0 (JAX): Q=flow D74=1 D76=1 D85=1, every fit tree, 60 epochs; arms ref, pool and pool_nf, $P at a time, $G GPU(s)"
  printf '%s\n' "ref --d90 1 --nbfate 1" "pool --d90 1 --pool 1 --nohand 1" "pool_nf --d90 1 --nbfate 1 --pool 1" | xargs -P "$P" -L 1 --process-slot-var=SLOT bash -c \
    'CUDA_VISIBLE_DEVICES=$((SLOT % '"$G"')) python -I nimiwae70_cv.py --data data --out out/d91_$0 --fold 0 --age 1 --q flow --d74 1 --d76 1 --d85 1 --trees 0 --ckpts '"$CK"' --backend jax --device '"$D"' --threads '"$T"' "$@"' \
    || { echo "an arm stopped or FAILED: see out/d91_*/f0_age1/run.log; rerun PROBE=d91 (finished epochs are kept)"; exit 1; }
  echo "done training: now POST=d91 bash run.sh $D"
  exit 0
fi
if [ "$POST" = d91 ]; then
  for r in out/d91_ref out/d91_pool out/d91_pool_nf out/d90_nbfate; do [ -f "$r/f0_age1/model_e60.pt" ] || { echo "missing $r/f0_age1/model_e60.pt"; exit 1; }; done
  # one at a time unless P_POST is set: four scorings at once on one card are not measured (the D91 training ran out of GPU memory at P=2)
  printf '%s\n' out/d91_ref out/d91_pool out/d91_pool_nf out/d90_nbfate | xargs -P "${P_POST:-1}" -L 1 --process-slot-var=SLOT bash -c 'CUDA_VISIBLE_DEVICES=$((SLOT % '"$G"')) python -I nimiwae70_cv.py --data data --fold 0 --rescore91 $0 --device '"$D --threads $N" \
    || { echo "a rescore FAILED; rerun POST=d91 (finished runs are kept)"; exit 1; }
  python -I nimiwae70_cv.py --out out --compare91 | tail -150 || { echo "the D91 comparison FAILED"; exit 1; }
  echo "done: copy out/d91_ref, out/d91_pool, out/d91_pool_nf, out/d91_compare.json and out/d90_nbfate/f0_age1/rows91_e60.parquet back"
  exit 0
fi
if [ "$POST" = d90e1 ]; then
  for r in out/d90_frame out/d90_nbfate; do [ -f "$r/f0_age1/model_e60.pt" ] || { echo "missing $r/f0_age1/model_e60.pt"; exit 1; }; done
  echo "D90 am. 3: E1 instance rows of both arms at epoch 60 (scored and unused held plots, 3 scoring seeds), then the bootstrap"
  printf '%s\n' out/d90_frame out/d90_nbfate | xargs -P 2 -L 1 --process-slot-var=SLOT bash -c 'CUDA_VISIBLE_DEVICES=$((SLOT % '"$G"')) python -I nimiwae70_cv.py --data data --fold 0 --rescore-e1 $0 --device '"$D --threads $T" \
    || { echo "an E1 rescore FAILED; rerun POST=d90e1"; exit 1; }
  python -I nimiwae70_cv.py --out out --compare-e1 || { echo "the E1 comparison FAILED"; exit 1; }
  echo "done: copy out/d90_e1.json and out/d90_*/f0_age1/e1_e60.parquet back"
  exit 0
fi
if [ "$PROBE" = d90 ]; then
  python -I -c "import sys, pyarrow.parquet as pq; sys.exit(0 if 'd90_cut' in pq.read_schema('data/seq.parquet').names else 1)" || { echo "this bundle's data is not the d90 frame: build it from d90"; exit 1; }
  python -I -c "import json, sys; sys.exit(0 if '60' in json.load(open('out/d86_alltrees/f0_age1/scores.json')) else 1)" 2>/dev/null || { echo "the reference out/d86_alltrees (scored at epoch 60) must be here"; exit 1; }
  echo "D90 on fold 0: Q=flow D74=1 D76=1 D85=1, every fit tree, 60 epochs; arms frame and nbfate, $P at a time, $G GPU(s)"
  printf '%s\n' "frame --d90 1" "nbfate --d90 1 --nbfate 1" | xargs -P "$P" -L 1 --process-slot-var=SLOT bash -c \
    'CUDA_VISIBLE_DEVICES=$((SLOT % '"$G"')) python -I nimiwae70_cv.py --data data --out out/d90_$0 --fold 0 --age 1 --q flow --d74 1 --d76 1 --d85 1 --trees 0 --ckpts 24,36,48,60 --backend torch --device '"$D"' --threads '"$T"' "$@"' \
    || { echo "an arm FAILED: see out/d90_*/f0_age1/run.log; rerun PROBE=d90 (finished epochs are kept)"; exit 1; }
  python -I nimiwae70_cv.py --out out --compare90 --data data | tail -60 || { echo "the D90 comparison FAILED"; exit 1; }
  echo "done: copy out/d90_frame, out/d90_nbfate and out/d90_compare.json back"
  exit 0
fi
if [ "$PROBE" = d89 ]; then
  python -I -c "import sys, pyarrow.parquet as pq; sys.exit(0 if 'l0' in pq.read_schema('data/seq.parquet').names else 1)" || { echo "this bundle's data is not a d78 frame: build it from d78"; exit 1; }
  echo "D89 MAR arm on fold 0: Q=flow D74=1 D76=1 D85=1 (miss terms inert under MAR), --censor mar, every fit tree, 60 epochs; 2 arms, $G GPU(s)"
  printf '%s\n' "alltrees" "deep --layers 4" | xargs -P "$P" -L 1 --process-slot-var=SLOT bash -c \
    'CUDA_VISIBLE_DEVICES=$((SLOT % '"$G"')) python -I nimiwae70_cv.py --data data --out out/d89_$0 --fold 0 --age 1 --q flow --d74 1 --d76 1 --d85 1 --censor mar --trees 0 --ckpts 24,36,48,60 --backend torch --device '"$D"' --threads '"$T"' "$@"' \
    || { echo "an arm FAILED: see out/d89_*/f0_age1/run.log; rerun PROBE=d89 (finished epochs are kept)"; exit 1; }
  echo "done: copy out/d89_alltrees and out/d89_deep back"
  exit 0
fi
if [ "$PROBE" = d86x ]; then
  python -I -c "import sys, pyarrow.parquet as pq; sys.exit(0 if 'l0' in pq.read_schema('data/seq.parquet').names else 1)" || { echo "this bundle's data is not a d78 frame: build it from d78"; exit 1; }
  E=${D86X_EPOCHS:-60}; ARMS=${D86X_ARMS:-alltrees deep wide deepwide}; LINES=()
  [ "$E" -gt 48 ] 2>/dev/null || { echo "D86X_EPOCHS must be a number above 48 (got $E): epoch 48 is D86's rule"; exit 1; }
  case " $ARMS " in *" alltrees "*) ;; *) echo "D86X_ARMS must include alltrees (the reference of the reading)"; exit 1;; esac
  for arm in $ARMS; do
    case "$arm" in alltrees) f="";; deep) f="--layers 4";; wide) f="--width 128";; deepwide) f="--layers 4 --width 128";; *) echo "unknown arm $arm"; exit 1;; esac
    [ -f "out/d86_$arm/f0_age1/train_state.pt" ] || { echo "out/d86_$arm/f0_age1/train_state.pt missing: the D86 run must be here with its training state"; exit 1; }
    LINES+=("$arm${f:+ $f}")                                        # no trailing blank: xargs -L would join it with the next line
  done
  echo "D86 extension to $E epochs on fold 0 (same setup, continued): ${#LINES[@]} arm(s), $P at a time, $G GPU(s)"
  printf '%s\n' "${LINES[@]}" | xargs -P "$P" -L 1 --process-slot-var=SLOT bash -c \
    'CUDA_VISIBLE_DEVICES=$((SLOT % '"$G"')) python -I nimiwae70_cv.py --data data --out out/d86_$0 --fold 0 --age 1 --q flow --d74 1 --d76 1 --d85 1 --trees 0 --ckpts 24,36,48,'"$E"' --extend --backend torch --device '"$D"' --threads '"$T"' "$@"' \
    || { echo "an arm FAILED: see out/d86_*/f0_age1/run.log; rerun PROBE=d86x (finished epochs are kept)"; exit 1; }
  pids=(); i=0
  for arm in $ARMS; do
    r=out/d86_$arm; [ -f "$r/gatepull_e${E}_d86.json" ] && continue
    CUDA_VISIBLE_DEVICES=$(( i % G )) python -I nimiwae70_gatepull.py --data data --run "$r" --epoch "$E" --folds 0 --tag d86 --device "$D" --threads "$T" > "$r/gatepull_e${E}_d86.log" 2>&1 &
    pids+=($!); i=$(( i + 1 ))
  done
  for p in ${pids[@]+"${pids[@]}"}; do wait "$p" || { echo "a gatepull FAILED: see out/d86_*/gatepull_e${E}_d86.log; rerun PROBE=d86x"; exit 1; }; done
  python -I nimiwae70_cv.py --out out --compare86 --compare-epoch "$E" || { echo "the D86 reading FAILED"; exit 1; }
  echo "done: copy out/d86_* and out/d86_compare_e$E.json back"
  exit 0
fi
if [ "$PROBE" = d86 ]; then
  python -I -c "import sys, pyarrow.parquet as pq; sys.exit(0 if 'l0' in pq.read_schema('data/seq.parquet').names else 1)" || { echo "this bundle's data is not a d78 frame: build it from d78"; exit 1; }
  echo "D86 capacity round 2 on fold 0: Q=flow D74=1 D76=1 D85=1, every fit tree, 48 epochs; 4 arms, $P at a time, $G GPU(s)"
  printf '%s\n' "alltrees" "deep --layers 4" "wide --width 128" "deepwide --layers 4 --width 128" | xargs -P "$P" -L 1 --process-slot-var=SLOT bash -c \
    'CUDA_VISIBLE_DEVICES=$((SLOT % '"$G"')) python -I nimiwae70_cv.py --data data --out out/d86_$0 --fold 0 --age 1 --q flow --d74 1 --d76 1 --d85 1 --trees 0 --ckpts 24,36,48 --backend torch --device '"$D"' --threads '"$T"' "$@"' \
    || { echo "an arm FAILED: see out/d86_*/f0_age1/run.log; rerun PROBE=d86 (finished arms are skipped, others resume)"; exit 1; }
  pids=(); i=0
  for arm in alltrees deep wide deepwide; do
    r=out/d86_$arm; [ -f "$r/gatepull_e48_d86.json" ] && continue
    CUDA_VISIBLE_DEVICES=$(( i % G )) python -I nimiwae70_gatepull.py --data data --run "$r" --epoch 48 --folds 0 --tag d86 --device "$D" --threads "$T" > "$r/gatepull_e48_d86.log" 2>&1 &
    pids+=($!); i=$(( i + 1 ))
  done
  for p in ${pids[@]+"${pids[@]}"}; do wait "$p" || { echo "a gatepull FAILED: see out/d86_*/gatepull_e48_d86.log; rerun PROBE=d86"; exit 1; }; done
  python -I nimiwae70_cv.py --out out --compare86 || { echo "the D86 comparison FAILED"; exit 1; }
  echo "done: copy out/d86_* and out/d86_compare.json back"
  exit 0
fi
if [ -n "$PROBE" ]; then
  [ "$PROBE" = d82 ] || { echo "PROBE must be d82, d86, d86x or d89, not $PROBE"; exit 1; }
  echo "D82 probe on fold 0: Q=flow D74=1 D76=$D76, 24 epochs; 4 arms, $P at a time, $G GPU(s)"
  printf '%s\n' "base" "deep --layers 4" "wide --width 128" "alltrees --trees 0" | xargs -P "$P" -L 1 --process-slot-var=SLOT bash -c \
    'CUDA_VISIBLE_DEVICES=$((SLOT % '"$G"')) python -I nimiwae70_cv.py --data data --out out/d82_$0 --fold 0 --age 1 --q flow --d74 1 --d76 '"$D76"' --ckpts 12,24 --backend torch --device '"$D"' --threads '"$T"' "$@"' \
    || { echo "an arm FAILED: see out/d82_*/f0_age1/run.log; rerun PROBE=d82 (finished arms are skipped, others resume)"; exit 1; }
  pids=(); i=0                                                                       # reported (D82 + the tabled D76 question): fold-0 gate pulls per arm, epoch 24
  for arm in base deep wide alltrees; do
    r=out/d82_$arm; [ -f "$r/gatepull_e24_probe.json" ] && continue
    CUDA_VISIBLE_DEVICES=$(( i % G )) python -I nimiwae70_gatepull.py --data data --run "$r" --epoch 24 --folds 0 --tag probe --device "$D" --threads "$T" > "$r/gatepull_e24_probe.log" 2>&1 &
    pids+=($!); i=$(( i + 1 ))
  done
  for p in ${pids[@]+"${pids[@]}"}; do wait "$p" || { echo "a probe gatepull FAILED: see out/d82_*/gatepull_e24_probe.log; rerun PROBE=d82"; exit 1; }; done
  python -I nimiwae70_cv.py --out out --compare82 || { echo "the D82 comparison FAILED"; exit 1; }
  echo "done: copy out/d82_* and out/d82_compare.json back"
  exit 0
fi
if [ -n "$POST" ]; then
  [ "$POST" = d76 ] || { echo "POST must be d76, not $POST"; exit 1; }
  N76=out/cv76flow; B74=out/cv74flow; ALL="0 1 2 3 4"                       # the D76 bars need every fold: FOLDS is ignored here
  for r in $N76 $B74; do for f in $ALL; do for a in 1 0; do
    [ -f "$r/f${f}_age$a/done.json" ] || { echo "missing $r/f${f}_age$a/done.json: that run has not finished (copy cv74flow here; train cv76flow first)"; exit 1; }
    [ -f "$r/f${f}_age1/model_e36.pt" ] || { echo "missing $r/f${f}_age1/model_e36.pt"; exit 1; }
  done; done; done
  complete () {   # complete FILE SCALE: a gatepull of all held plots of all five folds at epoch 36 and this eps scale (anything else is redone)
    [ -f "$1" ] && python -I -c "import json, sys; g = json.load(open(sys.argv[1])); sys.exit(0 if g.get('frac') == 1.0 and sorted(g.get('folds', {})) == list('01234') and g.get('epoch') == 36 and float(g.get('eps_scale', 1.0)) == float(sys.argv[2]) else 1)" "$1" "$2"
  }
  pids=(); i=0
  gp () {   # gp OUTPUT_JSON SCALE RUN: one gatepull on GPU i % G, skipped if a complete one exists
    local out=$1 sc=$2 run=$3
    if complete "$out" "$sc"; then echo "have $out"; return; fi
    echo "gatepull -> $out"; CUDA_VISIBLE_DEVICES=$(( i % G )) python -I nimiwae70_gatepull.py --data data --run "$run" --epoch 36 --eps-scale "$sc" --device "$D" --threads "$T" > "${out%.json}.log" 2>&1 &
    pids+=($!); i=$(( i + 1 ))
  }
  rc=0
  gp $N76/gatepull_e36.json 1 $N76; gp $B74/gatepull_e36.json 1 $B74; gp $N76/gatepull_e36_eps0.5.json 0.5 $N76; gp $N76/gatepull_e36_eps2.json 2 $N76
  for p in ${pids[@]+"${pids[@]}"}; do wait "$p" || rc=1; done              # phase 1 ends before phase 2: at most max(4, P) processes on the GPUs
  [ "$rc" -eq 0 ] || { echo "a gatepull FAILED: see $N76/gatepull_*.log and $B74/gatepull_*.log; rerun POST=d76 (complete pieces are skipped)"; exit 1; }
  echo "grid completion of $B74 (skipped where done)"
  for f in $ALL; do echo "$f"; done | xargs -P "$P" -L 1 --process-slot-var=SLOT bash -c 'CUDA_VISIBLE_DEVICES=$((SLOT % '"$G"')) python -I nimiwae70_cv.py --data data --fold $0 --rescore-grid '"$B74"' --device '"$D --threads $T" \
    || { echo "a grid rescore FAILED; rerun POST=d76"; exit 1; }
  python -I nimiwae70_cv.py --out $N76 --d76-base $B74 | tail -60 || { echo "the D76 comparison FAILED"; exit 1; }
  python -I nimiwae70_cv.py --out $N76 --summary --data data | tail -40 || { echo "the summary FAILED"; exit 1; }
  echo "done: the D76 verdict is in $N76/d76_compare.json (adopt at epoch 36); copy $N76 and $B74 back"
  exit 0
fi
if [ -n "$GRR" ]; then
  for f in $FOLDS; do [ -d "$GRR/f${f}_age1" ] || { echo "missing $GRR/f${f}_age1"; exit 1; }; done
  echo "grid completion of $GRR's last age-on checkpoints; $P at a time"
  for f in $FOLDS; do echo "$f"; done | xargs -P "$P" -L 1 --process-slot-var=SLOT bash -c 'CUDA_VISIBLE_DEVICES=$((SLOT % '"$G"')) python -I nimiwae70_cv.py --data data --fold $0 --rescore-grid '"$GRR"' --device '"$D --threads $T"
  exit $?
fi
if [ -n "$G1R" ]; then
  for f in $FOLDS; do [ -d "$G1R/f${f}_age1" ] || { echo "missing $G1R/f${f}_age1"; exit 1; }; done
  echo "rescoring $G1R on both G1 sets into ${G1R}_g1; $P at a time"
  for f in $FOLDS; do echo "$f"; done | xargs -P "$P" -L 1 --process-slot-var=SLOT bash -c 'CUDA_VISIBLE_DEVICES=$((SLOT % '"$G"')) python -I nimiwae70_cv.py --data data --out '"${G1R}_g1"' --fold $0 --rescore-g1 '"$G1R"' --device '"$D --threads $T"
  exit $?
fi
echo "q $Q, D74 $D74, D76 $D76, backend $BK, into $O; $P at a time, $T CPU threads each, $G GPU(s)"
{ for a in 1 0; do for f in $FOLDS; do echo "$f $a"; done; done; } | xargs -P "$P" -L 1 --process-slot-var=SLOT bash -c 'CUDA_VISIBLE_DEVICES=$((SLOT % '"$G"')) python -I nimiwae70_cv.py --data data --out '"$O"' --fold $0 --age $1 --q '"$Q"' --d74 '"$D74"' --d76 '"$D76"' --backend '"$BK"' --device '"$D --threads $T ${ARGS:-}"
rc=$?
python -I nimiwae70_cv.py --out "$O" --summary --data data | tail -60
[ "$rc" -eq 0 ] || echo "SOME RUNS FAILED: rerun this script, finished runs are skipped. See $O/*/run.log"
R
cat > "$W/nimiwae70/queue.sh" <<'R'
#!/usr/bin/env bash
# The steps of queue.txt one after another, unattended. Usage, from this folder:
#     nohup bash queue.sh cuda > queue.out 2>&1 &          (follow it: tail -f queue.out; the trainings also show in the watcher)
# queue.txt: one step a line, "NAME | what goes before `bash run.sh DEVICE`" (lines starting with # and empty lines are skipped).
#   - It first waits until no other run of these scripts is working on the machine (a run.sh started by hand): QUEUE_NOWAIT=1 skips that.
#   - A step that ends with exit 0 is written to out/queue_done.txt and skipped by a later start. A step that fails is written to
#     out/queue_failed.txt and the queue GOES ON with the next step (a step that needs a failed one stops by itself: it names the file
#     it misses). Starting the queue again tries the failed steps again; trainings resume at their last finished epoch.
#   - Every step's full output: out/queue_<NAME>.log. The state for the watcher: out/queue_status.json.
#   - queue.txt is read again before every step, so lines may be added to its end while the queue runs.
#   - A step "NAME | @unpack FILE.tar" is done by the queue itself: it waits until FILE.tar is there and whole (its size has not changed
#     for a minute, it lists without error and its last member is the bundle's end mark), unpacks it over this folder (code, data, run.sh, queue.sh, queue.txt; out/ is not in a
#     bundle and stays) and starts again with the new queue.txt, which names the further steps. So a later bundle only has to be copied
#     to that place, at any time, also while a step runs; never unpack one by hand while a step runs. A bundle that is not there yet
#     does not hold up the steps after its line: they run first, and the queue waits for the bundle when nothing else is left.
#   - `touch out/QUEUE_STOP`: the queue ends after the step that is running (or ends a wait for a bundle). `touch out/STOP` stops a
#     running training cleanly (the step then counts as failed and resumes at the next start).
set -uo pipefail
main() {                                                                  # one function, read whole before anything runs: a bundle unpacked over this file cannot change a queue that is running
D=${1:-cuda}; mkdir -p out; touch out/queue_done.txt out/queue_failed.txt; rm -f out/QUEUE_STOP
[ -f queue.txt ] || { echo "no queue.txt here"; exit 1; }
status() { python -I -c "
import json, sys, time
lines = lambda p: [l.strip() for l in open(p) if l.strip()]
json.dump(dict(now=time.time(), state=sys.argv[1], step=sys.argv[2], done=lines('out/queue_done.txt'), failed=lines('out/queue_failed.txt')), open('out/queue_status.json', 'w'))" "$1" "$2" 2>/dev/null || true; }
if [ "${QUEUE_NOWAIT:-0}" != 1 ]; then
  n=0; clear=0; while [ $clear -lt 2 ]; do                               # clear twice in a row: a chain of two commands has a moment between them
    if pgrep -f 'nimiwae70_cv\.py|nimiwae98_turn\.py|bash run\.sh' > /dev/null; then clear=0
      [ $((n % 10)) -eq 0 ] && echo "$(date '+%F %T') waiting: another run of these scripts is working (QUEUE_NOWAIT=1 skips the wait)"; status waiting ""; n=$((n + 1)); sleep 60
    else clear=$((clear + 1)); sleep 20; fi; done
fi
: > out/queue_failed.txt                                                  # a new start tries the failed steps again
n=0; seen=""; size=-1
while :; do
  # the first step that is neither done nor failed; a bundle that is not there yet does not hold up the steps after it
  next=""; what=""; wait_step=""; wait_file=""; while IFS= read -r line || [ -n "$line" ]; do
    case "$line" in ''|'#'*) continue;; esac
    name=$(echo "${line%%|*}" | tr -d ' '); rest=${line#*|}
    grep -qxF "$name" out/queue_done.txt && continue; grep -qxF "$name" out/queue_failed.txt && continue
    case "$rest" in *'@unpack '*) f=$(echo "${rest#*@unpack }" | tr -d ' ')
      [ -f "$f" ] || { [ -n "$wait_step" ] || { wait_step=$name; wait_file=$f; }; continue; };; esac
    next=$name; what=$rest; break
  done < queue.txt
  [ -n "$next" ] || [ -n "$wait_step" ] || break
  [ -f out/QUEUE_STOP ] && { echo "$(date '+%F %T') out/QUEUE_STOP: the queue ends here; the next step would have been ${next:-$wait_step}"; rm -f out/QUEUE_STOP; status stopped "${next:-$wait_step}"; exit 0; }
  if [ -z "$next" ]; then                                                  # only a bundle is left to wait for
    [ $((n % 30)) -eq 0 ] && echo "$(date '+%F %T') step $wait_step: waiting for $wait_file (copy it there; the queue takes it by itself)"
    status "waiting for $wait_file" "$wait_step"; n=$((n + 1)); sleep ${QUEUE_POLL:-60}; continue
  fi
  case "$what" in *'@unpack '*)
    tarfile=$(echo "${what#*@unpack }" | tr -d ' '); now=$(stat -c %s "$tarfile" 2>/dev/null || echo -1)
    last=$(tar -tf "$tarfile" 2>/dev/null | tail -1) || last=""           # whole: the same size at two looks, it lists without error, and its last member is the end mark package_gpu.sh writes (a cut copy can list cleanly)
    if [ "$seen" != "$tarfile" ] || [ "$now" != "$size" ] || [ "$last" != "nimiwae70/bundle.end" ]; then
      [ "$seen" = "$tarfile" ] && [ "$now" = "$size" ] && [ $((n % 30)) -eq 0 ] && echo "$(date '+%F %T') step $next: $tarfile is there but not whole (no end mark as its last member): still being copied, or not a bundle of package_gpu.sh"
      seen=$tarfile; size=$now; status "waiting for $tarfile (it is being copied)" "$next"; n=$((n + 1)); sleep ${QUEUE_POLL:-60}; continue
    fi
    echo "$(date '+%F %T') step $next: unpacking $tarfile over this folder"; status running "$next"
    if tar --strip-components=1 -xf "$tarfile" -C . > "out/queue_$next.log" 2>&1; then
      echo "$next" >> out/queue_done.txt; echo "$(date '+%F %T') step $next: done; starting again with the new queue.txt"
      QUEUE_NOWAIT=1 exec bash queue.sh "$D"
    else echo "$next" >> out/queue_failed.txt; echo "$(date '+%F %T') step $next: FAILED to unpack; the queue STOPS here (the folder may be half new: unpack $tarfile by hand, then start the queue again):"
      tail -5 "out/queue_$next.log" | cut -c1-300; status "stopped: unpacking failed" "$next"; exit 1; fi;;
  esac
  echo "$(date '+%F %T') step $next:$what bash run.sh $D"; status running "$next"
  bash -c "$what bash run.sh $D" > "out/queue_$next.log" 2>&1; rc=$?
  if [ $rc -eq 0 ]; then echo "$next" >> out/queue_done.txt; echo "$(date '+%F %T') step $next: done"
  else echo "$next" >> out/queue_failed.txt; echo "$(date '+%F %T') step $next: FAILED (exit $rc); the last lines of out/queue_$next.log:"; tail -5 "out/queue_$next.log" | cut -c1-300; fi
done
status finished ""
echo "$(date '+%F %T') the queue is through: done $(grep -c . out/queue_done.txt), failed $(grep -c . out/queue_failed.txt)$( [ -s out/queue_failed.txt ] && echo " ($(tr '\n' ' ' < out/queue_failed.txt))")"
[ -s out/queue_failed.txt ] && exit 1 || exit 0
}
main "$@"
R
cat > "$W/nimiwae70/queue.txt" <<'R'
# The queue of 2026-12-05 (DECISIONS D93 am. 4): what is built and has not been measured on the adopted setup. One step a line.
# 1. D93's three arms on d92_cft (plot-level pooling, the predictive score on practice copies, both) and the base once more with another
#    seed; one arm a step, so that an arm that fails does not take the others with it
d93_pp      | D93_BASE=d92_cft D93_ARMS="pp" PROBE=d93
d93_pred    | D93_BASE=d92_cft D93_ARMS="pred" PROBE=d93
d93_pp_pred | D93_BASE=d92_cft D93_ARMS="pp_pred" PROBE=d93
d93_s1      | D93_BASE=d92_cft D93_ARMS="s1" PROBE=d93
# 2. the D93 ruler on the base and on every arm that finished, the bars, and what the second seed differs by
d93_score   | D93_BASE=d92_cft D93_ARMS=finished POST=d93
# 3. D104's arm once more with another seed, then D104's comparison again with both seeds
d104_seed1  | D104_SEED=1 PROBE=d104
d104_score  | POST=d104
# 4. the next bundle (D105: new inputs, a new frame): the queue waits here until the file is copied beside this folder, unpacks it and
#    goes on with the steps its queue.txt names
batch_b     | @unpack ../nimiwae70_gpu_d105.tar
# 5. (in the bundle of step 4, as rebuilt for D107 and D93 am. 6) D93 am. 6: why the training with the predictive score comes apart, read
#    from the saved checkpoints of d92_cft, d93_pred and d93_pp_pred (CPU, no training; first, because the next arm is built on its answer)
d93_diag      | POST=d93diag
# 6. D105 (these steps run on the frame of step 4's bundle): what the stand shows at a visit as plain inputs, alone and with D93's two
#    levers; then the D93 ruler on the base and on every arm that finished, and D93's bars (out/d105_compare.json)
d105_stand    | D105_ARMS="stand" PROBE=d105
d105_all      | D105_ARMS="all" PROBE=d105
d105_score    | D105_ARMS=finished POST=d105
# 7. D93's comparison once more: an arm of step 1 that failed is tried again when the queue starts anew after step 4, and step 2 is done
#    by then (with nothing new this step rewrites the same file)
d93_score2    | D93_BASE=d92_cft D93_ARMS=finished POST=d93
# 8. D107: the arm stand once more with another seed, then its two trainings against the base's two (d92_cft, d93_s1)
d105_stand_s1 | D105_ARMS="stand_s1" PROBE=d105
d107_stand    | POST=d107
# 9. later bundles (code only: the frame stays): the queue waits for the first that it has not taken, when nothing else is left
#    (touch out/QUEUE_STOP ends the wait). A queue started from the first D105 bundle takes this list at batch_c and goes on at step 5
batch_c       | @unpack ../nimiwae70_gpu_next.tar
batch_d       | @unpack ../nimiwae70_gpu_next2.tar
# 10. (in the bundle of 2026-12-05 evening) D93 am. 8, the remedy for the predictive score's training: the score with no gradient through
#     the draws' weights (pnw), and the score as built with D101's switch (pd101); then the first look (has a training come apart; the
#     D93 ruler; the latent's place by checkpoint; the diagnosis on what held)
d93_pnw       | D93_BASE=d92_cft D93_ARMS="pnw" PROBE=d93
d93_pd101     | D93_BASE=d92_cft D93_ARMS="pd101" PROBE=d93
d93_remedy    | D93_BASE=d92_cft POST=d93r
# 11. an arm that held is trained once more with another seed (one that came apart is not: the step ends without a training), then its two
#     trainings against the base's two (D107)
d93_pnw_s1    | D93_BASE=d92_cft D93_ARMS="pnw_s1" PROBE=d93
d93_pd101_s1  | D93_BASE=d92_cft D93_ARMS="pd101_s1" PROBE=d93
d107_pnw      | D107_ARMS=d93_pnw,d93_pnw_s1 D107_APART=d93_pnw,d93_pd101 POST=d107
d107_pd101    | D107_ARMS=d93_pd101,d93_pd101_s1 D107_APART=d93_pnw,d93_pd101 POST=d107
# 12. the bundle after this one
batch_e       | @unpack ../nimiwae70_gpu_next3.tar
# 13. (in the bundle of 2026-12-06) D109, the package against trainings that come apart. First the measurement the flow's limits wait
#     for (CPU, saved checkpoints, no training)
d109_measure  | POST=d109m
# 14. the package on the base, and the package with the predictive term (seed 0 of each first: the two answers that matter come first),
#     then the first look (has a training come apart; what a stopped training wrote; the latent's place; the flow)
d109_pkg      | D109_ARMS="pkg" PROBE=d109
d109_pred     | D109_ARMS="pred" PROBE=d109
d109_look     | POST=d109
# 15. each once more with another seed (an arm of which the first training came apart is not: the step ends without a training), the
#     look again with all four, then D107: the package's two against the base's two, the term's two against the base's two (this one
#     decides) and against the package's two (what the term adds on the package)
d109_pkg_s1   | D109_ARMS="pkg_s1" PROBE=d109
d109_pred_s1  | D109_ARMS="pred_s1" PROBE=d109
d109_look2    | POST=d109
d107_d109_pkg         | D107_ARMS=d109_pkg,d109_pkg_s1 D107_APART=d109_pkg,d109_pred D107_APART_NAME=d109_apart_compare.json POST=d107
d107_d109_pred        | D107_ARMS=d109_pred,d109_pred_s1 D107_APART=d109_pkg,d109_pred D107_APART_NAME=d109_apart_compare.json POST=d107
d107_d109_pred_on_pkg | D107_BASES=d109_pkg,d109_pkg_s1 D107_ARMS=d109_pred,d109_pred_s1 D107_APART=d109_pkg,d109_pred D107_APART_NAME=d109_apart_compare.json D107_NAME=d107_d109_pred_on_pkg_compare.json POST=d107
# 16. the bundle after this one
batch_f       | @unpack ../nimiwae70_gpu_next4.tar
R
tar -cf "$OUT" -C "$W" nimiwae70
mkdir -p "$W/end/nimiwae70"; date -u '+%F %T' > "$W/end/nimiwae70/bundle.end"; tar -rf "$OUT" -C "$W/end" nimiwae70/bundle.end   # the LAST member: a copy that holds it is whole (queue.sh's @unpack step looks for it)
rm -rf "$W"; tar -tvf "$OUT" | awk '{printf "%8.1f MB  %s\n", $3/1048576, $NF}'
