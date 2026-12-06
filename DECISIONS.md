# Curation-fix decision log

Every decision point of the curation fix (branch `curation-fix`), with the options considered. Since 2026-10-26 the agent takes the recommended
option without asking (user: "go with your recommendations, but document the decision point and the different options"). Each entry says who
decided and how to reverse it.

## D1 — Sapling gap (2026-10-26, user)
- **Evidence:** about half the live saplings were missing in AL / GA / NC / SC / TN. The cause was the tree-level RECONCILECD / STATUSCD 0 exclusion; in GA, 58.8k of the 59.5k missing saplings belong to trees with an excluded code.
- **Options:**
  - (a) **fix the curation upstream** and re-derive every model's inputs;
  - (b) patch the downstream tables;
  - (c) document and ignore.
- **Chosen:** (a).

## D2 — Age scale (2026-10-26, user; revised for natural stands by D5)
- **Evidence:** TreeAge (Zenodo 14775738), the estage source for trees ≥ 5 in, runs older than FIA field ages in planted loblolly. Saplings are model-aged on field ages, which left about a 2.5-yr step at 5 in.
- **Options:**
  - (a) **field scale**: map TreeAge onto field ages;
  - (b) TreeAge scale;
  - (c) field ages only, dropping TreeAge.
- **Chosen:** (a).

## D3 — Age model targets after D2 (2026-10-26, agent)
- **Evidence:** natural stands still stepped 12–15 yr from 3–5 in to 5–7 in.
- **Options:**
  - (a) **train the model on field ages plus mapped TreeAge** (≥ 5 in);
  - (b) restrict STDAGE truth by stand type;
  - (c) only flag out-of-domain ages.
- **Chosen:** (a), with plot-grouped folds shared by the mapping and the model.

## D4 — Natural-stand sapling / timber step (2026-10-26, user)
- **Evidence:** after D3, the step check (h) still failed in natural stands (AL 12.5, KY 14.5 yr).
- **Options:**
  - (a) **accept, flag `natural_uncalibrated`, and enforce (h) for planted stands only**;
  - (b) enforce continuity by growth back-extrapolation;
  - (c) look for TOTAGE states first.
- **Chosen:** (a).

## D5 — Natural-stand age scale (2026-10-26, user; supersedes D2 for natural stands)
- **Evidence:** compared with bored SITETREE ages (independent truth):
  - planted stands on the field scale: −0.9 to +1.9 yr;
  - natural stands on the field scale: −3.3 to −15.5 yr;
  - natural stands on raw TreeAge: −1 to +4 yr.
  STDAGE is a stand-level age, broadcast onto individual trees.
- **Options:**
  - (a) **split by stratum**: planted keep the field-scale mapping, natural use raw TreeAge (model targets TreeAge), and site trees stay an independent check;
  - (b) calibrate natural TreeAge to site trees on half the plots;
  - (c) keep the field scale everywhere.
- **Chosen:** (a). `age_domain` becomes `natural_treeage_scale`.

## D6 — Two narrow failures after D5 (2026-10-26, user)
- **Evidence:**
  - (k) KY natural: −5.7 yr against bored ages (limit ±5); raw TreeAge alone is already −5.0.
  - (j) FL planted 15+ in: the model runs 3.5 yr younger than mapped TreeAge (limit ±3); this only affects trees with no TreeAge record.
- **Options:**
  - (a) **accept + flag**: named KNOWN exceptions that still FAIL if they get more than 1 yr worse, plus `age_domain` flags;
  - (b) calibrate KY natural to site trees;
  - (c) widen the limits for every state.
- **Chosen:** (a).

## D7 — Decisions taken by the agent while fixing audit findings
- **Silent re-tally detector (r2 B2).**
  - Options: plot tier only (≥ 3 saplings and ≥ 50 %), transition tier only, or **both tiers**.
  - Chosen: both. The plot tier alone missed the KY plots with 1–2 saplings.
- **Stand reset for STDAGE eligibility (r3 I2).**
  - Options: any STDAGE drop, as before; **an STDAGE drop with ≥ 50 % loss, or a cut with regeneration or that loss**; or no STDAGE at all in natural stands.
  - Chosen: the middle option. It is the documented intent, and partial cuts no longer count as resets.
- **Age-model bias at the extremes (r3 I3, r4).**
  - Options: per-source p90 trim, as before; **a robust trim (p99.5 / 3× median) plus isotonic recalibration of out-of-fold predictions**; or quantile regression.
  - Chosen: the middle option. Regression toward the mean within true-age deciles remains and is documented: a monotone map from prediction to target cannot remove bias at a given true age.
- **Rounding.** Polars rounds x.5 to even; DuckDB rounds half away from zero.
  - Chosen: round half away from zero everywhere, so Sim A/B and the trajectories share one time axis.
- **Reused tree numbers (r3 M3).**
  - Chosen: a new tree id (TREE + 100000·k) when the PREV_TRE_CN chain breaks, rather than merging.
- **Land-clearing removals (r3 M6).**
  - Chosen: `diverted_landuse`, decided from condition status rather than GRM, so the check is not circular.

## D8 — Exact form of the KNOWN-exception mechanism (2026-10-26, agent; implements D6)
- **Evidence:** in the r4 whole-state runs exactly two enforced cells fail.
  - (k) KY natural: −5.7 yr, limit ±5 (raw TreeAge −5.0).
  - (j) FL planted 15+ in: −3.5 yr, limit ±3.
  Every other cell in AL, KY, GA, TN and FL passes.
- **Options:**
  - (a) **an explicit `KNOWN_EXCEPTIONS` dict in `verify_curation_v2.py`**. Keys are (check, STATECD, stratum[, DIA class]); each entry holds the observed value, the limit, the reason and the `age_domain` flag. A failing excepted cell prints `[KNOWN]` while |value| ≤ |observed| + 1 yr (`KNOWN_DRIFT`); beyond that it FAILS, with "known exception DRIFTED" in its name.
  - (b) per-cell widened limits (limit = observed + 1). The result would read PASS, so the exception is hidden in the output.
  - (c) INFO for the two cells. This drifts silently, which the user ruled out.
- **Chosen:** (a).
  - Only exact key matches are excepted; every other cell and state stays strict.
  - The drift test compares magnitudes, so a cell flipping sign past the bound also fails.
  - If an excepted cell starts passing, the verifier prints an INFO "now passes (consider retiring it)".
  - The summary lists all KNOWN cells.
  - The recorded values come from whole-state runs; a county-subset run may land elsewhere and then fail.
- **Reverse:** delete the entry from `KNOWN_EXCEPTIONS`; the cell is strict again.

## D9 — `age_domain` known-bias flags: naming, scope, precedence (2026-10-26, agent; implements D6)
- **Evidence:** as in D8. The KY bias comes from TreeAge itself, so it touches estage-sourced as well as model-aged records. The FL bias appears only in model ages, i.e. trees without a TreeAge record.
- **Options:**
  - (a) **override `age_domain`** on the matching rows. The values are `known_bias_ky_natural_treeage` (STATECD 21, natural = STDORGCD ≠ 1 or null, age_source estage or model) and `known_bias_fl_planted_model_15plus` (STATECD 12, STDORGCD = 1, age_source model, DIA ≥ 15 in).
  - (b) a separate `age_flag` column, leaving `age_domain` untouched. This adds a 31st FIX column.
- **Chosen:** (a), as the user asked to extend `age_domain`. The rules live in one table, `age_imputation.KNOWN_BIAS_FLAGS`, applied by `flag_known_bias()` after the model domains.
  - **Consequences:**
    - KY natural estage rows, previously null, now carry the flag.
    - FL planted model ages at 15+ in leave `in_support` / `out_of_support`.
    - The verifier re-derives both rules independently and checks they hold exactly (0 missing, 0 extra).
- **Reverse:** remove the entries from `KNOWN_BIAS_FLAGS` and rerun from step 2.

## D10 — Cohort-level known-bias columns (2026-10-26, agent)
- **Options:**
  - (a) **one generic pair, `n_trees_known_bias` / `share_known_bias`** (AGB-weighted in Sim B), counting members whose `age_domain` starts with `known_bias_`;
  - (b) one pair of columns per flag (four columns now, and more for every future flag).
- **Chosen:** (a).
  - Each flag is tied to one state, so the cohort's state identifies which flag applies.
  - The schema stays fixed when flags are added or retired.
  - The pair is appended after `age_source_major` on curated_cohorts_landis, `_stdorg` and `_simB`, and the slim tables get it too. Old columns are unchanged.
- **Reverse:** drop the two names from `cohorts_landis.AGE_META_COLS` and from the column lists in cohorts_landis2, cohorts_landis_simB, attach_disturbance_simB, slim_guard and the verifier.

## D11 — Keeping `*_natural_treeage_scale` meaning "natural model ages" (2026-10-26, agent)
- **Evidence:** with D9 in place, KY natural model ages no longer carry `natural_treeage_scale`. A plain equality test would drop the KY `share_natural_treeage_scale` to 0.
- **Options:**
  - (a) **count `natural_treeage_scale` plus `known_bias_ky_natural_treeage` with age_source = model** (`cohorts_landis.IS_NATURAL_MODEL`);
  - (b) let the share follow the literal domain value.
- **Chosen:** (a). The old column keeps its r4 meaning, and the user said old columns stay unchanged.
- **Reverse:** set `IS_NATURAL_MODEL` to the plain equality.

## D12 — Check (d) for natural stands after D5 (2026-10-26, user rule applied by the agent)
- **Evidence:** re-enforced in r4, (d) natural failed in GA (1/25 species non-monotone) and FL (5/23). It passed in AL, KY and TN (0/25).
- **Options:**
  - (a) **keep it INFO, as the user's rule says ("keep INFO only if it fails")**;
  - (b) enforce it per state where it passes;
  - (c) add it as a third KNOWN exception.
- **Chosen:** (a). Planted (d) stays enforced and passes in all five states.
- **Reverse:** set the natural tuple's enforce flag to True in the (d) loop of the verifier.
- **D8–D12 outcome (2026-10-26):** whole-state KY and FL reruns give 0 FAIL, with one KNOWN cell each (KY (k) natural −5.7; FL (j) planted 15+ −3.5).
  - Flags: KY 239,128 live records; FL only 6 live model ages. FL's (j) trees carry their TreeAge age as the final age.
  - The KY step-2 resume (`FROM_STEP=2`) is EXCEPT-identical.

## D13 — Natural-stand site-tree check after audit r4 (2026-10-26, agent; per the user's rule; refines D5 / D6 / D8)
- **Evidence (r4 audit, NC / SC / MS whole-state):** raw TreeAge against bored SITETREE ages splits by wood group in natural stands.
  - Softwoods run OLD: NC +6.4 / +7.9, SC +5.7 / +6.3, MS +7.0 / +4.2 yr.
  - Hardwoods run YOUNG: NC −2.9, SC −1.4, KY −6.4 yr.
  - The stratum medians pass only where the two cancel (NC +3.0, SC +4.0). MS fails at +5.9, and KY's −5.7 is the hardwood side.
  - The +2 / +5 yr breast-height allowance alone moves the two groups 3 yr against each other.
  - 72–92 % of site-tree links are proxy matches (a unique live tree on the same condition, species and DIA).
  - D5's stated evidence ("natural raw TreeAge −1 to +4 yr") was wrong: KY was −5.0 even in its own table, and MS is +6.0.
- **Options:**
  - (a) add a KNOWN exception per failing state (MS now, more in a Region-4 run): exception creep, and it hides the wood-group pattern;
  - (b) calibrate natural TreeAge onto site trees per wood group, cross-fitted on half the plots: it uses the only per-tree truth, but that truth is weak here (dominant trees, mostly proxy links, an allowance uncertain by ±3 yr), the check stops being independent, and the user declined this option in D5;
  - (c) **natural (k) becomes INFO, reported per state × wood group (softwood / hardwood) × link method; natural ages stay on the TreeAge scale (D5) and remain flagged `natural_treeage_scale`; the KY-specific KNOWN entry and flag are retired, since all natural ages already carry the natural flag; planted (k) stays enforced; D5's evidence text is corrected**;
  - (d) widen the natural limit, which the user declined in D6 (c).
- **Chosen:** (c). The natural age scale is decided (D5). What the site trees give in natural stands is a documented uncertainty of about ±6 yr by wood group, not a reliable gate.
- **To reverse:** set natural (k) back to enforced, and pick (a) or (b).
- **FL (j):** stays a KNOWN exception (D6). It must be re-measured under the pooled Region-4 fit (D14).

## D14 — Exception values under a pooled fit (2026-10-26, agent)
- **Context:** the age model and the TreeAge mapping are fitted on all states in the DB. The recorded KNOWN values came from single-state fits, so a Region-4 run may drift past them.
- **Options:**
  - (a) re-measure them in the production Region-4 run, which may FAIL it;
  - (b) **measure them on a pooled multi-state test DB now (FL + KY + MS), and record the values as a function of the fit scope**;
  - (c) loosen the drift tolerance.
- **Chosen:** (b).

## D15 — Canonical plot key (audit r4 M-2; 2026-10-26, agent)
- **Evidence:** 75 annual plot visits in FIADB change (UNITCD, COUNTYCD, PLOT) along their PREV_PLT_CN chain, most of them into a different county. In R4: AL 3, FL 4, GA 5, KY 5, MS 0, NC 11, SC 2, TN 4 (audit a04). GA 13/2/87 146 → 45 → 146 is one example. A renumber splits one plot into two, so its trees "disappear" and reappear as new ones: GA `disappeared_inferred_removal` was 101 trees, 86 of them on such plots.
- **Options:**
  - (a) **remap in the dbconn raw views.** Every plot-keyed raw view (PLOT by CN, every other table by PLT_CN) carries the canonical key = the key at the chain's FIRST ANNUAL visit, so every stage sees one key per physical plot before anything else;
  - (b) remap only in v3's output tables. Later stages join raw COND / PLOT / data_plot_eco by plot key and would mismatch;
  - (c) drop the renumbered plots.
- **Chosen:** (a).
  - Guards: a chain that does not terminate, or canonical keys that collide on a plot-INVYR, stops the run (0 collisions in FIADB).
  - `curated_trees` appends `unitcd_raw`, `countycd_raw` and `plot_raw`. All three are kept, not just PLOT, because most renumbers also change the county.
  - The verifier rebuilds the map independently (a recursive CTE over the raw FIADB, attached as `fraw`, and an in-memory `f` catalog of remapped views) and checks (n6).
  - Map cost: about 3 s per stage connection.
- **Reverse:** make `build_plot_canon_map` return an empty map (or create the plain views), and drop the three FIX columns.

## D16 — One age scale per tree (audit r4 M-5; 2026-10-26, agent)
- **Evidence:** trees whose condition STDORGCD changes between visits mixed field-scale-mapped (planted) and raw (natural) TreeAge candidates in one median anchor (AL 5,389 trees, GA 4,262; blended offsets −9.0 / −4.8 yr). Live trees spanning two STDORGCD codes in r5: KY 458, AL 8,250, GA 8,879, TN 3,130, NC 11,059, SC 6,729, MS 10,383.
- **Options:**
  - (a) **the stratum at the tree's FIRST LIVE record** (a tree with no live record takes its first record; null or other codes = natural);
  - (b) the majority over its live records;
  - (c) the latest record;
  - (d) keep it per record (status quo).
- **Chosen:** (a).
  - It is the stand origin when the tree was first seen, and it is stable as later visits are added; the majority rule could flip it.
  - The new FIX column `age_stratum` (v3 `add_age_stratum`) drives every age-scale decision in step 2: the calibration-set planted split, `remap_estage`, training strata, the recalibration cells, support cells, the `natural_treeage_scale` domain and the known-bias flags. `cond_stdorgcd` stays a model FEATURE.
  - Check (j) and the flag rule use `age_stratum`. Checks (d), (h) and (k) keep the record's stand type, since they describe stands rather than age scales.
- **Reverse:** set `PLANTED` in age_imputation back to `(cond_stdorgcd == 1)`.

## D17 — Cross-fitted production predictions (audit r4 M-6; 2026-10-26, agent)
- **Evidence:** the recalibration map was fitted on out-of-fold predictions but applied to in-sample predictions of the training rows. Planted 5–10 in model age minus the tree's own field age, mean / median: AL +0.05 / +0.68 yr, NC +0.57 / +1.22 yr (the audit quoted +0.85 / +1.16).
- **Options:**
  - (a) **training rows (kept, trained-on) use their outer out-of-fold raw prediction, matched by tree × MEASDATE; every other row uses the full-data model; the map is applied to both**;
  - (b) apply the map only to non-training rows;
  - (c) fit the map on in-sample predictions.
- **Chosen:** (a). Outlier rows that were scored but not trained on use the full model.
  - After: AL −0.02 / +0.62 yr, NC 0.00 / +0.92 yr (MAE AL 3.19 → 3.28, NC 4.60 → 4.59).
  - Training rows using OOF predictions: AL 389,830 of 576,536 live rows; NC 317,216 of 506,268.
- **Reverse:** drop `oof_tab` in `apply_age_model`.

## D18 — One sim_year axis (audit r4 M-1; 2026-10-26, agent)
- **Evidence:** each table anchored `sim_year_map` on its own "first real row". Sim A then re-based phantoms to ≥ 0, while Sim B and the trajectories did not.
  - Shared subplot-visits with a different Sim A vs Sim B sim_year: KY 407 / 32,806, FL 1,284, AL 2,188, GA 3,440, TN 779, NC 1,667 / 52,474, SC 1,775, MS 1,727.
  - The trajectories reached sim_year −19 to −27.
- **Options:**
  - (a) **anchor at the subplot's FIRST SCAFFOLD visit (clean_subplot_years) for every table, and drop Sim A's re-base**;
  - (b) re-base every table the way Sim A did;
  - (c) anchor at the first live tree.
- **Chosen:** (a), per the batch.
  - Sim A's sim_year 0 can now be a scaffold visit with no live tree; the gap to the first live row is real elapsed time.
  - Every caller already passes the full scaffold, so the `anchors` argument of `sim_year_map` is ignored.
  - Check (n1): 0 differences and sim_year 0 at the first visit in all states.
- **Reverse:** restore the `anchors` join and the Sim A re-base.

## D19 — Sim B drops from timber members only (audit r4 I-1; 2026-10-26, agent)
- **Options for the backing check:**
  - (a) **removed / died, or alive with DAMSEV > 40** (the drop model's own damaged-alive branch);
  - (b) removed / died only, as in the batch text.
- **Chosen:** (a). Option (b) would flag legitimate damage drops. The check reports separately how many drops are backed only by damaged-alive members: 0 in every state.
- **The drops themselves:**
  - A pair counts only if the tree is a REAL record with DIA ≥ 5 at the previous visit and, if alive at the visit, real with DIA ≥ 5 there too.
  - First Sim B rows are removed from `cohort_disturbance` as well, so the table and the attached column agree.
  - That first-row rule removed 0 drops in every state: with timber-only members, a first row has no previous members.
  - **Found by the n2 check (FL 12/2/73/23 subp 3):** a tree that is still ALIVE at the visit but no longer a real ≥ 5 in record there (it shrank from 5.0 to 4.9 in, or the slot is gap-interpolated) was counted as a removal. Such pairs are now dropped: neither survivor nor removal.
- **Reverse:** `compute(..., timber_only=False)` in attach_disturbance_simB, and drop the `_first_rows` delete.

## D20 — Phantom biomass (audit r4 M-8; 2026-10-26, agent)
- **Options for the growth rate:**
  - (a) **per-tree biomass (Sim A agb / tpa; the trajectories' agb is per tree already), from REAL rows only**;
  - (b) per-tree biomass on all rows, phantoms included (circular: the cohort pass trained on tree-pass phantoms).
- **Chosen:** (a), and a phantom is capped at the debut value it is scaled from (`min(agb, …)`).
  - Training saplings with a negative raw rate (clipped to 0): NC 2,485 of 31,537 (was 5,298 on TPA-expanded AGB). What remains is real shrinkage.
- **Reverse:** remove `_bio`, the real-row filter and the `.clip(upper_bound=agb)` in cohorts_landis / build_tree_trajectories.

## D21 — Suspected false tree-number splits (audit r4; 2026-10-26, agent)
- **Evidence:** across the 8 states, the only splits linked through a dropped STATUSCD 0 record are 5 AL keys (Mobile Co. plot 105, an RC9 nonsampled visit in 2001, then RC3 entries in 2007). Each has evidence of a different tree: a dead record before (2), a species change (3), or a DIA drop of up to 25 in. 0 splits lack such evidence. GA's 176 split segments are other-key links (46) or dead-then-unlinked (130).
- **Options:**
  - (a) **no rule change, plus an INFO monitor (n7) counting status-0-linked splits without evidence**;
  - (b) add the evidence requirement now.
- **Chosen:** (a). The suspicion is not confirmed, and (b) would change 0 rows while adding a raw TREE lookup to step 1.
- **Reverse:** n/a (implement (b) if n7 ever reports > 0).

## D22 — Verifier independence and slim schema (audit r4 M-7; 2026-10-26, agent)
- **(b):** the re-tally candidate set (`ub`) is rebuilt from raw FIADB with the documented plot / transition tiers plus RC8-closure visits that have unrecorded saplings. The mismatch with `procedural_breaks` is reported as INFO; its consequences are enforced through 1g (phantoms across a re-tally).
- **(c2):** a `subp_has_dstrb` subplot needs a raw FIRST dead/cut record (not a re-record) on forest that is a cut, a harvest-inferred death (AGENTCD null, TRTCD 10) or a death under a disturbance code.
  - Enforced: flagged ⇒ attributed.
  - INFO: attributed but not flagged (trees without an age or cohort).
- **Slim:** ENFORCED that old tables keep their columns as an exact prefix (verifier section 6), and in `slim_guard.py post` via `SLIM_REF` (optional env; the r5 runs pass the R4 slim).
- **Reverse:** revert the `ub` block to `new.procedural_breaks`, and drop the checks.

## D23 — Determinism of steps 9–10 (audit r4 M-3; 2026-10-26, agent)
- **Chosen:**
  - Sim B AGB rounded to 6 dp; shares and the drop fraction to 9 dp; `dropped` / `would_be` sums to 6 dp.
  - `cohort_disturbance` sorted on its key, and the attach ordered.
  - (e) also compares `curated_cohorts_landis_simB` and `cohort_disturbance` after rerunning steps 4–10 into a second Sim B DB (`--determinism-simb-db`).
- **Reverse:** remove the rounding.

## D24 — FL (j) under the pooled fit (D14 outcome; 2026-10-26, agent)
- **Evidence:** single-state FL fit (r5): (j) planted 10–15 in and 15+ in both pass (15+ −1.6 yr). Pooled FL + KY + MS fit: 10–15 in **−3.2** (5,243 trees, a NEW failing cell) and 15+ in **−3.8** (431 trees). The 15+ cell moves 2.2 yr between fit scopes (> 1 yr), so per D14 the value is recorded per fit scope.
- **Options:**
  - (a) **key KNOWN_EXCEPTIONS by FIT SCOPE** (the DB's sorted STATECDs).
    - Retire the single-state FL entry (it passes).
    - Record pooled-scope entries for 10–15 (−3.2) and 15+ (−3.8).
    - Flag them `known_bias_fl_planted_model_10plus` (FL planted model ages, DIA ≥ 10 in) only in that fit scope. The old `…_15plus` flag is retired.
  - (b) tune the pooled model (e.g. a state feature). The user's D6 rule is not to tune these cells.
  - (c) apply the pooled values to every scope, which hides the fact that the single-state fit passes.
- **Chosen:** (a).
  - Same nature as D6: regression to the mean, which only reaches trees without a TreeAge record.
    - **r7 correction (audit B M-2): this mechanism does not hold against field truth.** In the pool, on FL planted records that have a model, an estage and a field age, model − field is −0.47 (10–15 in) / −0.33 yr (15+ in) while mapped − field is +1.94 / +0.81 yr: the (j) gap sits largely on the MAPPED side. The 88 flagged records all have a field STDAGE and take the model age; their final − field age is median +2.33 / mean −4.83 yr (single-state fit +3.33 / −2.67). The entries are re-measured under D40.
  - A scope with no recorded entries is fully strict: a Region-4 fit must re-measure these cells and record its own values, which is the point of D14.
- **Reverse:** delete the scope entries from `KNOWN_EXCEPTIONS` and `KNOWN_BIAS_FLAGS`.

## D25–D30 — Round-6 audit (2026-10-27, agent; the implementer records the details and outcomes)
- **D25, DAMSEV damaged-alive drop branch:** removed as dead code. DAMSEV is a 0–9 class code, never > 40 in R4. D19's rationale is corrected.
  - Options rejected: inventing damage biomass from damage codes; keeping the dead code.
- **D26, resurrected trees:** a dead / cut record followed by a PREV_TRE_CN-linked live record is a misrecorded death. It is excluded from fates and events, and the tree continues.
  - Options rejected: end the tree at the death; leave as is.
- **D27, gap interpolation:** kept. Check (n3) is INFO when it has no candidates, and a synthetic fixture test exercises the code.
- **D28, plot location:** the most recent visit's coordinates / ecoregion. The key, COUNTYCD included, stays the first-visit key (r7 doc fix: the latest county is only in `plot_location.LOC_COUNTYCD`).
  - Options rejected: the first-visit location; per-visit locations.
- **D29, renumbers without a PREV_PLT_CN link:** linked only on identical coordinates plus ≥ 30 % tree continuity.
  - Options rejected: ignore them; coordinates alone.
- **D30, consumer requirement (not a curation change; r7 doc fix: recorded in detail as D32, while the detailed D30 is the sapling-rate basis):**
  - Pan (landis_region4 src/data/utils.jl:371-372) recomputes its own sim_year and must use the curated axis.
  - Pan's drop consumer (utils.jl:398) defines the drop semantics the curated table must match (audit R6).
  - Both are recorded for the Pan rebuild phase.

## D31-G — Generalisation beyond Region 4 (2026-10-27, agent; recorded for the expansion phase; renumbered from a second "D31" in r7)
- **Evidence (FIADB annual live trees since 2000, by TPA_UNADJ):**
  - Interior West, North Central, Northeast and the other southern states use only 6.018 (subplot) and 74.965 (microplot), as R4 does.
  - PNW / CA also have **0.999 (macroplot) on 16.6 % of live trees**.
- **Generic, carries over:** the RC / STATUS semantics, censoring, re-records, resurrected trees, renumber links, date guards, silent re-tally detection (learned per state × MANUAL), the time axis, determinism, and the verifier.
- **Must be re-derived per region:**
  - rule (c) and every two-tier (subplot / microplot) assumption, before PNW / CA;
  - the D5 age-scale split and the natural-stand TreeAge bias pattern (measured in SE states);
  - the KNOWN exceptions, which are fit-scope keyed anyway.
- **First step of any expansion:** whole-state chain + verifier on one state per new region (e.g. OR, CO, MN, PA) before modelling.

## D25 — The damaged-alive drop branch (audit r5 R3; 2026-10-27, coordinator option (a))
- **Evidence:** DAMSEV is a 0–9 class code (10 % classes), recorded only under MANUAL 1.0–1.6; the R4 maximum is 9. The `DAMSEV > 40` branch could therefore never fire, and FIA does not quantify the biomass lost to damage.
- **Options:**
  - (a) **remove the branch and correct D19's rationale**;
  - (b) re-define damage from the DAMSEV classes or DAMAGE_AGENT_CD, which would invent a biomass loss;
  - (c) keep the dead code.
- **Chosen:** (a). Drops come from removals only; `compute()` treats every live tree at the visit as a survivor.
  - **D19 correction:** its "damaged-alive backing" option was moot. No drop ever came from that branch (n2 "0 backed only by damaged-alive members" in r5).
- **Reverse:** restore the `counted` / `severe_dmg` expressions in `cohort_disturbance.compute`.

## D26 — Resurrected trees (audit r5 R4; 2026-10-27, coordinator option (a))
- **Evidence:** some trees have a live record after their first dead / cut record, linked back by PREV_TRE_CN with raw PREV_STATUS_CD = 2. These create false deaths and false Sim B drops (GA 3, NC 3, KY 2).
- **Options:**
  - (a) **the dead / cut record is a misrecorded death: excluded from fates and events, and the tree continues**;
  - (b) end the tree at the death and drop the later records;
  - (c) keep it as is.
- **Chosen:** (a). FIA's later live record with an explicit link is the stronger evidence.
- **Implementation:**
  - New FIX column `misrecorded_death`: a dead / cut record dated before the tree's last live record that has PREV_STATUS_CD = 2 and a PREV_TRE_CN. Such a record gets `tree_fate = 'misrecorded_death'`.
  - It is excluded from: the re-record count, `final_tree_fate`, `dead_at_first_visit`, snapshots, cohort_tracking events (by tree_fate), the trajectory record set, the interpolation / zombie dead-record sets, and cohort_disturbance.
  - That visit then becomes an ordinary gap, which can be interpolated live: GA 64 of 88 such visits.
  - The verifier re-derives the rule from raw (c1). Raw records that the curation itself drops (RC7) are out of scope there.
  - **Found by the first r7 run, then fixed:**
    - (a) The later linked live record can sit on a now-NONFOREST condition. The live rule keeps it out of curated_trees, so `tree_landuse_exits` now carries `linked_live_after_dead_md`, and it counts as resurrection evidence too (NC 4 records on 3 trees, TN 1, FL 1, pool 1 trees; r7 doc fix: NC was records, not trees). For the final fate a misrecorded death counts as alive at its visit, so such trees end `diverted_landuse`.
    - (b) cohort_disturbance joined the trajectories' gap slot at a misrecorded visit to that dead record, read STATUSCD 2 and counted a false removal (AL 1, SC 3, TN 2, KY 2 drops). Phantom / gap slots are now alive by construction, and misrecorded records are never a status source.
- **Reverse:** set `res_md` to null in `classify_tree_fate`.

## D27 — Gap interpolation that never fires (audit r5 R5; 2026-10-27, coordinator)
- **Evidence:** in R4 every candidate gap spanned a censoring event, so (n3) read "0 of 0".
- **Chosen:**
  - The code is kept.
  - (n3) prints INFO "no candidates" when there are none.
  - New `selftest_fixtures.py` (run by the verifier as n9) exercises interpolation (basic / nonforest / censoring) and the timber-only drop branch (removal, shrink to 4.9 in, gap-only slot, sapling).
  - With D26 the data now does produce gap slots (GA 64; r7 doc fix: the first r6 run's 67 included 3 slots of trees merged at a coordinate link, F7-1 / D36), and (n3) checks them.
- **Reverse:** n/a.

## D28 — Plot location of a renumbered plot (audit r5 R7; 2026-10-27, coordinator option (b))
- **Evidence:** for remapped visits the coordinates are 10–60 km away, and the L4 ecoregion differs in 20 of 54.
  - For plots whose chain contains a remapped visit, the latest visit differs from the first visit in these attributes (plots: LAT/LON / county / L3 / L4 / ECOSUBCD):

    | State | Plots | LAT/LON | County | L3 | L4 | ECOSUBCD |
    |---|---|---|---|---|---|---|
    | AL | 3 | 3 | 3 | 0 | 2 | 0 |
    | FL | 4 | 2 | 4 | 0 | 1 | 0 |
    | GA | 4 | 3 | 3 | 0 | 1 | 3 |
    | KY | 5 | 5 | 5 | 0 | 1 | 2 |
    | MS | 1 | 0 | 0 | 0 | 0 | 0 |
    | NC | 11 | 11 | 11 | 0 | 6 | 3 |
    | SC | 4 | 2 | 2 | 0 | 1 | 1 |
    | TN | 4 | 4 | 4 | 1 | 1 | 3 |

  - Pan places a plot with `ANY_VALUE(LAT/LON)` over its PLOT rows, so the location it uses was arbitrary.
- **Options:**
  - (a) keep the first-visit location;
  - (b) **use the most recent visit's coordinates / ecoregion for the plot's location attributes, and keep the first-visit key for identity**;
  - (c) per-visit locations.
- **Chosen:** (b).
  - The dbconn PLOT view gives every visit of such a chain the latest visit's LAT / LON / ELEV (TEMP `plot_loc_visit`; the curated table is `plot_location`).
  - The data_plot_eco view gives the canonical key the latest raw key's eco row (L3 / L4 / ECOSUBCD / lat / lon), so the cohort tables' epa_l3 / l4 and the exported copies follow it.
  - COUNTYCD stays part of the identity key and is not changed.
  - Check (n12).
- **Reverse:** drop the LAT/LON/ELEV replacement and the data_plot_eco view branch in `dbconn.connect`.

## D29 — Renumbers without a PREV_PLT_CN link (audit r5 S1; 2026-10-27, coordinator option (b))
- **Evidence:** 42 R4 chain starts sit at an earlier chain end's exact coordinates, some with tree continuity (GA 87/45 → 87/146: 29 of 68 trees match).
- **Options:**
  - (a) ignore them;
  - (b) **link a start to an earlier end when the coordinates are identical AND ≥ 30 % of the end's live trees match on SUBP / TREE / SPCD with non-decreasing DIA**;
  - (c) coordinates alone.
- **Chosen:** (b), plus these agent rules:
  - DIA must be strictly non-decreasing (`u.DIA >= t.DIA`; the auditor's c07 allowed −0.3 in).
  - Each start takes its best end (match share, then latest end), and each end is used once.
  - A link whose re-keyed chain would collide with another visit on a plot-INVYR is dropped. FIADB-wide: 1 dropped, 18 kept.
  - At a linked chain start FIA has no PREV_TRE_CN, so a same-number record whose predecessor is live starts a NEW tree when its SPCD differs or its DIA decreased (the evidence rule in `split_reused_tree_numbers`).
- **R4 links (end → start, trees matched):** GA 13/87/45 → 87/146 (29/68 = 0.43), MS 28/163/84 → 163/101 (30/81 = 0.37), SC 45/19/74 → 19/279 (31/49 = 0.63), SC 45/19/101 → 19/280 (4/4 = 1.00).
  - The auditor's AL 61/71 → 87 (17/37 with −0.3 in tolerance) passes the strict rule too (16/37 = 0.43) and was dropped only by the collision guard (r7 doc fix). Since r7 (D37) it is a duplicate visit: the link is kept and the 71 visit of 2010 is dropped.
- The verifier rebuilds the links independently, and its map equals dbconn's (117 remapped visits, 18 links).
- **Reverse:** set `COORD_LINK_MIN_SHARE` > 1 (no links).

## D30 — Sapling growth-rate basis (audit r5 R1; 2026-10-27, agent)
- **Evidence:** r5 inferred the biomass basis from the presence of a `tpa` column. The trajectories carry `tpa` too, so their per-tree drybio_g was divided by TPA a second time, and trajectory phantoms came out 4.4 % (KY) to 8.6 % (AL; r7 doc fix, was "7.8 % (NC)") too low.
- **Chosen:** `estimate_sapling_growth_rates(df, basis=...)` takes an EXPLICIT basis: `tpa_expanded` (Sim A, agb / tpa) or `per_tree` (trajectories). Anything else raises an error.
  - The rates are written as `sapling_growth_rates_simA` / `_traj`.
  - Check (n11): per species group with ≥ 50 training trees, the two agree within 10 % or 0.002 / yr.
- **D20 correction:** D20's "per-tree biomass (… the trajectories' agb is per tree already)" described the intent, not the r5 code. In r5 only Sim A used per-tree rates. D20's NC numbers (5,298 → 2,485 negative rates) are Sim A's. The r5 trajectory phantom shares in CLAUDE.md were biased low; r6 numbers replace them.
- **Reverse:** n/a (bug fix).

## D31 — Meaning of the stored Sim B drop (audit r5 R6; 2026-10-27, agent)
- **Evidence:** Pan's `_weighted_cohort_drop` (landis_region4 src/data/utils.jl) reconstructs a row's pre-drop biomass as `agb / (1 − drop)`, so it reads drop = dropped / (row agb + dropped). The stored drop was dropped / (the previous visit's timber members grown on). Rows with ingrowth carry more AGB than that base (GA 135 rows, up to 4.8×) and were over-dropped.
- **Options:**
  - (a) **store drop = (dropped / 4046.8564224) / (agb + dropped / 4046.8564224)**, with `dropped` in drybio_g × TPA (g / acre) and agb in g / m²;
  - (b) change Pan (not allowed: read-only).
- **Chosen:** (a), applied in attach_disturbance_simB to `cohort_disturbance` and to the attached column. `dropped` / `would_be` keep the drop model's quantities.
  - Check (n8): Pan's formula reconstructs `dropped` on every drop row (max relative error 1.5e−8 in GA).
- **Reverse:** remove the UPDATE in attach_disturbance_simB.

## D32 — Pan recomputes its own time axis (audit r5 R8; consumer issue, Pan not modified)
- **Evidence:** landis_region4 src/data/utils.jl:371–372 sets `sim_year = round(days(measdate − first measdate of id_cols) / 365.25)` per plot (or subplot), ignoring the curated `sim_year`, which is the strict per-subplot axis from the first scaffold visit (M-1 / D18).
- **Auditor's c08 counts** on the r5 slim: steps where Pan's step ≠ the curated step / visits whose levels differ / steps.

  | State | Sim A (stdorg) | Sim B | Old r4 slim, stdorg |
  |---|---|---|---|
  | GA | 408 / 2,149 / 76,835 | 947 / 5,563 / 68,093 | 1,154 / 6,361 |
  | NC | 223 / 1,074 / 40,865 | 448 / 2,675 / 36,455 | – |
  | AL | 260 / 1,568 / 50,590 | 582 / 3,675 / 44,180 | – |
  | KY | 135 / 960 / 24,988 | 147 / 1,010 / 23,934 | – |

- **Required change for the Pan rebuild phase:** read `sim_year` from the curated tables (per subplot) instead of recomputing it. Otherwise two visits that round to the same year (or a subplot whose first scaffold visit has no live tree) get steps that disagree with the cohort ages' integer offsets.
- **Reverse:** n/a (documentation).

## D33 — Fit scope of a county-subset run (audit r5 S2; 2026-10-27, agent)
- **Chosen:** v3 writes `run_scope(states, counties)`. The fit scope used by `KNOWN_BIAS_FLAGS` and `KNOWN_EXCEPTIONS` is `<states>` or `<states>|counties=<s:c,…>`, so a subset run never inherits pooled entries or flags.
- **County subsets (r7 doc fix, F7-13):** a county subset selects by the CANONICAL (first-visit) COUNTYCD. A renumbered plot recorded in another county later (e.g. KY 21/3/121/18, county 125 since 2015) belongs to its first county's subset.
- **Reverse:** drop the `|counties=` suffix.

## D34 — FIADB live-tree plots absent from the curated product (genveg T1m finding; 2026-10-27, agent)
- **Evidence:** of the FIADB plots with live trees inside the R4 L3 scope, the OLD slim_r4 product lacked GA 2,507 of 8,388, FL 250 of 3,662 and KY 79 of 2,650 (the T1m count of 337 used a narrower scope).
  - The curation-fix chain keeps all but GA 4, FL 5 and KY 10.
  - Each of those residual plots is an annual, forest, sampled plot ALL of whose live trees are recorded at the next visit as STATUSCD 0 + RECONCILECD 7, "erroneously tallied previously" (e.g. GA 13/4/151/7: 7 live trees in 1997, all RC7 in 1999). The documented RC7 rule drops the erroneous earlier records.
  - None is periodic-only, and none is lost to DESIGNCD or a visit-count rule.
  - The slim universe equals the curated plots with Sim A rows. Curated plots without Sim A rows have no live trees.
- **Options:**
  - (a) **intended: keep the RC7 rule; add check (n13)** (every FIADB live-tree plot in the state is in curated_trees, or all its live trees precede an RC7 record; unexplained = 0, absent share reported);
  - (b) keep RC7-erroneous plots, which re-introduces trees FIA withdrew.
- **Chosen:** (a). The old product's gap was the old curation's exclusions, which the curation fix already removed.
- **Reverse:** n/a.

## D35 — A coordinate-linked chain start is a procedural re-tally (2026-10-27, agent; follows D29)
- **Evidence:** with the D29 links alone, the earlier chain end's live trees that were not continued at the linked start (renumbered, or not re-found) became `disappeared_inferred_removal`: GA 15 → 42, SC 2 → 18, MS 0 → 33 trees in the first r6 run. The start's new numbers would also be backfilled as if they were ingrowth.
- **Options:**
  - (a) **treat the link visit like a procedural re-tally**: censor the end's live trees that are not continued (same SUBP / TREE / SPCD, DIA not decreasing — the D29 match) as `procedural_relink` at the start visit, and add a `procedural_breaks` row (`break_kind = 'coord_link'`) that blocks every tree's backfill across it;
  - (b) accept the false removals and false ingrowth;
  - (c) drop the links again (D29 (a)).
- **Chosen:** (a). It is the same treatment FIA's own re-tallies get (RC8 / silent re-tally), and the matched trees keep their continuity.
  - The verifier re-derives both parts independently: link breaks in rule (b), and check (n14) "every end tree is continued or censored". `procedural_relink` also counts as censoring in the (b) sapling census.
- **Reverse:** remove the `_relink` block in `sql_excluded_trees` and `_brk_link` in cohorts_landis.

## D36–D45 — Round-7 audit (2026-10-27, coordinator; 6 slices, reports in scratchpad/curation_audit_r7/rep_{A..F}.md)
The chosen option comes first; rejected options follow "Rejected".

### D36 — Tree identity at reused numbers and coordinate links (F7-1 IMPORTANT, A7-1, F7-2, F14)
- A record starts a new tree when PREV_TRE_CN is null and RECONCILECD is a new-tree code (RC 1 ingrowth / 2 through-growth / 3 missed / 4 shrank-in). This applies whatever the previous same-number record's status was, live or dead (A7-1 extends D7).
- Any key censored `procedural_relink` (D35) is closed: a later record under that number is a new tree.
- Censor and status-0 events are keyed by the post-split tree id. Split trees never inherit the old id's censoring (F7-2, C-F14).
- The verifier re-derives the split independently. n14 also checks that relink-censored keys never reappear and that continued trees are not censored.
- Rejected: keeping the live-predecessor exception (it merges physically different trees: species relabelled, bogus cohorts).

### D37 — Duplicate same-INVYR visits at identical coordinates (A7-3 / F7-7)
- Two plot-visits with the same INVYR, identical LAT/LON and a D29 tree share ≥ 30 % are one physical visit: keep the visit with more live records and drop the other's records, logged in `plot_key_remap` with reason `duplicate_visit`. Only AL 1/3/61/71 vs 87 qualifies in R4.
- The collision guard otherwise stays.
- The D29 share's denominator is live SUBP ≤ 4 trees, as in the D35 census (F7-6 / A7-8). No R4 link flips.

### D38 — Link-start semantics (F7-8)
- At a D29 link start on a KINDCD 3 (replacement) plot, dead records are first-seen deaths (`first_record_dead`). They are not mortality attributed to the link interval and produce no drop.
- `first_record_dead` generalises `dead_at_first_visit` to any tree whose first record is dead (A7-11).

### D39 — Visits whose live trees were all withdrawn (A7-4)
- Flagged per visit (`all_live_withdrawn_rc7`) in curated_trees and in the cohort tables' visit metadata.
- Not dropped: the dead tally may be valid. Consumers decide; genveg's G51.1 treats such a visit as incomplete.
- RC7 dropping of earlier records stays as D34 (A7-5 noted).

### D40 — Ages (B I-1 / I-2 IMPORTANT, M-1 / M-6 / M-7 / M-8 / M-9 / M-10 / M-11)
- **Mapping.** The TreeAge → field mapping is fitted and selected on PLANTED rows only, because it is applied only to planted rows (D5). The pooled fallback is a planted-only pool. Natural rows never enter calibration. The stratum "split" decision is therefore moot and removed.
- **Mapping is enforced.** When calibration returns None (fewer than 200 planted rows), planted estage is flagged `unmapped_estage` and the verifier FAILs unless the cell is listed (M-6).
- **Recalibration acceptance**, pre-registered now: the isotonic recalibration is applied per stratum × DIA-class cell only if the nested out-of-fold MAE decreases. Otherwise that cell is identity (M-7).
- **Determinism and variance.**
  - Training rows are sorted by CN.
  - HGBT gets an explicit random_state and a seeded validation split.
  - The model is a 5-seed bagged ensemble (mean of members), which cuts the chaotic sensitivity.
  - The verifier's determinism check covers step 2 on a one-county subset at threads 1 vs 3.
  - Rejected: a single model, whose 1-row perturbation moved ages up to 9.9 yr.
- **Nesting fixes.** Inner-fold mapping excludes inner calibration plots; outlier thresholds are computed per training fold; categoricals are passed as `categorical_features` (M-8).
- **Support flag.** Natural saplings under 5 in get `out_of_support` (M-9).
- **Stand resets.** Loss is measured across the subplot's CONDIDs, so trees alive in another CONDID are not loss (M-10).
- **Model feature.** It follows `age_stratum` (M-11).
- **KNOWN values are re-measured** after the restart, under the R4 fit scope. This was already planned in D24 and is required anyway because the model changed.
  - The drift guard compares SIGNED values (M-3 / E17).
  - The 1-yr band is unchanged.
- **H_MIN_VISITS = 50** (M-4 / E15) is recorded here as set after seeing KY fail (commit 4b71262). It stays as a reliability floor. A below-floor cell that exceeds its limit is printed `FAIL-SMALL` and counts as a FAIL unless it has an explicit KNOWN entry with a reason. Rejected: a silent INFO.

### D41 — Disturbance deaths, one definition (C F1 IMPORTANT, F17, F7)
- `subp_has_dstrb` and `dead_disturbance` use ONE shared definition: AGENTCD in {10…50} or a condition DSTRBCD other than 0 / 60. It also counts deaths and cuts of trees first seen after the subplot's first visit.
- Drop attribution requires the removal visit to be the tree's first dead / cut record.
- Rejected: two definitions (8–32 % of drop rows sat on "undisturbed" subplots).

### D42 — Full removals and the Pan export (C F2 IMPORTANT)
- cohort_disturbance also emits full-removal rows (`full_removal = TRUE`, drop 1.0) instead of dropping `n_survivors == 0`.
- Consumer item for the Pan rebuild, alongside D30 / D32: Pan must read the curated cohort_disturbance (D31 drops and full removals). It must not use landis_hbad4/tools/export_cohort_disturbance.py, which re-implements pre-D19 / D25 / D26 / D31 rules and imports the main checkout.

### D43 — Reference-table contamination by reused periodic plot keys (D F1 IMPORTANT)
- export_reference_tables copies only PLOT / COND rows whose PLT_CN belongs to a visit in the curated product, plus the canonical remap's raw visits.
- STDORGCD / SITECLCD / land_use use only those rows.
- The verifier checks for absent extra rows: n12 / slim_guard post test that there are no foreign PLT_CNs.

### D44 — Product correctness hardening (cohorts C F3–F16, chain D F3–F15, trees A7-2 / A7-7 / A7-10, F7-3 / F7-4 / F7-10–12)
- **Synthetic rows.** Phantom and gap rows get their own visit's cycle / condid / INVYR / COND stratifiers, or NULL; never the debut's or the previous row's (C F3).
- **Sapling phantoms** test the MICROPLOT forest proportion (C F4).
- **MIN_BACKFILL_AGB** has explicit units per table (C F5).
- **ecosubcd** comes from data_plot_eco (C F6 / D F12).
- **land_use** is 2-way everywhere; the 4-way classification is `land_use_4way` (C F10).
- **Cut events** are keyed by subplot (C F11).
- **Age axes.** Alternate age axes are ≥ 1 or NULL (C F12).
- **Rate scope.** Sapling-rate pooling is recorded in run_scope (C F13).
- **Stale code paths refuse to run:** cohort_disturbance --attach, the cohorts_landis2 full build, and the DAMSEV pct_biomass_damaged column, which is removed (C F9, F7-10, E25).
- **Viz notebooks** take explicit DB paths (C F15).
- **Determinism.** MODE ties are broken deterministically (min) (A7-7 / F7-3); joins before cum_sum keep order explicitly (F7-4).
- **Trees.** Land-use exits use the first exit after the tree's last curated record (A7-2). The status-0 read filters P2A / COND (A7-10).
- **Keys.** Key types are INTEGER (F7-11).
- **Collision loop.** Its root is recomputed (F7-12). The D26 land-use path matches by the PREV_TRE_CN → CN link.
- **Chain** (D F3–F11):
  - correct log counts;
  - FROM_STEP compared numerically;
  - FROM_STEP=11 without SLIM_OUT refused;
  - paths made absolute before the cd;
  - `--states` passed to every step and refused when it mismatches run_scope;
  - the slim carries run_scope / plot_key_remap / plot_location plus a run id that slim_guard checks across curated / simB / slim;
  - partial outputs cleaned on failure;
  - Julia / slim_guard DuckDB capped;
  - Sim A / B land_use joins made consistent (D F15);
  - column order kept on step-6 reruns (D F9).
- **run_scope.counties** is VARCHAR (E29).

### D45 — Verifier: from consistency checker to independent re-derivation (E1–E30, F7-9, C F8, B M-5 / M-14 / M-15)
- **Exit status.** The verifier exits non-zero on any FAIL (E1).
- **Display-only invariants become checks** (E2 / E3):
  - record-level live coverage (1c = 0);
  - lost dead records;
  - SUBP > 4 rows;
  - CN uniqueness;
  - negative ages;
  - nonforest phantoms in the PRODUCT tables.
- **Completeness in both directions** (E4 / E5 / E6): product phantoms are checked against the provenance tables and the D-rules; the drop set and `subp_has_dstrb` (D41) are re-derived independently from raw FIADB and compared in both directions; (a) uses a left join.
- **Values re-derived from raw** (E7 / E8 / E9 / E10):
  - sim_year from MEASDATE by the D18 rule;
  - Sim B drop magnitudes from raw biomass;
  - real-row AGB / TPA / drybio from raw DRYBIO_AG · TPA;
  - censoring reasons and final fates from raw STATUSCD 0 / RECONCILECD.
- **Tightened checks** (E11 / E12 / E13 / E14 / E16):
  - n5 requires that no natural tree is mapped;
  - (c1) requires exact agreement and tests the harvest_inferred rule;
  - (b), n7 and "aged and attributed ⇒ flagged" are enforced;
  - a check on an empty set where data is expected FAILs, and skipped sections print SKIP;
  - tolerances are tightened to observed values plus a margin. Tightening after seeing data is conservative, and recorded here.
- **More coverage** (E20 / E21 / E22 / E23 / E24 / E18 / E19 / E26 / E27 / E28 / E30):
  - D28 is fully checked;
  - n11 asserts the basis;
  - determinism covers steps 1–10 on a subset at two thread counts;
  - product attributes are checked;
  - slim content equals the curated tables (counts and hashes);
  - fixtures are strengthened (D19 shrink branch, zombie interpolation, D26(b), the D31 formula);
  - `arg_min_null` is used;
  - output is ordered;
  - the canonical walk gets a cycle guard;
  - the SITETREE key linkage is investigated and fixed if wrong;
  - circular checks are re-derived where cheap.
- **Other verifier fixes:** (d) 0/0 FAILs (M-5); n11 compares at every level (M-14); the (j) gate and statistic use one unit (M-15); n8 re-derives `dropped` (F7-9).

### Doc items
- The D-numbers are made unique: the "Generalisation" entry becomes D31-G.
- Stale numbers are corrected: D27 GA 64; D26(a) NC records vs trees; D29 AL; D30 AL 8.6 %; R2 COND counts.
- The D28 county wording; county subsets are by canonical county (F7-13).
- D24's mechanism text is corrected (M-2).
- The age_imputation docstrings (M-16).

## D46 — Mapping acceptance per curve (ages implementer f76c872 outcome; coordinator, 2026-10-27)
**Outcome.** With D40's planted-only mapping, KY planted out-of-fold error is MAE 9.11 / bias +0.96. That is better than the old mapping (10.69 / +5.46) but still worse in MAE than raw TreeAge (8.58 / +2.33). It wins at 9+ in (8.86 vs 10.58) and loses at 5–9 in.

**Decision.** Each mapping curve (spgrpcd → major group → global) is applied only if its nested out-of-fold MAE on that curve's planted calibration rows is strictly lower than raw TreeAge's. Otherwise the curve is identity, and the rows fall through to the next level only if that level passes the same test.
- This uses the same acceptance form as D40's recalibration rule, now applied to the mapping.
- It is recorded as decided AFTER seeing the KY result.
- The test can only make the mapping less aggressive; it never tunes a curve.
- The per-curve decisions go in `estage_calibration`.

**Options considered:**
- (a) chosen: per-curve acceptance;
- (b) accept the KY result as is; rejected, because the mapping would add error where it should remove it;
- (c) a per-state on/off switch; rejected as too coarse, since in KY the 9+ in mapping helps;
- (d) DIA-class-specific curves; rejected as a new model, not a guard.

**Runtime.** Step 2 is now about 5× slower (130 HGBT fits). Accepted.

**Also required:**
- **Cohorts:** D11's "natural model ages" share must count natural `out_of_support` rows too (M-9 moved natural saplings to out_of_support).
- **Verifier:** read `age_recal_cells`, the `final` rows of age_model_cv, `unmapped_estage`, the per-curve acceptance, and the M-9 support rule. `planted_split_used` has been dropped.

**D46 outcome (b7572de; coordinator).** In KY, none of the 4 curves beats raw TreeAge out of fold, so KY planted estage is raw TreeAge (0 of 1,317 mapped).
- On the honest metric, the out-of-fold error on planted calibration rows against field STDAGE, raw is best in MAE: 8.58 vs 9.11 (D40) and 9.51 (D46 nested).
- On live records, the final-minus-field comparison favours D40 at 9+ in: MAE 5.87 vs 9.27. That comparison is largely IN-SAMPLE for the D40 mapping, because those records sit on the calibration plots. It is therefore not used as evidence.
- The decision stands as written, with no further iteration. A third post-hoc change would make the rule meaningless.
- **Known residual:** raw TreeAge on KY planted 9+ in carries a bias of +7.5 yr out of fold (n = 506). It is reported in the verifier as INFO under (h) / (k), and is a candidate for DIA-class curves in a later model version (option (d), deferred).
- **Verifier contract:**
  - an unmapped scope (`level = 'unmapped'`, fewer than 200 rows) is distinct from a rejected scope (curve rows with `applied = false`);
  - a planted row must be mapped exactly when the curve reaching it was applied.

## D47 — R8 whole-state validation findings (2026-10-28, coordinator; run at a0c5465, outputs /workspace/FIA/curated_r8)
1. **D35 × D37 (AL, n14; pipeline defect).** A visit dropped as a duplicate by D37 is not a coordinate-link end. Its trees are not censored `procedural_relink`. The kept visit's trees continue normally.
2. **The verifier's raw disturbance re-derivation (n21) applies the D34 RC7 exclusion.** Records of trees FIA withdrew as erroneously tallied (STATUSCD 0 / RECONCILECD 7) are not raw events. This is a verifier defect; the pipeline was right.
3. **The verifier's phantom block rule (n18) is NULL-safe.** A NULL debut RECONCILECD must not blank the r_a term (COALESCE). Verifier defect.
4. **The verifier's n5 distinguishes rejected from unmapped scopes (D46 contract).** Unmapped = a `level='unmapped'` row. Rejected = curve rows with `applied = false`, which are identity and not flagged. Verifier defect.
5. **KNOWN cells after the D40 / D46 age model** (the user's standing choice for age-bias failures is "accept + flag"):
   - Re-baseline the pooled scope "12,21,28" to the values measured on 2026-10-28: FL planted 15+ = −4.3. FL planted 10–15 passes now (−2.9), so its entry is retired.
   - Add new per-scope entries, each with its reason and the same ±1-yr signed drift guard:
     - scope "12", FL planted 15+ = −3.7 (regression to the mean, as the pooled FL cell);
     - scope "21", KY planted 10–15 = −4.9 (D46 raw-TreeAge residual);
     - scope "47", TN planted 15+ = −3.1;
     - pooled-scope KY planted 10–15 = +4.2.
   - Update KNOWN_BIAS_FLAGS to match.
   - **Recorded instability:** KY planted 10–15 in flips sign with the fit scope (−4.9 single-state vs +4.2 pooled). The ages of those 227 trees are not stable to the training set. They stay flagged by age_domain and are a target for the deferred DIA-class model (D46 option d).
   - Rejected: leaving them as FAILs (the verifier would never exit 0, which hides new failures); widening tolerances (post hoc).
6. **Empty or near-tied (d) cells** (KY: no planted top-25 species with ≥ 50 records per class; TN: a < 0.05-yr inversion) are data outcomes. They get KNOWN entries with that reason, keyed by scope and cell, so any NEW (d) failure still FAILs.
- **Implementation note (r8, D47.5).** The new `KNOWN_BIAS_FLAGS` rules change `age_domain` (step 2) and the cohort known-bias columns (steps 4+), and the verifier's (l) re-derives the flags exactly. So the scopes whose flags changed (12, 21, 47 and 12,21,28) are rebuilt from step 2 (FROM_STEP=2, plus the slim and the 4–10 determinism rerun). GA, MS, NC and SC carry no flag in any version and are re-verified on their existing DBs. Options: verify-only everywhere (rejected: the old DBs lack the new flags, so (l) would FAIL); a full rerun from step 1 (rejected: step 1 is unchanged for these scopes).

## D48 — Remove the coordinate-link layer (user decision 2026-10-28; supersedes D29, D35, D37 and D47.1)
**User:** "I don't think coordinate link is a good idea, because we know coordinates are fuzzed, and it's probably a stretch to do that, especially when it comes to relying on species to actually keep the identity."

**Decision.** Plot and tree identity use only FIA's identifiers and FIA's own links:
- the composite key (STATECD, UNITCD, COUNTYCD, PLOT, SUBP, TREE);
- PREV_PLT_CN, for renumbered plots (canonical key, D15 / M-2);
- PREV_TRE_CN and RECONCILECD, for reused tree numbers (M3, D36 rules other than the link rule).

**Removed:**
- **D29:** coordinate + tree-continuity links of chain starts to chain ends.
- **D35:** `procedural_relink` censoring and the `coord_link` break.
- **D37:** the duplicate-visit collapse.
- **D36's link-start split rule:** the species / DIA test at link starts.
- **D47.1:** moot.

**Consequence, accepted.** The 18 R4 coordinate-linked plot pairs (e.g. AL 1/3/61/71 vs 87, a KINDCD 3 replacement plot with the same stand; GA 87/45 → 87/146; MS 163/84 → 163/101; SC 19/74 → 19/279, 19/101 → 19/280) stay separate plots. Their pre-link history is not joined. The AL 2010 stand appears as two plot-visits in that year.

**Options:**
- (a) chosen: FIA-linked corrections only;
- (b) pure composite key with no corrections; rejected, because it reintroduces reused-number "zombie" trees and breaks PREV_PLT_CN-linked renumbered plots;
- (c) keep the links with a species-tolerant test; rejected, because coordinates are fuzzed and species is unreliable for saplings.

## D49 — NIMIWAE phantom backfill: design and pre-registered benchmark (2026-10-28, coordinator; user: NIMIWAE before the Region 4 build)
**Scope.** Only the SIZE of phantom slots, i.e. DIA and per-tree AGB at pre-debut visits. Which slots exist stays with the current rules (prior_age ≥ 1 and the D-rule blocks).

**Why NIMIWAE.** A tree is missing at a visit *because* it was small:
- below 1 in DBH for a microplot tree (debut TPA ≈ 74.965);
- below 5 in for a subplot tree (debut TPA ≈ 6.018).

That is not-missing-at-random. NIMIWAE (Lim et al. 2021) models p(x, m) = ∫ p(x | z) p(m | x) p(z) dz. It is trained with an importance-weighted bound, using K imputations x̃_m ~ p(x_m | z).

**Model.**
- Unit: one tree trajectory over its subplot's visits.
- Covariates: species group, EPA L3, planted stratum, age at visit, years from the tree's first visit, and live BA of the subplot-visit.
- x_t = (log DIA_t, log AGB_t).
- Encoder: deep set over the observed visits plus covariates → q(z), with z ∈ ℝ⁴.
- Decoder: log DIA(t) = f(z, covariates, age_t), Gaussian; log AGB = per-group allometry on log DIA, Gaussian.
- Missingness: p(m_t = observed | x_t) = σ(γ · (log DIA_t − log thr) + b), with thr = 1 in (microplot tree) or 5 in (subplot tree). γ and b are learned, so the known tally limit is soft and field misses are learned.
- Imputation: posterior mean over the importance-weighted samples.

**Data and splits.**
- Real records of tree_trajectories from the curated_r8 builds.
- Plot-level split by crc32(plot key): 70 / 15 / 15 train / val / test.
- Val is used for model choices (epochs, K, dimensions). Test is used once.

**Benchmark (pre-registered; pseudo-censoring with known truth).**
- Test trees: first real record is a microplot sapling below 3 in, there are ≥ 3 real visits, and at least one visit is below 3 in and a later one ≥ 3 in.
- Their records below 3.0 in are hidden, as an MNAR analogue of the tally limits.
- Both methods impute the hidden visits:
  - the current rule (rate back-projection from the first visible record, rates estimated on train exactly as `estimate_sapling_growth_rates` with the per-tree basis, floor 2 g);
  - NIMIWAE, trained on train under the true tally thresholds.

**Acceptance on TEST (all three required):**
1. MAE(log AGB) ≤ 0.9 × the rule's MAE.
2. In every hidden DIA class (1–2, 2–3 in) and major species group with n ≥ 200, the |median bias of log AGB| ≤ the rule's.
3. Median |relative error| of the subplot-visit hidden-AGB total ≤ the rule's.

If accepted, `backfill: nimiwae` becomes the default in cohorts_landis / build_tree_trajectories, with the rule kept as an option. If not, the rule stays and the result is recorded.

**Limits (stated in advance):** the benchmark tests extrapolation below 3 in from trees seen above it. Production also extrapolates below 1 in, and below 5 in for subplot trees, where there is no truth.

**D49 amendment — causality / monotone growth (user, 2026-10-28; recorded BEFORE any test scoring).**
"NIMIWAE must maintain causality, it cannot suggest that diameter and height decreasing then increasing again."
- **Model structure.** Each tree has a latent TRUE size path: log DIA at its last slot, plus non-negative growth increments back in time (softplus rate × elapsed years). The path is non-decreasing in time by construction.
- **Observations** are the path plus measurement noise (σ learned). Imputations are the path itself, so each importance sample and their weighted mean are monotone.
- **AGB** comes from a monotone allometry (log AGB = a_sp + softplus(b_sp) · log DIA). The unconstrained residual term is removed.
- **Bounds.** An imputed value never exceeds the tree's first observed value, the same cap as the rule.
- **Criterion 4 (hard), added:** 0 imputed trajectories with a decrease between consecutive slots or above the debut value, on the benchmark and in production.
- **Evidence.** The discarded unconstrained first model drifted (val MAE 0.63 → 1.26 → 3.45 over 3 epochs, bias −2.3): the MNAR degenerate solution of explaining missingness with ever-smaller missing values. No test data was used.

**D49 amendment 2 — absolute acceptance criteria; the rule is not a yardstick (user, 2026-10-28; recorded before the size-dependent run's results and before any test scoring).**
"Assume the baseline is wrong. You can't judge NIMIWAE this way." Criteria 1–3, which were relative to the rule, are REPLACED. The rule's numbers are reported for context only and decide nothing.

**NIMIWAE is accepted only if it passes all of the following on the TEST benchmark (pseudo-censoring at 3 in, true values known):**
- **A1, unbiased.** |median error of log AGB| ≤ 0.10 (≈ 10 %) overall, and in every hidden DIA class (1–2, 2–3 in) and major species group with n ≥ 200. The same holds for log DIA.
- **A2, calibrated.** The empirical coverage of the model's central 80 % predictive interval of log AGB, over hidden visits, is between 0.75 and 0.85, overall and per DIA class.
- **A3, totals.** The median of the subplot-visit hidden-AGB total, sum predicted / sum true, is within [0.9, 1.1].

**And on every production imputation (all phantom slots of all 8 states):**
- **P1, monotone.** 0 trajectories decrease between consecutive slots up to the debut, or exceed the debut value (the former criterion 4).
- **P2, consistent with the tally.** Imputed DIA below the tree's tally limit at every missing slot: < 1 in for microplot debuts, < 5 in for subplot debuts. Tolerance: ≥ 99 % of slots.
- **P3, physically plausible growth.** Implied annual DIA increments between imputed slots, by species group, lie inside the 1st–99th percentile range of the OBSERVED annual increments of remeasured microplot saplings (train plots, real records), for ≥ 98 % of slots.

**Accuracy is reported, not gated:** MAE of log AGB and log DIA. A1–A3 are checked on VAL for model choices; TEST is scored once.

**D49 amendment 3 — final protocol (2026-10-28; recorded before any test scoring).**
Validation-only development gave:
- unbiased point estimates (log AGB +0.03, log DIA +0.02, log HT +0.03);
- monotone paths;
- intervals too narrow (80 % coverage 0.49), because the growth process noise learned from the observed 5-yr intervals understates 10–20-yr back-extrapolation.

**Model, as frozen:**
- a monotone height path (size-dependent backward growth ODE with log-normal process noise);
- DIA = c_sp e^{ζ(z)} (HT − 4.5 ft)_+^{b_sp} + 0.01 in;
- AGB monotone allometry in DIA and HT;
- a near-step tally missingness (steepness 20 per log DIA) with a learned field-miss rate;
- the leak-free first-observed-record age proxy.

**Interval calibration:** one width factor w on the log-AGB predictive deviations, fitted on the VAL benchmark so the central 80 % interval covers 0.80 there (split-conformal style). It is frozen into the model. The A2 bar (0.75–0.85 on TEST) is unchanged.

**Final run:**
1. Prep on all 8 curated_r8 states (D48 builds).
2. Train on train plots.
3. Select the epoch on VAL by |median bias log AGB| (coverage is handled by w).
4. Fit w on VAL.
5. Score TEST once against A1–A3. Then run P1–P3 on every production imputation.
6. Report everything, pass or fail.

**D49 outcome (TEST scored once, 2026-10-28; /workspace/FIA/nimiwae_r8/final/bench_report_test.json).** NOT ACCEPTED: the rule stays the production backfill.
- **A1 (unbiased) FAIL.** Overall log AGB +0.019 and log DIA +0.011 pass. But at 1–2 in, log AGB is **+0.18** (log DIA +0.07), and softwoods (major group 1) are log AGB **+0.16**. Every other cell is within ±0.07.
- **A2 (calibrated) FAIL.** Overall 80 % coverage is 0.800 and 2–3 in is 0.845, but 1–2 in is **0.70**.
- **A3 (totals) PASS:** median subplot-total ratio 1.06.
- **P1 (monotone) PASS:** 0 / 0 / 0 violations.
- **Accuracy:** MAE log AGB 0.83, log DIA 0.32.
- **Context only:** the current rule on the same test has bias log AGB **+0.47** and a median subplot-total ratio of **1.51**. It would fail A1 and A3 by a wide margin.

**Diagnosis.** The failure is concentrated in the smallest trees and in biomass, not diameter: DIA bias is small, and the AGB bias comes from the allometry, which is log-linear in DIA and HT and too stiff at the smallest sizes. Over training, the validation bias drifts monotonically (+0.26 → −0.24), so the selected epoch is a zero-crossing, not a converged optimum.

**Status.** TEST has now been used. Any revised model needs a FRESH held-out set. Options:
- a new plot split, with this test set retired;
- a different state held out.

## D50 — NIMIWAE revision and fresh held-out test (2026-10-30, user: option 1; recorded before any training)
**Fresh split.**
- The old TEST plots are retired as a test set and move to train.
- VAL is unchanged and used for model choices.
- The new TEST is the old-train plots with crc32(plot key + "|r2") % 100 < 22, about 15 % of all plots. The previous model never evaluated these plots; they were only training data for a model that is now discarded.
- The benchmark definition is unchanged (pseudo-censoring at 3 in).

**Model changes (aimed at the D49 failure, not at the bars):**
1. **Flexible monotone allometry.** log AGB = a_sp + b_sp·s + c·h + Σ_j w_{g,j}·φ_j(s), with s = log DIA and h = log HT. The φ_j are increasing hinge functions, relu(s − t_j) and −relu(t_j − s), at knots of 0.5, 1, 2, 3 and 5 in, with weights w ≥ 0 per major species group. It stays monotone in DIA and HT and can bend at small sizes.
2. **A training schedule that converges.** Cosine learning-rate decay from 2e-3 to 1e-5 over 10 epochs, with weight decay 1e-5. The model is the FINAL epoch; there is no epoch picking, so a bias zero-crossing can no longer be selected. Validation bias per epoch is reported as a convergence diagnostic.
3. **Interval width factors per imputed size class** (imputed DIA < 2 in vs ≥ 2 in), each fitted on VAL to cover 0.80 there. A2 is per class, and the class is known at prediction time from the imputed DIA.

**Unchanged:** the bars A1–A3 and P1–P3; TEST scored once; outcome recorded whatever it is.

**D50 outcome (fresh TEST scored once, 2026-10-30; /workspace/FIA/nimiwae_r8/d50/bench_report_test.json).** NOT ACCEPTED.
- **A1 FAIL.** Overall log AGB +0.025 and log DIA +0.028 pass, and so does 1–2 in (log AGB −0.06). But softwoods (major group 1) are **+0.24** and major group 2 **+0.11**.
- **A2 FAIL.** Overall coverage is 0.80, but 1–2 in is **0.69** and 2–3 in **0.853**.
- **A3 PASS** (1.06). **P1 PASS** (0 violations).
- **Accuracy:** MAE log AGB **1.37**, worse than the rule (1.03, context only). The validation MAE rose over training (0.63 → 1.38) while the bias converged near 0, and the interval width factors needed ≈ 4×.

**Reading.** The NIMIWAE objective, the likelihood of the observed visits under not-missing-at-random missingness, does not identify the pre-debut path: more training fits the observed period better while the extrapolation gets noisier. The fixes for the D49 failure (allometry, schedule) moved the bias but not this.

**Status.** Two test sets are now used. Any further candidate needs a clean held-out set: a whole held-out state is cleanest. Options (user): see the session report. The rule stays in production, with its measured bias (+0.47 log AGB, totals 1.51) on record.

## D51 — NIMIWAE redesign: causal forward growth with growth drivers (user, 2026-10-30; recorded before any code or training)
**User.** "You are mis-modeling with nimiwae… the observed data encoder is doing the heavy lifting… be clever about growth curves and what might affect them… bundle in enough information to guide that, also the causal dependency."

**What was wrong.**
- **Anti-causal generation.** D49/D50 integrated sizes BACKWARDS from the last visit, so the unobserved early states inherited every accumulated error.
- **No drivers.** The growth rate had almost no information about WHY a tree grows fast or slow, so the encoder had nothing to work with.

**Generative model (forward in time, causal).**
- **Per-tree latents:**
  - z (vigour / microsite);
  - the age at the first observed record, A_f. Its prior is log-normal around the leak-free age proxy (from the first observed record only), with sd 0.4 in log space.
- Establishment is at t_f − A_f.
- **Effective age** accumulates forward: a_eff(t) = Σ over the intervals since establishment of Δyears · m_t · ε_t.
  - m_t = exp(f(z, competition_t, release_t, climate anomaly_t)) is the growth modifier of the interval.
  - ε_t is log-normal process noise.
  - So a_eff is non-decreasing, and each interval depends only on its own covariates.
- **Height** is a Chapman–Richards curve, H(t) = Hmax (1 − e^{−k a_eff})^p, with Hmax, k and p depending on z, species and site (site index SICOND with a missing flag, SITECLCD, PHYSCLCD, slope / aspect) and on the L4 climate normals. Height is monotone in time by construction.
- **DIA and AGB.** DIA = c (H − 4.5 ft)_+^b + 0.01 in (the breast-height anchor). AGB comes from the monotone hinge allometry.
- **Missingness** is the near-step tally limit with a learned field-miss rate (as D49).

**Per-interval drivers (causal: the interval ending at each slot).**
- **Competition:** BA of the OTHER trees on the subplot at the slot (the subplot BA minus the tree's own BA, so there is no leak from a hidden tree), and stems per acre.
- **Release:** a cut (TRTCD 10) or disturbance (DSTRBCD other than 0 / 60) recorded on the tree's condition at the slot.
- **Climate:** the mean yearly tmean, ppt and vpdmax of the L4 over the interval, as anomalies against its 1991–2020 normal. Calendar years are used only for this join.
- Crown ratio and crown class are OBSERVATIONS seen by the encoder, masked at hidden or missing visits.

**Encoder.** Observed sizes, crown measures and all per-slot drivers → q(z) and q(log A_f).

**Splits.** VAL is unchanged. The new TEST is plots never scored before: d50-train plots that were in neither earlier test, with crc32(key + "|r3") % 100 < 18. Both earlier tests move to train.

**Training.** Cosine decay; the final epoch is the model; width factors per imputed size class are fitted on VAL.

**Bars unchanged:** A1–A3 and P1–P3. TEST is scored once.

**Dev amendments (2026-10-30; VAL diagnostics only, before any TEST scoring; benchmark construction and bars unchanged).**

Each amendment fixes a specific model error that the VAL failure dumps showed. Dev runs used 200k train trees × 4 epochs.

1. **Prep fixes.**
   - The PRISM values are stored as text: they are now cast via VARCHAR.
   - The COND join was 100 % null: `tree_trajectories.plt_cn` is the plot key, not the FIA CN. The CN is now resolved through PLOT on (state, unit, county, plot, measurement date).
   - Site index is still null on 38 % of slots; it is flagged as missing.
2. **The tally limit was removed from the growth / encoder covariates.**
   - It is a measurement-design property, not a growth driver, and it now lives only in the missingness model.
   - Training sees only 1 in and 5 in, so the bench's 3 in was out of distribution.
3. **Point imputation is the weighted posterior MEDIAN per slot.**
   - The previous summary was the mean of log size. A few pre-breast-height paths (DIA floor 0.01 in) dragged it down.
   - The median is the Bayes point for the absolute-error bars.
   - A pointwise quantile of non-decreasing paths with shared weights is non-decreasing, so P1 holds by construction.
   - Totals keep the linear posterior mean.
4. **The age prior is a learned conditional (empirical-Bayes) prior.**
   - δ ~ N(μ(x_f), σ(x_f)), where x_f is the covariates of the FIRST observed record only (DIA, HT, crown ratio / class, competition, stems) plus site / species.
   - Cause: VAL dumps showed suppressed hardwood advance regeneration (1–2 in for ~20 yr) "established" at the first hidden slot. The curated ages are compressed for these trees: the bench's own curated debut ages (median 23 yr for CCLCD 5) contradict their 1.4 in records 20 yr earlier. The fixed sd 0.4 around the proxy could not correct this.
5. **The AGB likelihood uses the MEASURED DIA / HT.**
   - FIA's DRYBIO is computed from the measured sizes, so p(D, H, A | latent) = p(D, H | latent) · p(A | D_obs, H_obs). Latent HT is used where HT is unmeasured.
   - The latent-size allometry is used only to impute.
   - Before this, fitting AGB on the smooth latent path (errors in variables) left a size-trending residual (−0.50 at 1–2 in → +0.12 above 10 in), even at the true sizes.
6. **The allometry starts from a global OLS on TRAIN measured records.**
   - Per-species intercepts start at the OLS residual medians, and the hinge weights start at ~0.
   - The constant start (a = 3.0 vs the OLS 4.41) had not converged within the dev budget.

Known caveat (not changed): at benchmark slots, the subplot competition sums still include neighbours in the 1–3 in band. Production would not see those trees, because they are below the tally limit. This is a small competition-scale shift, not a leak of the target tree's own size.
7. **The decisive benchmark protocol is interval censoring (declared before TEST).**
   - A hidden bench visit WAS tallied at the real 1-in microplot limit. The truth is therefore in [1, 3) in by construction (the D49 selection), but the original protocol told the model only "< 3 in".
   - A model calibrated for production phantoms, where "not tallied" truly means small or not yet established, is penalised there for information the benchmark withheld. In dev, VAL got WORSE the better the training likelihood fitted.
   - The decisive protocol therefore gives the model the information the data carry: a lower bound of 1 in on hidden visits (a near-step logsigmoid term in the missingness likelihood). Production phantoms have no such bound.
   - The original "< 3 in only" protocol is scored in the SAME single TEST run and reported alongside. The bars are unchanged.
8. **Supervised pseudo-censored term (TRAIN plots only).**
   - The benchmark's exact construction rules are applied to the TRAIN split: 21,539 trees with 33,799 hidden visits.
   - Each step adds the IWAE bound of these trees plus the predictive log p(x_hidden | x_obs) ≈ log Σ_k w_k(x_obs) p(x_hidden | path_k). The posterior is inferred WITHOUT the hidden values, exactly as at test.
   - This is the encoder doing the supervised heavy lifting (user). Neither VAL nor TEST enters training.
   - **Dev result on VAL** (200k trees × 4 epochs, decisive protocol):
     - MAE log AGB 0.57 (the rule: 1.06);
     - overall bias −0.03; A3 1.005; P1 0 violations;
     - **A1 still fails:** +0.49 at 1–2 in, −0.16 at 2–3 in, softwood +0.27, group 2 −0.23;
     - **A2 still fails:** 0.71 at 1–2 in.
   - The per-TRUE-size-class bias is the regression-dilution signature: any imprecise but calibrated predictor binned by its truth shows it. This is noted for the user and is not a reason to change the bar.

**Final protocol run (fixed before training).**
- Full train split (seq r3), 6 epochs, cosine schedule, final epoch.
- K = 16, batch 1024.
- Pseudo batch 64 with λ = 4, which keeps the dev weight 0.25 and limits re-cycling of the 21.5k pseudo trees.
- Widths fitted on VAL (decisive protocol), then TEST scored once.

**D51 outcome (fresh r3 TEST scored once, 2026-10-30; /workspace/FIA/nimiwae_r8/d51/bench_report_test.json).** NOT ACCEPTED under the pre-registered bars, in either protocol.

Model: final epoch 5 of 6 on the full train split (1.28M trees); VAL width factors (1.666, 1.62). The TEST has 4,369 hidden visits on 3,272 subplot-visits.

**Decisive protocol (interval [1, 3) in):**

| criterion | result | verdict |
|---|---|---|
| A1 (bias, log AGB / log DIA) | overall −0.03 / −0.01; 1–2 in **+0.43 / +0.18**; 2–3 in **−0.13** / −0.04; softwood **+0.18**; hardwood groups −0.03 and −0.08 | fail |
| A2 (80 % coverage) | overall 0.80; 1–2 in **0.739**; 2–3 in 0.83 | fail |
| A3 (totals ratio) | 0.996 | pass |
| P1 (monotone) | 0 / 0 / 0 violations | pass |
| accuracy (MAE) | log AGB 0.51, log DIA 0.19 | |

**Original protocol ("< 3 in only"):**
- A1 fails: 1–2 in +0.23; 2–3 in −0.19; hardwoods −0.14 and −0.17; overall −0.13.
- A2 fails: 1–2 in 0.747.
- A3 0.90 passes (on the edge); P1 passes; MAE 0.75.

**Context only (not a yardstick):** the rule has MAE 1.04, bias +0.42 and totals 1.44 on the same TEST, so it fails A1 and A3 by wide margins.

**Reading the result.**
- Every remaining failure is in TRUE-size-class or group cells: small trees are over-predicted and large ones under-predicted. This is the regression-dilution signature of binning by the true value with a predictor that is unbiased overall but imprecise (log-DIA MAE 0.19 over back-casts of 5–20 yr).
- The bars stand as pre-registered.
- Whether a truth-binned bias bar is the right acceptance test for an imputer (versus calibration binned by the PREDICTION, plus totals) is a question for the user. It must not be changed after this result.

**Status.** Three test sets are now used (D49, D50, r3). By the pre-registered rule the production backfill is unchanged (the rule, bias +0.42 and totals 1.44 on record). The adoption decision is the user's: D51 is better than the rule on every measured criterion but does not pass the absolute bars. Any further candidate needs a clean held-out set, preferably a whole held-out state.

## D52 — NIMIWAE: information, model fixes and NESTED CV instead of a holdout (user, 2026-10-30; recorded before any nested-CV scoring)
**User.** "Either you are not pulling enough information for a tree from the plot information which makes you regress to a mean, or the model is not complex enough, or there are bugs. Also you can do nested cross val instead of on holdout."

**Diagnosis (VAL only).**
1. **Information ceiling.** A supervised gradient-boosting model (median loss) predicts log(DIA_hidden / DIA_debut) for the benchmark's hidden visits. It is trained on the TRAIN plots' pseudo-censored trees and scored on VAL by TRUE class:
   - tree-only features: MAE log DIA 0.157; true 1–2 in +0.216, 2–3 in −0.048;
   - + plot / stand / neighbour features: MAE 0.138; +0.158 / −0.038;
   - the same predictions binned by PREDICTION: −0.010 / +0.002 and +0.002 / −0.010;
   - the true log DIA sd within the true 1–2 in class is 0.198.
   - So **the truth-binned A1 cells measure regression dilution**. Even a supervised model with every feature cannot meet them (+0.16 log DIA ≈ +0.38 log AGB vs the ±0.10 bar).
   - Plot information is real signal: −12 % MAE.
2. **Bugs / design errors found and fixed:**
   - **(a) Information only the encoder saw could not move the posterior.** In an IWAE the encoder only proposes, and the weights return the posterior of the generative model. The first record's crown ratio / class and stand context are now conditioning covariates of the generative model (growth curve, modifier, age prior). The per-interval stand state is a modifier driver.
   - **(b) The encoder was blind to each slot's censoring bounds.** The tally limit had been removed from all covariates in D51. The encoder (inference) now sees each missing slot's upper bound and the interval-censoring flag / lower bound; the growth model still does not.
   - **(c) The learned DIA measurement sd (0.11 log) had absorbed curve misfit.** That made a tree's observed growth rate indistinguishable from noise: the error trended +0.21 across post-debut growth quintiles. It is now **FIXED at FIA precision**, sqrt(0.02² + (0.06 in / DIA)²). This removed the depth-dependent bias (3 visits back: −0.15 → −0.05).
3. **Model additions:**
   - prep: per visit, COND stand context (STDAGE, FLDAGE, BALIVE, FORTYPCD, STDSZCD, ALSTK, LIVE_CANOPY_CVR_PCT, STDORGCD) and leave-one-out neighbour log-DIA increments over the interval ending at the visit (subplot and plot; trees ≥ 3 in at both ends, so they are visible both in production and in the 3-in benchmark);
   - a bidirectional-GRU encoder;
   - an amortised per-interval growth-noise proposal q(log ε_t);
   - an AR(1) prior on log ε_t (growth persistence, ρ learned).
   - ε_t > 0, so the paths stay monotone by construction.
4. **Dev result on VAL** (200k trees × 4 epochs):
   - MAE log AGB 0.529 (D51 dev 0.57) and log DIA 0.183;
   - the supervised ceiling is 0.138 log DIA, so a gap remains (evaluation K = 100 / 400 / 1000 gives the same result: the gap is the model, not sampling).

**Nested-CV protocol (fixed now, scored once).**
- **Benchmark trees:** every plot's trees under the D49 benchmark rules (`nimiwae_train.pseudo_bench`; it reproduces the prep benchmark exactly on VAL: 4,334 trees, 6,746 hidden visits).
- **Outer folds:** crc32(plot_key | "ncv") % 5.
- **For each outer fold f:**
  - inner validation = the other folds' plots with crc32(plot_key | "ncv-in") % 10 == 0; width factors are fitted on their benchmark trees, and these plots are not trained on;
  - training = all remaining plots (slots + pseudo-censored trees), 400k sampled trees + all their pseudo-censored trees, 4 epochs, cosine schedule, final epoch, K = 16, batch 1024, pseudo batch 128, λ = 2;
  - scored = fold f's benchmark trees EXCEPT the dev-VAL plots, which shaped the design (38,168 hidden visits pooled vs 4,369 in the last holdout).
- The earlier test plots (D49 / D50 / r3) are included in the outer folds. Their results were seen, but no design choice was tuned on them.
- **Bars unchanged:** A1–A3 + P1 on the POOLED out-of-fold predictions; the per-fold spread is reported.
  - Decisive protocol: interval [1, 3) in (D51 amendment 7); the "< 3 in only" protocol is reported alongside.
  - A1 is truth-binned as pre-registered. The prediction-binned A1 is reported as a DIAGNOSTIC only and is not a pass criterion.

**D52 outcome (nested CV scored once, 2026-10-30; /workspace/FIA/nimiwae_r8/d52_ncv/ncv_report.json).** NOT ACCEPTED under the pre-registered bars.

Pooled out-of-fold, decisive interval protocol: 38,168 hidden visits on 28,388 subplot-visits. Inner-val width factors 1.63–1.76.

| criterion | result | verdict |
|---|---|---|
| A1 (bias, log AGB / log DIA) | overall +0.055 / +0.025; true 1–2 in **+0.56 / +0.22**; 2–3 in −0.06 / −0.01; softwood **+0.26**; groups 2 / 3 / 4 +0.09 / +0.03 / −0.01 | fail |
| A2 (80 % coverage) | overall 0.82; 1–2 in **0.71**; 2–3 in **0.865** | fail |
| A3 (totals ratio) | 1.072 (folds 1.05–1.09) | pass |
| P1 (monotone) | 0 / 0 / 0 violations | pass |
| accuracy (MAE) | log AGB 0.507 (folds 0.50–0.52), log DIA 0.180 | |

**"< 3 in only" protocol:** A1 / A2 fail; A3 0.966; MAE 1.10.

**Diagnostic — A1 binned by PREDICTION:** −0.16 / +0.10 log AGB (predicted 1–2 / 2–3 in). The supervised ceiling model is ~±0.01 on the same split, so NIMIWAE's predictions are noisier than the information justifies. Unlike the truth-binned cells, this part is a model deficit, not regression dilution.

The learned AR(1) persistence ρ ≈ 0.01–0.03, so the persistence prior was inert.

**Status.**
- The production backfill is unchanged by the pre-registered rule.
- On the same features, a direct supervised predictor is more accurate than the generative NIMIWAE (VAL: log DIA MAE 0.138 vs 0.18), and it is calibrated by prediction.
- The truth-binned A1 bar is unattainable for either.
- User decisions:
  1. the A1 bar definition (truth-binned vs prediction-binned calibration + totals);
  2. NIMIWAE vs a supervised (monotone-constrained) imputer vs the rule.

## D53 — NIMIWAE with an explicit existence state, no age, bidirectional transformers, pure (unsupervised) objective (user, 2026-10-30; recorded before any D53 code or training)
**User decisions.**
- "Don't depend on age at all… it's an estimated age."
- A Boolean **established / exists** flag per tree per visit. It flips once (0 up to some visit, 1 afterwards). Every tree that ever exists on the subplot gets it at **every** subplot visit, and the flag gates whether a non-zero reading is possible.
- A **bidirectional** transformer ("not a simulation, data completion").
- **No Chapman–Richards constraint for now**: a CR distillation can come later for robustness.
- **No supervised imputation term**: pure NIMIWAE.
- Validation on microplot lineages is legitimate, because "the dynamics are separate from the plot design".

**Slot frame (prep).**
- Every clean visit of a tree's subplot (curation `clean_subplot_years`) up to the tree's last real record.
- The rule's phantom rows are dropped, so which visits are missing no longer depends on the rule.
- slot_kind:
  - `real` (tallied);
  - `pre` (before the first real record: existence unknown);
  - `gap` (inside the record without a row: exists, size missing).
- AL: 919,239 slots = 576,536 real + 342,637 pre + 66 gap. The rule had 212,936 phantoms.
- Per slot:
  - a **sampled** flag (forested subplot / microplot condition at the visit; 4.4 % of pre slots are unsampled and carry no censoring information);
  - competition, the condition, neighbours (trees ≥ 5 in at both ends, visible under either benchmark limit), climate.
- Per tree: the first record's RECONCILECD (1 ingrowth: below the limit at the previous visit; 3 **missed live**: existed and was at or above the limit, i.e. a crew miss, not censoring).
- No age fields and no STDAGE / FLDAGE (estimated stand ages) are used.

**Model.**
- **Latents:** per-tree z with a prior conditioned on static covariates (species, ecoregion, site, climate normals, forest type, planted), plus an existence **flip index τ** (the first slot at which the tree exists; τ = 0: before the first visit).
  - E_t = 1[t ≥ τ], so exactly one flip.
  - τ is summed out **exactly** over its ≤ 14 positions.
  - τ is constrained to be ≤ the first real slot (one slot earlier for a missed-live tree).
- **Decoder:** a transformer over the slots on (z, always-known covariates, elapsed-time encoding) only. It never sees the tree's own measurements (no identity leak). It outputs:
  - a discrete-time hazard for τ;
  - **non-negative (softplus) increments** of DIA and HT, cumulated from τ, with size 0 before it, so the paths are monotone by construction;
  - crown ratio and crown class, reconstructed, so they constrain z.
  - AGB follows from the allometry on the measured sizes (D51 amendment 5).
- **Encoder:** a bidirectional transformer over all slots. Inputs: the masked measurements, the masks, slot kind, the sampled flag, the tally limit, the lower bound where known, the known existence, RECONCILECD, the covariates and the time encoding. Output: q(z).
- **Observation model:**
  - DIA: fixed FIA measurement sd (D52) + a learned discrepancy sd, which is monitored, as it must not absorb growth signal;
  - HT: learned sd;
  - crown: Gaussian (CR) and categorical (CCLCD).
- **Missingness (MNAR), per slot:**
  - real: E = 1 and P(tallied | D) = (1 − ε) σ(κ(log D − log limit));
  - unrecorded and sampled: E = 0 (no reading), or E = 1 and below the limit or missed;
  - missed-live previous slot: E = 1 and D ≥ limit, missed;
  - unsampled: no missingness information.
- **Objective:** the IWAE bound only (no supervised term).

**Outputs.**
- Per slot: P(E_t); the posterior median of the unconditional DIA / HT / AGB, which is 0 when the tree does not exist (pointwise quantiles of 0-then-increasing paths are monotone); the linear-scale mean AGB (the expected value for totals); an 80 % interval.
- Sampled realisations are available for cohort records.

**Benchmark and validation (nested CV, the D52 folds and rules; dev-VAL plots never scored).**
- Microplot lineages, pseudo-censored.
- **Decisive: pseudo-limit 5 in.** This is the production case: a tree outside the microplot is unseen below 5 in.
  - Benchmark trees: microplot debut < 5 in, ≥ 3 real visits, a visit < 5 in and a later one ≥ 5 in.
  - Hidden: real visits before the first ≥ 5 in, interval [1, 5) in, E = 1 known.
  - The tree's pre slots are treated as unrecorded under the 5-in limit with existence unknown.
- **Alongside:** the 3-in benchmark (continuity with D49–D52) and the "< limit only" protocol (E unknown at hidden visits).
- **Existence diagnostic (not a bar):** P(E) at hidden visits under the "< limit only" protocol, where the truth is E = 1. FIA records no absences, so existence can only be checked one-sidedly.
- **Bars unchanged:** A1–A3 + P1 on sizes. A1 is truth-binned; the prediction-binned version is a diagnostic only.

**D53 dev (VAL only, 200k train trees × 4 epochs, pure IWAE).**
- **3 in / interval:** MAE log AGB 0.547, log DIA 0.196. This matches the semi-supervised D52 (0.529 / 0.183) without any supervised term.
- **5 in / interval (decisive):**
  - MAE 0.529 / 0.184;
  - A1: overall +0.12; true 1–2 in +1.27, 2–3 in +0.54, 3–4 in +0.19, 4–5 in 0.00; softwood +0.21;
  - A2 per class 0.60 / 0.67 / 0.76 / 0.90;
  - A3 1.156; P1 pass.
- **Existence diagnostic** ("< limit only", where the truth is E = 1): mean P(E) at hidden visits 0.93 (5 in) and 0.92 (3 in).
- Learned DIA discrepancy sd 0.027, far below D52's absorbed 0.11; the field-miss rate is 0.009.
- For the 5-in benchmark, A1 / A2 use 1-in true-size classes (1–2 … 4–5 in), as the natural extension of D49's 1-in classes; this is fixed before the nested CV.
- The design is frozen as-is for the nested CV:
  - folds and inner validation as in D52;
  - 400k sampled training trees per fold, 4 epochs, K = 16, batch 512, one-cycle cosine schedule;
  - the final epoch is the model;
  - widths are fitted on the inner validation (decisive config).

**D53 outcome (nested CV scored once, 2026-10-30; /workspace/FIA/nimiwae_r8/d53_ncv/ncv_report.json).** NOT ACCEPTED: A1 / A2 fail only in their small TRUE-size classes.

Decisive configuration: 5 in / interval, 33,160 hidden visits, inner-val widths 1.5–2.0.

| criterion | result | verdict |
|---|---|---|
| A1 (bias, log AGB) | overall +0.04; species groups +0.02 / +0.09 / +0.07 / +0.03 (softwood now passes); true 1–2 in **+1.01**, 2–3 in **+0.31**, 3–4 in +0.08, 4–5 in −0.04 | fail |
| A2 (80 % coverage) | overall 0.81; 1–2 in **0.61**, 2–3 in **0.73**, 3–4 in 0.79, 4–5 in **0.88** | fail |
| A3 (totals ratio) | **1.079** | pass |
| P1 (monotone) | 0 violations | pass |
| accuracy (MAE) | log AGB **0.468** (folds 0.46–0.48; the best so far: D52 0.507), log DIA 0.171 | |

- **Diagnostic, by prediction:** −0.42 / −0.07 / +0.02 / +0.05 for predicted 1–2 / 2–3 / 3–4 / 4–5 in.
- **Existence diagnostic** ("< limit only", truth E = 1): mean P(E) 0.953 (5 in), 0.941 (3 in).
- **Alongside:**
  - 5 in / lt: MAE 0.785, A3 1.025;
  - 3 in / interval: MAE 0.498, A3 1.152;
  - 3 in / lt: MAE 0.929, A3 1.033.

**Next (user, 2026-10-30): D54 existence semantics.**
- Existence means "qualifies, should have a record" (≥ 1 in), with one flip.
- TRUE (posited) from the debut through the last record, gaps included (measurements missing, imputed, no cutoff penalty).
- **Observed FALSE** before the debut for microplot trees with a clean history (RECONCILECD 1, sampled visits); gated, not set to 0.
- Unknown otherwise: subplot trees, RECONCILECD 8 / blank, unsampled visits.
- RECONCILECD 3: TRUE at the previous visit.
- The cutoff is one likelihood term, not the heuristic. Existence becomes scoreable on hidden clean microplot lineages.

## D54 — NIMIWAE lineage completion: existence start AND end, tree fate, future records (user, 2026-10-30; recorded before any D54 code or training)
**User decisions.**
- Complete every tree's lineage over all plot visits that measured something: establishment, size while alive, fate. This is **completion within measured visits, not prediction**; projection is left to process models (Biomass Succession, PnET, HBAD ≥ 3).
- Existence = "qualifies, should have a record" (≥ 1 in), one contiguous interval.
- RECONCILECD 3 / 6 / 7 → missed (TRUE at the previous visit).
- AGENTCD 80 → cut.
- Soft existence evidence, but it must not override existence.
- Per-tree first.
- Sapling totals use the exact split below, not raw expansion.
- Use DReG gradients (Tucker et al. 2018, arXiv 1810.04152).

**Frame.**
- **Counted plot visits:** at least one subplot sampled (forest subplot condition). Plot visits with none are dropped.
- **Subplot span:** its first to last sampled visit. Unsampled visits inside the span are slots (completed); visits outside it are not in the frame.
- **Tree lineage:** every counted visit in its subplot's span, before the debut, during the record and after it.
- **Tree's spot sampled at a visit:** the condition of the nearest real record (CONDID) is forest at that visit; a microplot tree's FALSE evidence needs a fully forested microplot.

**Existence evidence** (soft where marked, with error rate ρ ≤ 0.05 learned and capped):

| slot | evidence |
|---|---|
| debut → last record (gaps included) | TRUE, hard |
| before the debut, microplot tree (code 1 / 2), fully forested microplot | FALSE, soft |
| previous visit of codes 3 / 6 / 7 | TRUE, soft; earlier visits inferred |
| other pre-debut slots | inferred |
| recorded death / cut / move-out (terminal_fate harvest_explicit (incl. AGENTCD 80), harvest_inferred, disappeared_inferred_removal → cut; dead_natural, dead_disturbance → death; censored_moved → end, no cause) | FALSE from that visit on, hard; cause observed |
| censored_shrank | TRUE afterwards, sizes missing (absence uninformative) |
| censored_procedural(_unrecorded) | inferred afterwards, absence uninformative |
| diverted_landuse, censored_nonsampled | the tree's spot is unsampled afterwards (completed only if sandwiched) |
| alive_censored with later sampled visits | inferred; a missing record at a sampled visit is informative (below limit, missed, or gone) |

**Model** (the nimiwae53 structure, extended):
- **Latents:** z (conditional prior on statics: species (curated resolved), ecoregion, site, normals, forest type, planted; no age) and discrete (start s, end e, cause f ∈ {death, cut}), all summed out exactly. E_t = 1[s ≤ t < e].
- **Decoder:** a bidirectional transformer on (z, always-known context) with these heads:
  - an establishment hazard;
  - competing per-interval end hazards (survive / die / cut);
  - softplus DIA / HT increments (DIA = 1 in + cumulative from s; nothing outside [s, e));
  - crown ratio and crown class.
- **Context inputs:** dropped are BALIVE, ALSTK and STDSZCD (they include the tree itself, a benchmark-only existence cue). Competition is leave-one-out from the records. All TRTCD (10 / 20 / 30 / 40 / 50) and DSTRBCD (10–90) groups are multi-hot drivers.
- **Likelihood:** as D53 (fixed FIA DIA error + monitored discrepancy; tally-limit / crew-miss missingness), plus the existence and cause evidence above.
- **Training:** IWAE with **DReG** encoder gradients (decoder / prior: standard), K = 32; pure objective (no supervised term).

**Outputs.**
- Sampled lineages (the cohort product).
- Per slot: P(exists), P(gone by death), P(gone by cut), and size given existence.
- **Sapling totals per visit:** saplings that reach ≥ 5 in later in the lineage are enumerated over the whole subplot (each at the subplot expansion); all other saplings come from the microplot sample only (microplot expansion). No double count.

**Evaluation (nested CV: D52 folds and inner validation; dev-VAL plots never scored).**
- **(i) Sizes, decisive:** clean microplot lineages pseudo-censored at 5 in, interval protocol; A1–A3 + P1 unchanged (1-in true classes; prediction-binned diagnostic).
- **(ii) Establishment:** the same lineages under the "< limit only" protocol, with the pre-debut FALSE labels hidden. Score P(exists) at the hidden slots (truth TRUE at hidden real visits, FALSE before the debut).
  - Bar E1: reliability within ±0.05 in every probability decile with n ≥ 200.
  - Brier reported.
- **(iii) Fate:** recorded ends turned into unknown stops (the death / cut record and its codes hidden).
  - Bar E2: P(exists) reliability within ±0.05 per decile at the hidden end visit and after.
  - Bar E3: P(cut | gone) reliability within ±0.05 per decile.
- **(iv) Future records:** the final live record of continuing trees with ≥ 3 real records hidden.
  - Bar E4: P(exists) reliability within ±0.05 per decile.
  - Sizes: A1 (overall + major group) and A2 overall within the bars, A3 totals 0.9–1.1.
- **Benchmark-leak guards:**
  - converted lineages get the codes a subplot tree would show;
  - hidden ends drop their RECONCILECD / fate fields;
  - stand fields exclude the tree itself.

**D54 amendment 1 (2026-10-30; before any D54 code or training): one mixed censored-end benchmark.**
- **The flaw.** Benchmarks (iii) and (iv) were specified as separate subsets. Calibration of P(exists) on a subset whose truth is all "gone" (or all "alive") cannot be assessed: a per-decile reliability bar there only rewards predicting 0 (or 1).
- **What production looks like.** Production's unknown ends are mainly procedural / non-sampled censoring (absence uninformative).
- **The merged benchmark.** For every lineage on a scored plot with ≥ 2 visible real records before visit j, and a known state at j:
  - j = the recorded death / cut visit (truth gone, cause known), or
  - j = the last real visit of a tree alive there with ≥ 3 real records (truth alive, size known).
- **How it is censored.** Hide everything from j on, procedural-style (absence uninformative, codes and fate hidden), and score slot j:
  - **E2:** P(exists) reliability within ±0.05 per decile (n ≥ 200) on the merged set;
  - **E3:** P(cut | gone) reliability among truly gone;
  - **E4 (sizes):** A1 overall + major group, A2 overall, A3 among truly alive.
- (ii) establishment is already mixed (hidden real visits TRUE, clean pre-debut FALSE) and keeps bar E1.

**D54 amendment 2 (2026-10-30; VAL smoke tests only, before any D54 dev or nested-CV run): every at-risk interval is an instance.**
- **The flaw.** Amendment 1 took one interval per tree: the death interval for gone trees, the last for survivors. That over-represents deaths relative to the per-interval rate (43 % gone on VAL), so a calibrated model would fail E2 by construction.
- **The fix.** Every at-risk interval (j − 1, j] with a known outcome is a separate instance: a real record at j, or a definitive death / cut at j, with ≥ 2 visible real records before j. Each instance is the lineage truncated after j and censored procedural-style at j. The benchmark's gone share then equals the population's per-interval rate. E2 / E3 / E4 are unchanged.
- **Also fixed before any run (a model bug found in smoke testing).** The end hazards now count every interval the tree was at risk, from its start s, during its record too. Before, they applied only after the last record, which conditioned survival away and trained the hazard almost only on trees that ended (smoke VAL: P(exists) 0.20 for both alive and gone).

**D54 amendment 3 (user, 2026-10-30; after the VAL dev check, before any nested-CV scoring): no biomass; implementation bug fixes.**
- **User.** "You can forgo biomass as a tree input and output. I am not interested in having the model be strained by fitted allometry."
  - The learned allometry and every AGB input, output and loss are removed.
  - **Bars re-expressed without biomass:**
    - A1: |median error of log DIA| ≤ 0.10, overall, per true 1-in class and per major group (n ≥ 200);
    - A2: 80 % predictive intervals of log DIA (including the FIA measurement error) cover 0.75–0.85, overall and per class;
    - A3: median ratio of predicted to true **basal area** (0.005454 · DIA², exact) per subplot-visit in 0.9–1.1;
    - P1 unchanged;
    - E4: the same A1 (overall + major group) / A2 overall / A3 on the censored-end benchmark's alive instances.
  - E1–E3 are unchanged.
- **Bug (confirmed on VAL).** The tally step was centred exactly on the limit, giving a tree measured at the limit a 50 % tally probability; the posterior DIA at 1.0–1.1 in microplot debuts was +7.8 % above the measurement. Fixed: P(tallied | DIA) = (1 − ε) σ(κ (log DIA − log(limit − 0.05 in))), κ = 40; the benchmark's 1-in lower bound likewise.
- **Design flaw.** Interval widths were fitted on pre-debut sizes and reused for future records (E4 coverage 0.94). Fixed: width factors per slot type (before the debut / after the last record), each fitted on the inner validation's matching benchmark.
- **Minor.** Moved-out trees (an end without a cause) are excluded from the cause hazards' likelihood (their end is marginalised over survive-to-move); previously either cause was allowed.
- **Consistency checks passed on the dev model:**
  - P(E) = 1 at real records;
  - after the last record, P(E) + P(died) + P(cut) = 1;
  - P(E) = 0 at recorded ends, with the cause respected;
  - clean FALSE slots have mean P(E) 0.012;
  - P(E) is monotone up to the debut.

**D54 amendment 4 (2026-10-30; verification before the nested CV).**
- **The verifier.** `nimiwae54_verify.py` checks the pipeline against independent re-computations:
  - the frame vs the curated DB;
  - the tensor rules per row;
  - the exact (s, e, f) sum and posterior by float64 brute force;
  - DReG gradient routing;
  - the benchmark leak tests;
  - the nested-CV fold logic.
- **Result:** 22 / 22 pass after three fixes.
  1. **Log-space likelihood.** The tally / cutoff / interval terms clamped probabilities at 1e-12 before the log. That truncated the penalty for grossly inconsistent paths (−27.6 instead of −36.8 on one tree) and zeroed their gradient. They are now computed with log-sigmoid / log1p (exact, differentiable).
  2. **End detection.** The end slot is now the first slot ON OR AFTER the dead-record (or move) date. A death recorded at a visit outside the frame (an unsampled subplot visit) previously never ended the lineage: 1 slot in 13,859 in the sample.
  3. **Sampled flag at hidden records.** Hidden benchmark records took sampled = 1 by construction; they now take it from the condition like any other slot. This removes a structural asymmetry between alive and gone instances in the censored-end benchmark.
- Dev run 2 started before these fixes, so a dev run 3 follows.

**D54 amendment 5 (user, 2026-10-31; before any nested-CV run): species, species revisions, damage.**
- **User.**
  1. "Why not species id too?"
  2. "A tree species might change from visit to visit (as the crew better differentiate the tree species)."
  3. "Tree damage might explain why a tree's growth is stunted."
- **Species.** A species embedding on the curated resolved SPCD (GA: 175 codes vs 28 groups), alongside the group embedding. Unseen species fall back to the group.
- **Species revisions.** 3.1 % of GA trees change observed species across visits. The curation resolves each tree to its LATEST identification, constant across its records, which is the right identity for completing earlier states. A per-tree "species revised" flag (curated spcd_changed) is added. The per-visit observed species, the label noise the curation resolved, is not used.
- **Damage.**
  - **Sources:**
    - FIADB TREE.DAMAGE_AGENT_CD1–3 by tree CN, recorded from 2013 (≈ 75–80 % of 2013+ records; ≈ 14–16 % damaged). Grouped by first digit: insect, disease, fire, animal, abiotic, competition, human, multiple, other / structural.
    - Broken top (ACTUALHT < HT, all years, ≈ 2 %).
    - Cull class (TREECLCD 2 / 3 / 4, all years).
  - **How they enter the model:**
    - They exist only where the tree was tallied, so they are **reconstructed observations** at visible real records (masked elsewhere, like DIA), not per-slot decoder inputs. Feeding them to the decoder would make the record pattern a cause of the sizes.
    - Per-tree summaries computed from visible records only (any damage by group, ever broken, ever cull, species revised) enter the static covariates of the prior and the decoder.
  - **Masking and verification:** the damage inputs are masked at every hidden benchmark record; verifier checks B5 and F6 added.
- **Data.** The prep gains `--fiadb`, writing to nimiwae_r8/d54b. Dev run 3 (on d54, without these) is the baseline.

**D54 amendment 6 (2026-10-31; dev, before any nested-CV run): start-interval fraction.**
- **The bias.** DIA at a tree's first existing visit was 1 in + the FULL interval's increment. The tree crossed 1 in somewhere inside that interval, so this overstated its size there. To match an observed debut size, the posterior then shifted the start later, which is the systematic under-prediction of existence in the 1–2 visits before the debut (E1 failing in dev runs 1–3: predicted 0.02 → observed 0.38–0.40).
- **The fix.** A decoder head gives φ_t ∈ (0, 1), the fraction of the interval ending at t that elapsed after crossing 1 in: D[s, t] = 1 in + φ_s δD_s + Σ_{s<u≤t} δD_u (and HT likewise). The brute-force verifier is updated to the same formula.
- **Next.** Dev run 4 (on d54b) combines amendments 5 and 6. Dev run 3 (d54, neither) is the baseline: sizes MAE 0.176, E1 fails, E2 / E3 close, E4 passes.

**D54 amendment 7 (user, 2026-10-31): imputations consistent with the measurements.**
- **User.** Imputed DIA / HT should not exceed later observed measurements ("increments only, unless damage").
- **Before.** The latent paths were monotone, but measurements were matched softly (DIA within the FIA error, HT within the learned error), so an imputed value could sit above a later measurement or below an earlier one. Only the unconditional DIA used for P1 was capped, and only at the first record.
- **Now.** Every imputed slot is bounded by the tree's own measurements: the largest at or before it, the smallest at or after it (running max / min, so monotonicity is preserved). This applies to DIA and HT in all outputs (and to basal area through DIA). Observed slots keep their measured value.
- **Recorded decreases.** Where a tree's own records decrease (measurement error, or damage such as bark loss), the bounds cross and the slot is clamped between them, so the recorded decrease is kept and imputations never invent one.
- **Height.** FIA's HT is total height (a broken top is recorded in ACTUALHT), so it should never decrease.
- **Verifier.** I3 (bounds respected, observed values unchanged) and I4 (no decrease across existing slots).
- **Amendment 7, details after verification.**
  - Per-slot "size given existence" medians can dip as the mix of existing samples changes, so the bounded series also takes a running maximum. This stays within the (non-decreasing) upper bound, and observed values are restored afterwards.
  - Interval endpoints shift with the point.
  - Basal area is rescaled by the same adjustment.
  - Verifier I1–I4: 7 / 7 checks in the gap set pass.
  - Dev run 4 was started before this change, so its scoring does not include the bounds; the nested CV will.

**D54 amendment 8 (2026-10-31; semantic audit before the nested CV and the diagram update).**
1. **Sampled lineages, the cohort product, were promised but not implemented.** Added `sample_lineages`: each draw picks one (z, start, end, cause) from the posterior and takes that path, bounded by the tree's own measurements (monotone paths stay monotone). It is gated by existence, observed values are kept, and it has NaN outside the tree's sampled span.
2. **Completion span per tree.** Leading / trailing slots where the tree's spot was not sampled (e.g. land-use diversion, afforestation) are not completed; only sandwiched unsampled slots are. The `in_span` output flag.
3. **"Damage ever recorded" in the per-tree summaries.** DAMAGE_AGENT_CD exists only from 2013, so a summary of 0 was ambiguous between "no damage" and "not recorded".
4. **The P1 internal size takes only the upper bound.** It is never above a later record; a lower bound would wrongly lift post-death zeros.
5. **Size given existence is undefined (NaN) where no posterior sample has the tree existing.** Before, a placeholder median and a random interval were reported there. The scoring and width fitting skip undefined slots.
6. **Not implemented.** The sapling-total split rule for stand totals is a production aggregation step, outside the model; it remains planned.
- **Verifier:** checks I0 and J1–J3 added; the full verifier passes 24 / 24 core and 13 / 13 gap checks.

**D54 amendment 9 (user, 2026-10-31): plot design from the data, no hard-coded TPA; stand-total split implemented.**
- **User.** "Don't forget about macroplots and other plot design TPA. Be careful not to rely on hard-coded TPA."
- **Data (8 states).** DESIGNCD 1 only; two TPA_UNADJ classes, 74.965 (DIA 1.0–4.9) and 6.018 (≥ 5.0); no MACRO_BREAKPOINT_DIA anywhere. The code is nevertheless design-general.
- **Tally levels from the data.**
  - Per (DESIGNCD, TPA_UNADJ class), the minimum DIA tallied is that level's threshold. Levels are ordered by TPA: largest TPA = smallest plot (microplot, then subplot, then macroplot).
  - Per tree: thr_in = its debut record's level threshold; thr_micro / thr_subp = the design's smallest / second level.
  - Replaced, all derived from these: the prep's "microplot if debut TPA > 50" rule; the model's 1 / 5 in limits (through growth → the smallest level); the neighbour threshold (thr_subp); the size benchmark's pseudo-limit and lower bound (thr_subp / thr_micro per tree); the sapling / tree reporting split (thr_subp).
  - For DESIGNCD 1 these reproduce exactly 1.0 / 5.0 in, so results are unchanged; the data move to nimiwae_r8/d54c.
- **Stand-total split (implemented: `expansion`, `stand_totals`).**
  - A tree's expansion at every visit where it exists = the TPA_UNADJ of its record on the LARGEST nested plot it was ever tallied on, i.e. its smallest observed TPA_UNADJ.
  - Because FIA plots are nested, trees reaching a larger plot's tally level are enumerated over that whole plot (observed or completed), and the rest are represented by the smaller plot they stand on. For DESIGNCD 1:
    - microplot saplings that later reach 5 in → 6.018 at every visit;
    - other microplot saplings → 74.965;
    - subplot trees → 6.018.
  - A macroplot design would give its breakpoint trees the macroplot TPA in the same way.
  - Totals of TPA and basal area per visit are computed over posterior lineage draws (mean, 10 / 90 %), with saplings and trees separate and nothing outside a tree's sampled span.
- **Verifier.** B2 / B6 (levels from the data, consistent with every record), F3 (benchmark limit = the design's subplot level), K1–K3 (expansion rule; single-level trees keep their own TPA; one expansion per tree; totals).

## D55 — Size-defined existence, MAR on measurements (MIWAE), flexible decoder (user, 2026-10-31; recorded before any D55 code)
**Diagnosis (D54 dev runs 3–4).** Establishment calibration E1 fails: predicted 0.02 → observed 0.37–0.40, unchanged with 1,000 importance samples (so it is the model, not inference). The separate start hazard was coupled to size only through "DIA ≥ 1 in from the start". The MNAR mask term rewarded explaining "not tallied" by distorting the unobserved path (a late start plus a burst in one interval), and the flexible decoder made such a burst cheap.

**User.** "MNAR provides freedom for the missing values to be as different as they want from observed … MAR would restrain the model a bit (no mask), so that the same growth model for the observed applies for the missing." Agreed: size-defined existence.

**Model.**
- **Existence from size.** E_t = 1[latent DIA_t ≥ 1 in] and t < e (end). The latent path starts at a latent initial size, which may be below 1 in (unobservable), plus non-negative increments: monotone, so exactly one appearance.
- The start hazard, the start-interval fraction φ and the start enumeration are removed. Only the end e and cause f are enumerated. The tree is at risk from its first existing slot.
- **MAR.** No missingness-mask likelihood: no tally-cutoff, crew-miss or interval term. Missing values follow the same generative growth model as observed ones.
- **Design information as an OBSERVED existence variable**, scored against E_t:
  - clean microplot pre-debut FALSE (soft);
  - missed (codes 3 / 6 / 7) TRUE (soft);
  - debut through the last record TRUE (hard);
  - recorded death / cut / move FALSE from then on (hard) plus the cause;
  - hidden benchmark visits that were tallied TRUE (interval protocol).
  - The existence variable's own missingness depends on location (microplot or not), not on existence: MAR under the design-independence assumption.
- **Size-existence coupling.** E_t uses a soft step σ(κ(log D_t − log(1 in − 0.05 in))), κ = 40, inside the existence evidence.
- **Decoder kept flexible** (per-slot increments from z + context). A structural growth constraint (per-tree vigour + shared responses) is added only if the dev check still shows bursts in unobserved intervals.
- **Unchanged:** species, damage, crown reconstruction; the fixed DIA measurement error; DReG; the outputs (bounds, monotone, undefined where no sample exists, completion span, sampled lineages, stand totals); the benchmarks and bars of D54 with amendments 1–3, 9.
- **Name.** MIWAE on measurements (NIMIWAE with the missingness model removed).

**D55 amendment 1 (user, 2026-10-31; before any D55 training): compare censoring and growth structure, 2 × 2.**
- **Review of the MAR argument.**
  - For NIMIWAE with a LEARNED mask network, MAR restrains the freedom to explain the mask by distorting missing values.
  - Ours is FIA's deterministic design rule (only the crew-miss rate ε is learned), and it carries true information: a subplot tree first seen at 5.3 in was under 5 in at the previous visit. Pure MAR would only know "≤ 5.3".
  - The burst came from the separate start hazard (now removed), not from the mask.
  - The user asked to build both and compare.
- **Factor A, censoring:**
  - **known**: the design rule as an observed inequality on the same path, with no learned missingness parameter (ε removed; missed tallies are already flagged by RECONCILECD 3 / 6 / 7). It applies only where it adds information beyond the existence labels:
    - slots whose tally limit is above the existence threshold (subplot-level trees before the debut: D < limit if the tree exists);
    - missed slots (D ≥ limit);
    - the benchmark interval.
    - Microplot-level slots keep their SOFT FALSE label (not a hard inequality), as the user required.
  - **mar**: existence labels only.
- **Factor B, growth:**
  - **flex**: per-slot increments from the decoder on (z, context);
  - **struct**: δ_t = Δt · exp(v_tree(z) + g(size_{t−1}, species) + c(context_t)). Per-tree vigour plus SHARED size and context responses, so no tree-specific per-interval freedom; the initial size comes from (z, statics).
- **Variants:** V1 known + flex, V2 mar + flex, V3 known + struct, V4 mar + struct. All use size-defined existence and everything else of D54 (amendments 1–9).
- **Dev comparison (VAL only).** Each variant: 150k TRAIN trees, 4 epochs, K = 32, DReG; widths fitted on VAL; scored on the D54 VAL benchmarks.
- **Selection rule (fixed now):**
  1. the most bars passed among A1, A2, A3, P1, E1, E2, E3, E4;
  2. ties → the lowest sum of ratios to the best variant for E1 Brier, E2 Brier, E3 Brier, size MAE (log DIA) and E4 MAE (log DIA).
- The selected variant goes to the nested CV; the comparison table is recorded here first.

**D55 amendment 2 (2026-10-31; semantic audit before any D55 result was read; the first 2 × 2 launch was stopped at ~30 min and discarded).**
- **The audit.** The verifier checked the likelihood against a brute force, but the brute force took the missingness modes from the same `build`, so a wrong mode could not show. Three mode rules did not match the D54 case table (user):
  1. RECONCILECD 8 / 9 entries: the pre-debut visits carry no information, but they were 'cutoff' (an informative "below the limit"). Now 'ignore'.
  2. RECONCILECD 3 / 6 / 7 entries: only the visit before the debut is 'missed' (D ≥ limit); the earlier visits were 'cutoff', but the tree may have been missed there too (inferred back to the first visit). Now 'ignore'.
  3. Known censoring: a sampled, unrecorded visit AFTER the last record is an informative absence at every tally level. The `above_ex` restriction (inequality only where the limit is above the existence threshold) had removed it at microplot-level slots. It now applies only to pre-debut slots; post-record slots always get the cutoff term.
- **Options:** (a) fix the three rules and restart the comparison; (b) let the run finish and fix later. Chosen (a): rules 1–3 change only the known arm, so finishing would compare against a mis-specified arm.
- **New check B7** (`nimiwae55_verify.py`): the mode of every unrecorded slot is recomputed from the written rules, independently of `build` (300 random plots: 0 mismatches). The brute force applies rule 3 itself. 43 / 43 checks pass on d54c, all four variants.
- The comparison design, bars and selection rule (amendment 1) are unchanged.

**D55 note 3 (2026-10-31, user discussion; no change to the running comparison).**
- **Relation to NIMIWAE / not-MIWAE (checked against Lim et al., arXiv 2101.07357, Eq. 8 and Web Appendix).** NIMIWAE: encoder 1 q(z | x_obs) with missing entries set to 0 (it does NOT see r); encoder 2 q(x_m | z, x_obs, r) is the only network that sees the mask; mask model p_φ(r | x_obs, x_m) learned. not-MIWAE: no encoder 2, x_m drawn from the decoder. Ours: missing sizes are the decoder's latent path D(z) (no encoder 2, not-MIWAE-like); the mask model is FIA's fixed design rule (user: deterministic given the measurement, nothing to learn); our z encoder sees r, so it is q(z | x_obs, r, c) — a valid proposal (the true posterior depends on r under MNAR), but not NIMIWAE's encoder 1.
- **Candidate amendment (decide after the 2 × 2; not applied).** The rule acts on the MEASURED DIA. Integrating the fixed FIA measurement error gives P(tallied | D) = Φ((log D − log limit) / σ_meas(D)) exactly; the κ = 40 logistic has sd ≈ 0.045 log units vs σ_meas ≈ 0.023 at 5 in (about 2× too soft). Options: (a) keep the logistic; (b) the exact probit (no sampler needed); (c) full NIMIWAE: per-slot process noise + encoder 2 with a proposal truncated to the rule's side. Recommendation: (b) for the selected variant if the known arm wins; (c) only as an extra variant if the user asks.

**D55 2 × 2 dev comparison (VAL, amendment-2 code; 150k TRAIN trees, 4 epochs, K = 32) — recorded as scored.**

| Variant | A1 | A2 | A3 | P1 | E1 | E2 | E3 | E4 | bars | E1 Brier | E2 Brier | E3 Brier | size MAE lD | E4 MAE lD | Σ ratio | ESS (K=32) |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| V1 known + flex | ✗ | ✗ | ✓ | ✓ | ✗ | ✗ | ✗ | ✓ | 3 | 0.1255 | 0.1523 | 0.0780 | 0.1981 | 0.0591 | 5.274 | 2.8 |
| V3 known + struct | ✗ | ✗ | ✗ | ✓ | ✗ | ✗ | ✗ | ✓ | 2 | 0.1440 | 0.1746 | 0.0615 | 0.2470 | 0.0602 | 5.566 | 1.8 |
| V2 mar + flex | ✗ | ✗ | ✗ | ✓ | ✗ | ✗ | ✗ | ✓ | 2 | 0.1461 | 0.1547 | 0.0769 | 0.2554 | 0.0587 | 5.721 | 2.8 |
| V4 mar + struct | ✗ | ✗ | ✗ | ✓ | ✗ | ✗ | ✗ | ✓ | 2 | 0.1577 | 0.1674 | 0.0624 | 0.3576 | 0.0611 | 6.216 | 1.8 |

The rule selects V1. The known arm beats MAR on sizes in both growth forms (MAE lD 0.198 vs 0.255; 0.247 vs 0.358; A3 BA ratio 1.09 vs 1.29 / 1.22 vs 1.53); structured growth is worse than flexible on sizes and E1/E2, better on E3.

**D55 amendment 3 (2026-10-31; from diagnosing the dev results above; before any nested CV): the censored-end benchmark keeps the full frame.**
- **Diagnosis (V1 dev model):**
  - E2 is miscalibrated equally on TRAIN plots (0.15 → 0.28, 0.35 → 0.61), so it is not overfitting.
  - The whole gap is in untreated intervals (VAL: predicted 0.76 vs observed 0.89 existing; treated 0.28 vs 0.30).
  - The prior-predictive hazard at the same training intervals is 0.116 on the FULL lineage vs 0.214 on the benchmark copy truncated after j (empirical end rate 0.115).
  - The D54 construction truncated each instance after j; the bidirectional decoder never sees a frame end there in training, and a censored tree in production keeps its subplot's later visits. The failure was the benchmark's distribution shift, not the hazard model.
- **Options:** (a) keep the truncated construction (it scores a situation that never occurs in production); (b) keep the full frame and hide the tree's own records, end evidence and codes from j on; (c) retrain with randomly truncated frames so the model is robust to both. **Chosen (b):** it is what a censored tree looks like in production. The bars are unchanged. It applies identically to all four variants.
- **Leak checks** (verifier B8 / B9, replacing D54 F2): no tree-own record, evidence or code at or after j; alive vs gone identical in every tree-own input at every slot ≥ j; frames extend equally (0.90 vs 0.90 slots after j). Context of later visits (other trees' BA / TPA, treatments, disturbances) is legitimately known, as in production. 45 / 45 checks pass.
- **Rescoring:** the four trained dev models are rescored on VAL (widths refitted, since the post-record widths come from this benchmark); the selection rule is re-applied to the rescored reports.
- **E1 (open, not a benchmark issue):** the latent early-size posterior is overconfident. At 3 / 4 slots before the first visible record, the share truly existing is 0.51 / 0.23 while mean P(exists) is 0.90 / 0.74. Medians are right (latent D 3.16 vs true 3.20 in at 2 slots back). K = 1000 and a 2–3× wider proposal leave it unchanged, so it is the model, not the importance sampling. Given z, the path is deterministic, so all spread in unobserved growth must come from z. Candidate (D56, after the rescore): per-interval process noise on growth with its own encoder (NIMIWAE's encoder 2), identifiable because the measurement error is fixed.

## D56 — Per-interval process noise on growth, with its own proposal (NIMIWAE encoder 2) (2026-10-31; recorded before any D56 code)
- **Problem (D55 am. 3, E1):** given z the latent size path is deterministic, so the uncertainty of unobserved growth comes only from z; the early-size posterior is overconfident (P(exists) 0.90 vs 0.51 truly existing 3 slots back; pre-debut width factors 2.3–2.6).
- **Change:** each interval's increment gets its own latent u_t ∈ R² (DIA, HT), prior N(0, I):
  - flex: δD_t = softplus(dec_t) · exp(σ_D u_t − σ_D² / 2); HT likewise;
  - struct: rate_t · exp(σ u_t − σ² / 2);
  - σ_D, σ_H learned scalars (init 0.3); the −σ²/2 keeps the mean multiplier at 1.
  - Monotonicity is kept (the multiplier is positive).
- **Proposal:** q(u_t | z, x_obs, r) per slot, from the z encoder's per-slot transformer outputs and z (NIMIWAE's encoder 2). Its parameters are encoder parameters: DReG with both q densities detached.
- **Identifiability:** the DIA measurement error is fixed at FIA precision, so the spread of consecutive measured increments around the z + context prediction identifies σ_D. The learned discrepancy σ_disc stays monitored.
- **Weights:** log w gains Σ_t v_t [log N(u_t; 0, I) − log q(u_t | ·)].
- **Unchanged:** existence from size, (e, f) enumeration, censoring arms, benchmarks (with am. 3), bars, outputs.
- **Dev comparison (pre-registered):** the D55 variant selected on the rescored reports (base) vs base + noise; 150k TRAIN trees, 4 epochs, K = 32; VAL only; the D55 am. 1 selection rule. Diagnostics reported alongside (not selection criteria): pre-debut width factors (closer to 1 is better calibrated), ESS, σ_D, σ_H, σ_disc. The selected model goes to the nested CV.
- **Verification before training:** a nimiwae56 verifier extending the D55 one (brute-force (e, f) sum given the sampled (z, u); u log densities; monotone paths; DReG surrogate with both q terms detached; noise-off limit reproduces D55).

**D55 rescore on the am.-3 benchmark (VAL; same trained models; widths refitted).**

| Variant | A1 | A2 | A3 | P1 | E1 | E2 | E3 | E4 | bars | E1 Brier | E2 Brier | E3 Brier | size MAE lD | E4 MAE lD | Σ ratio |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| V1 known + flex | ✗ | ✗ | ✓ | ✓ | ✗ | ✗ | ✗ | ✓ | 3 | 0.1255 | 0.1508 | 0.0774 | 0.1981 | 0.0587 | 5.258 |
| V3 known + struct | ✗ | ✗ | ✗ | ✓ | ✗ | ✗ | ✓ | ✓ | 3 | 0.1440 | 0.1720 | 0.0615 | 0.2470 | 0.0603 | 5.563 |
| V4 mar + struct | ✗ | ✗ | ✗ | ✓ | ✗ | ✗ | ✓ | ✓ | 3 | 0.1577 | 0.1700 | 0.0625 | 0.3576 | 0.0613 | 6.250 |
| V2 mar + flex | ✗ | ✗ | ✗ | ✓ | ✗ | ✗ | ✗ | ✓ | 2 | 0.1461 | 0.1511 | 0.0765 | 0.2554 | 0.0587 | 5.701 |

The rule still selects **V1** (tie at 3 bars with V3, V4; lowest Σ ratio). E2 barely moved (0.152 → 0.151), so the truncation was not the whole cause.

**D55 amendment 4 (2026-10-31; bug: survivorship leak into the generative side; found diagnosing E2).**
- **Finding:** on the full-frame benchmark the prior-predictive hazard is still 0.211 vs 0.116 on the original lineages. Of all decoder / prior inputs only the per-tree summaries differ (43 % of instances). These are species revised, damage / broken / cull ever recorded, and damage-recorded-ever.
- They are functions of the tree's OWN record sequence, so they encode its survival: "damage ever recorded" ≈ "tallied alive at a 2013+ visit"; a species revision needs repeated visits.
- They entered the prior p(z | statics) and the decoder's tree token, violating the design rule that the generative side never sees the tree's own records. In production a censored tree's summaries miss its unobserved future, so the leak biases real completions too, not only the benchmark.
- **Options:** (a) drop the summaries everywhere; (b) keep them in the encoder only (a proposal may use any information) and remove them from the prior and decoder; (c) make them causal per-slot covariates ("recorded so far"), but those still depend on the tree's own observation pattern. **Chosen (b).**
- **Check B10** (both verifiers): the prior / decoder inputs (statics token, context, padding) are identical for a censored-end instance and its original lineage (Δ = 0 over 11,567 instances; the encoder token differs, up to 0.47, as allowed). D55 46 / 46, D56 54 / 54.
- **Consequence:** the trained D55 models are invalid (leaky); the D56 comparison retrains both arms under am. 4: base = V1 (known + flex, selected in both D55 scorings; the leak is common to all four variants, so the D55 2 × 2 is not rerun) vs V1 + noise.

**D56 dev comparison (VAL; am. 3 + am. 4 code; both arms retrained; 150k TRAIN trees, 4 epochs, K = 32).**

| Arm | A1 | A2 | A3 | P1 | E1 | E2 | E3 | E4 | bars | E1 Brier | E2 Brier | E3 Brier | size MAE lD | E4 MAE lD | Σ ratio | ESS |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| base (V1, no noise) | ✗ | ✗ | ✓ | ✓ | ✗ | ✗ | ✗ | ✓ | 3 | 0.1130 | 0.1136 | 0.0764 | 0.1911 | 0.0582 | 5.144 | 2.3 |
| + noise | ✗ | ✗ | ✓ | ✓ | ✗ | ✗ | ✗ | ✓ | 3 | 0.1308 | 0.1097 | 0.0689 | 0.2031 | 0.0617 | 5.280 | 2.7 |

- **Selected: base** (tie at 3 bars; lower Σ ratio).
- **Am. 4 effect:** E2 Brier 0.151 → 0.114. Deciles are now mildly under-predicting ends (0.15 / 0.04 … 0.65 / 0.54), still outside ±0.05.
- **Noise diagnostics:** σ_D 0.32, σ_H 0.25. Posterior E[u²] on bracketed training intervals is ≈ 1 in every size class (1.19 under 2 in, 0.90–0.94 over 5 in), so the noise is calibrated and size-dependent noise would not help. Pre-debut width factors 2.18 / 2.31 (base) vs 2.24 / 2.11 (noise): the noise did not fix the early-size spread.
- **E1 stays open.** P(exists) is still ≥ 0.9 at almost every establishment slot; noise did not change it. It is not the proposal (am. 3 diagnosis) and not the per-interval noise level. Remaining hypotheses: (i) the timing of reaching 1 in is set by unobserved growth below 1 in, which no measurement constrains, while FALSE labels only bound it; (ii) lognormal increments cannot represent the bimodal sapling histories (suppressed for decades vs released). Not pursued autonomously; for the user.
- **Next (per the D55 am. 1 plan):** 5-fold nested CV of the selected model (`--impl nimiwae56 --noise 0 --censor known --growth flex`), 400k trees, 4 epochs, K = 32 training / 100 evaluation, full benchmarks. Folds, inner validation and dev-VAL exclusion as in D52–D54.

## D57 — Context-conditional prior p(z | statics, context sequence) (2026-10-31; recorded before any D57 code)
- **Evidence (nested-CV fold models of D56-base, while folds 3–4 run):**
  - E1 overconfidence concentrates in planted softwoods (gap pE − truth 0.114 planted vs 0.043 natural; by slots before the first visible record 0.11 / 0.24 / 0.30 at 2 / 3 / 4 back).
  - At the planted-pine FALSE slots the model calls existing (pE > 0.8), the subplot is essentially empty: other trees' TPA median 6 vs 225 at TRUE slots, BA 0.9 ft²/ac, 55 % cutting treatment. These are post-clearcut, pre-establishment visits, and the context says so.
  - The same miscalibration on TRAIN plots converted the same way (fold-0 model: Brier 0.084 train vs 0.079 outer; planted pine pE 0.85 vs truth 0.71 in both). The model has not learned the context → establishment-timing mapping; this is not overfitting.
- **Mechanism (hypothesis):** the prior p(z | statics) sees no per-visit context. In training the encoder (labels, records) always supplies the timing through z, so the decoder need not learn it from context. When the records are hidden, z falls back to a prior blind to the stand history.
- **Options:**
  - (a) a context-conditional prior: a transformer over the tree's known per-visit context (cov) plus the statics token. It never sees the tree's own records, so it stays on the generative side; z then carries only tree-specific residuals.
  - (b) shrink z (a bottleneck forcing the decoder onto context);
  - (c) supervised timing features; out (no supervised terms).
  - **Chosen (a).**
- **Leak guard:** B10 extended: the prior's mean / variance are identical for a censored-end instance and its original lineage.
- **Dev comparison (pre-registered):** base (D56, noise off) vs base + context prior; 150k TRAIN trees, 4 epochs; VAL; the D55 am. 1 selection rule. Diagnostics: E1 by planted / natural, E3 deciles. The selected model goes to nested CV (the running D56-base NCV is completed and recorded either way).
- **E3 evidence for D57 (D56-base NCV folds 0–2, gone instances with predicted cut share 0.5–0.8, n 9,105):** cutting treatment recorded → observed 0.80 vs predicted 0.685; no cutting → 0.55 vs 0.64; disturbance code → 0.57 vs 0.67. The context effects are shrunk toward the middle, the same signature as E1. D57 should move both if the mechanism is right.
- **D57 result (VAL dev, 150k, 4 epochs): no gain.** ctx vs base: 3 vs 3 bars; E1 Brier 0.1117 vs 0.1130, still P ≥ 0.9 everywhere (1.00 / 0.90); E2 0.1141 vs 0.1136; E3 0.0806 vs 0.0764 (worse); size MAE 0.188 vs 0.191. **Selected: base** (Σ ratio 5.039 vs 5.060). The hypothesis (a context-blind prior) is refuted.
- **Follow-up diagnostic (fold-0 NCV model, 400 converted TRAIN trees with a truth-FALSE slot):** the converted data are about equally likely at the encoder's z from the ORIGINAL lineage (which knows the true timing; P(exists) at FALSE slots 0.35) and at the z from the converted lineage (0.53): median Δ log joint −0.23, 48 % favour the original. So it is not inference: with the sapling records hidden, the data hold little timing information, and E1 depends on the learned timing distribution.

## D58 — Training budget (2026-10-31; recorded before the run)
- **Evidence:** in every NCV fold the training loss still falls steeply over the 4 epochs (fold 0: 122.6 → 2.83 → 1.56 → 1.14; ESS 1.7 → 5.3). Dev (150k trees) vs NCV (400k) differ strongly on E1 (Brier 0.113 vs 0.075–0.098), E2 (0.114 vs 0.098–0.100) and widths (2.2 vs 1.3–1.6). The model is under-trained, and capacity / data may dominate the remaining failures.
- **Comparison (pre-registered):** base (D56, noise off, static prior) at 12 epochs vs the existing 4-epoch dev run; 150k TRAIN trees; VAL; the D55 am. 1 rule. If 12 epochs is selected, the next nested CV uses the larger budget (epochs, and trees as compute allows).
- Also: the NCV driver now stores the model config in the fold checkpoints.
- **D58 result (VAL dev, 150k trees): 12 epochs selected.**

  | Budget | bars | E1 Brier | E2 Brier | E3 Brier | size MAE lD | E4 MAE lD | Σ ratio | ESS |
  |---|---|---|---|---|---|---|---|---|
  | 12 epochs | 3 | 0.0765 | 0.1004 | 0.0610 | 0.1786 | 0.0514 | 5.000 | 5.0 |
  | 4 epochs | 3 | 0.1130 | 0.1136 | 0.0764 | 0.1911 | 0.0582 | 6.063 | 2.3 |

  - The same bars pass (A3, P1, E4). Every tie-break metric improves; pre-debut width factors 2.18 / 2.31 → 1.75 / 1.61.
  - The remaining gaps are near the bars:
    - E2 deciles 1–3 and 6–7 are off by 0.04–0.06;
    - E3 deciles 5–7 under-predict cut by 0.05–0.06;
    - E1 decile 8 is still 0.85 vs 0.65 observed.
  - A1 / A2 fail only in the truth-binned 1–2 in cell (+0.48; coverage 0.54). By prediction the 1–2 in bias is −0.18. Conditioning on the truth class makes the extreme classes look biased even for a calibrated posterior, so this cell may not be passable as pre-registered; flagged for the user, not changed.
  - **Monitor:** σ_disc rises over training (0.020 → 0.038 at epoch 11; FIA measurement sd ≈ 0.02–0.03). Watch it in the next runs: a growing discrepancy can absorb growth signal.
  - Loss 1.11 → 1.04 → 1.00 over the last epochs, under the annealing LR, so saturation is not established.
- **Next (decided):** once the running D56-base NCV finishes, two dev runs on VAL, 4 threads each:
  - (a) 150k trees × 24 epochs (more epochs);
  - (b) 400k trees × 12 epochs (more data).
  - Same rule against the 12-epoch run; the winning budget goes to the nested CV.

**D56-base nested CV (5 folds, 400k trees, 4 epochs; outer folds pooled; dev-VAL plots never scored).**
- **Bars:**
  - A1 ✗ (overall +0.013; truth-binned 1–2 in +0.49, 2–3 in +0.16);
  - A2 ✗ (overall 0.81; 1–2 in 0.52, 2–3 in 0.72, 4–5 in 0.91);
  - A3 ✓ (BA ratio 1.023); P1 ✓ (0 violations);
  - E1 ✗ (Brier 0.082); E2 ✗ (Brier 0.100); E3 ✗ (Brier 0.056); E4 ✓ (MAE lD 0.051, coverage 0.80, BA 1.002).
- **Size MAE** lD 0.172 (n 33,160 hidden).
- **E1 deciles (pred / obs):** 0.15 / 0.07, 0.25 / 0.10, 0.35 / 0.19, 0.45 / 0.25, 0.55 / 0.31, 0.65 / 0.38, 0.75 / 0.49, 0.85 / 0.61, 0.99 / 0.95. Existence is over-predicted by ≈ 0.2 across the range, though the ranking is right.
- **E2 deciles:** within 0.05 except 0.65 / 0.60 and 0.76 / 0.70.
- **E3 deciles:** within 0.05 except 0.55 / 0.60, 0.65 / 0.71, 0.75 / 0.80.
- **Superseded by D58:** a 12-epoch budget is better on every tie-break metric. The budget runs (D58b) choose the configuration for the next nested CV; this report is the 4-epoch reference.

**Finding (2026-10-31): the E1 truth labels are least reliable exactly where E1 fails. Open; for the user.**
- **The labels.** E1's truth FALSE is the clean microplot slot before a sapling's debut (RECONCILECD 1 / 2). The label implies the tree grew from < 0.95 in to its debut DIA within one interval.
- **The data** (6,000 plots; clean FALSE slot just before the debut; the tree's own rate over its next interval):

  | Debut DIA | Min. rate implied before (in/yr) | Own rate after | Share needing > 2× faster growth before |
  |---|---|---|---|
  | ≤ 1.2 in | 0.025 | 0.047 | 0.05 |
  | 1.2–1.5 | 0.074 | 0.078 | 0.26 |
  | 1.5–2 | 0.137 | 0.120 | 0.32 |
  | 2–3 | 0.252 | 0.188 | 0.35 |
  | 3–5 | 0.457 | 0.309 | 0.36 |

  About a third of the FALSE labels before debuts ≥ 1.5 in imply implausibly fast pre-debut growth: likely saplings that existed but were coded as new ingrowth, or debuts measured late.
- **The model.** On TRAINING trees with the labels visible, the posterior P(exists) at the FALSE slot just before the debut (D58 12-epoch model; learned ρ = 0.02) rises with debut DIA: 0.105, 0.18, 0.27, 0.37, 0.41. It tracks the implausible share. So the model overrides these labels at about the rate the data say they are suspect, far above its own ρ. The label-noise model is mis-specified: one global ρ cannot express size-dependent reliability.
- **E1 by debut size** (D56-base NCV pooled; worst |pred − obs| over deciles with n ≥ 200):
  - ≤ 1.2 in: 0.045, only the top decile populated;
  - 1.2–1.5: 0.058; 1.5–2: 0.137; 2–5 in (78 % of E1): 0.386.
  - The miscalibration concentrates where the truth is least reliable. A cleaner separation was tried and dropped: a growth-consistency subset keeps only 12 % of instances, almost all in the top decile, so it would pass vacuously.
- **Options (not applied):**
  - (a) keep E1 as pre-registered, accepting that part of its failure is truth noise;
  - (b) redefine E1's truth set before the next nested CV with a pre-specified reliability rule (e.g. debut ≤ 1.5 in), applied to every model;
  - (c) model side, independent of (a) / (b): a label-reliability ρ that depends on the implied debut growth (debut DIA, interval length; learned), extending the user's D54 remark that ρ might "depend on the gap (learned)". Against the current E1 truth it would look worse, because it trusts the suspect labels less. Evaluate it only once (a) / (b) is settled.
- **Recommendation:** (b) + (c). Because (b) changes a bar's truth set after seeing results, it is the user's decision.

**Label investigation (user: "investigate labels more"; 2026-10-31). CORRECTS the finding above: most "implausible" labels are ordinary growth deceleration.**
- **Population:** 153,022 microplot debuts with a clean FALSE slot just before (all splits); 69,886 have a second record. FIADB raw fields joined by the debut record (read-only).
- **Control (no labels involved):** measured consecutive sapling intervals (three records, TPA > 50) with rate_k > 2 × rate_(k+1):
  - by middle size: 0.134 (1–1.5 in), 0.249 (1.5–2), 0.279 (2–3), 0.273 (3–5);
  - planted 0.314, natural 0.250;
  - softwood 0.407, hardwoods 0.205–0.264.
  - Fast-then-slow sapling growth is common, so the label test flags many valid labels.
- **Label-implied flag vs control** (debut ≥ 1.5 in): overall 0.33 vs ≈ 0.27; planted 0.28 vs 0.31 (no excess); softwood 0.23 vs 0.41 (no excess); natural 0.39 vs 0.25 and hardwoods 0.38–0.43 vs 0.21–0.26 (excess ≈ 0.15).
- **Not explained by FIA coding:** RECONCILECD 1 vs 2 (0.33 / 0.36), DIACHECK, DIAHTCD, previous-tree links (none), interval length (0.32–0.40), most MANUAL transitions (0.27–0.41).
- **Two genuine label problems:**
  1. **Debuts at curated procedural re-tally visits:** 0.635 flagged (rc8 0.605, silent 0.650; 1,524 debuts ≥ 1.5 in; 9 % of flagged labels). KY MANUAL 1.0 → 4.0 (the known silent re-tally) 0.608. Under the D54 rules a procedural change carries no information about earlier visits (code 8), but `build` still writes a FALSE label before such debuts. This is a label-construction gap.
  2. **Natural hardwood saplings:** excess ≈ 0.15, consistent with crews missing small saplings in dense understory (coded as new rather than RC3).
- **Consequence for E1:** label noise is a minor part. The model overrides labels 0.27–0.41 (rising with debut size) where perhaps ≈ 0.06 are wrong, so it under-represents fast-then-slow sapling growth. E1 is mainly a model problem, plus problem 1.
- **Proposed next steps:**
  - (i) **label fix:** no FALSE label and mode ignore before a debut at a procedural re-tally visit (prep gains `procedural_breaks`; data d54d). It follows the existing code-8 rule; it changes training labels and E1's truth set alike, by an a-priori rule.
  - (ii) **model:** represent sapling growth variability (size-dependent or heavy-tailed per-interval growth). Check first whether D56's Gaussian noise underfits debut-like intervals; its E[u²] ≈ 1 check covered bracketed intervals only.

**D55 amendment 5 (2026-10-31; bug found answering the user's lineage-pattern question): RC9 (nonsampled) censoring is uninformative after the record.**
- **Pattern census of the lineage frame** (1,703,185 trees; per visit T live record, F sampled / no record, u unsampled, X dead / cut record, r / m / p status-0 shrank / moved / procedural-or-nonsampled; runs collapsed):
  - 99.97 % match `[Fu]* T [Tu]* (X|r|m|p)? [Fu]*`.
  - Deviations (456): internal sampled absence `T F T` / `F T F T` (302) and the same followed by an end `T F T X…` / `T F T r` (104), i.e. missed then re-tallied; `T X p…` (≈ 42), a status-0 closure after the death record (still contiguous).
  - No live-after-death, live-after-censoring or end-before-debut lineages: the curation resolves them.
- **The bug.** 15,128 contiguous lineages end `T F$` (the record stops while later visits look sampled): censored_nonsampled 10,543, diverted_landuse 2,752, censored_procedural_unrecorded 1,654, censored_procedural 125, disappeared_inferred_removal 48, dead 6.
  - `build` made post-record absence uninformative only for procedural / procedural_unrecorded / shrank fates. The ≈ 10.5k RC9 (nonsampled) trees therefore got the informative cutoff and, in the known arm, were forced to END, inflating the end hazards.
  - The D54 rule (user) is that code 9 carries no information. B7 encoded the same incomplete list, so it could not catch this.
- **Fix:** censored_nonsampled added to the ignore-after fates (nimiwae54 / 55 / 56 `build`) and to B7's written rule. D56 verifier 63 / 63.
- **Unchanged, deliberate:** diverted_landuse (2,752) keeps the informative absence. The land left forest, so the tree is gone: the end is real, the cause inferred.
- **Consequence:** every model trained so far (D55–D58, the D56-base NCV) carried this bug; the D58b budget runs still running too. Retrain under am. 5 before the next comparison or NCV.

**D55 amendment 6 (2026-11-01; user: "how do you know the tree's own condition without a record tying it to that condition?"): sampling at a no-record visit is known only at subplot / microplot level.**
- **The flaw.** `build` took the CONDID of the tree's nearest-in-time real record and its COND_STATUS at the no-record visit. FIADB assigns CONDIDs per visit (conditions split / merge / are remapped), and only a tree record ties a tree to a condition (TREE.CONDID). This FIADB build has no TREE DIST / AZIMUTH, so the tree cannot be located against the mapped boundaries.
- **The evidence** (3,256,382 no-record slots):
  - subplot fully forest 95.68 %; the borrowed condition wrongly said unsampled on 0.76 %, discarding real absences;
  - mixed subplot 3.95 % (median forested share 0.69); the borrowed condition guessed sampled on 3.45 %;
  - subplot share 0 on 0.25 % (the borrowed condition said sampled on 0.10 %); share missing 0.13 %.
- **Options:** (a) keep the borrowed condition; (b) subplot share only, and ignore absences on mixed subplots; (c) **P(spot sampled) = the forested share of the tree's tally area** (microplot for microplot-level slots, else subplot; 1 at real records); an absence enters as share · P(below the limit) + (1 − share). **Chosen (c)**, the stated fallback being (b) if the user prefers.
  - The pre-debut FALSE labels already required a fully forested microplot (unchanged).
  - "Sampled" for modes / span / labels is share > 0; the encoder receives the share.
  - (An intermediate patch, condition AND share > 0, was superseded the same day; legacy D54 / D55 keep it.)
- **FIADB v9.4 User Guide checks** (local copy `/workspace/wo-v9-4_Aug2025_UG_FIADB_database_description_NFI.pdf`):
  - **Share column.** SUBP_COND.SUBPCOND_PROP / MICRCOND_PROP = the proportion of the subplot / microplot in the condition. COND_STATUS_CD 1 = accessible forest land (2 nonforest, 3 / 4 water, 5 nonsampled). The curated `forest_subpcond_prop` = Σ SUBPCOND_PROP over COND_STATUS_CD = 1 per subplot-visit (fia_curation_v3 `sql_clean_subplot_years`). Subplot-visits with SUBP_STATUS_CD 3 (nonsampled) are not in the scaffold, so share = 0 → unsampled.
  - **RECONCILECD** (§3.1.82), all consistent with the D54 rules and am. 5:
    - 1 ingrowth, incl. "a new tree on land that was formerly nonforest": safe, because FALSE labels need a fully forested microplot at the previous visit;
    - 2 through growth ("grew from seedling to ≥ 5 in between cycles");
    - 3 missed live (retired from MANUAL 9.0, then 7 / 8);
    - 5 shrank;
    - 6 physical movement;
    - 7 cruiser error, (b) "erroneously not tallied (missed tree)";
    - 8 procedural change, "regardless of d.b.h. at the previous inventory";
    - 9 nonsampled area, "(a) … now in a nonsampled condition, or (b) … previously not sampled". This confirms am. 5.
  - **STATUSCD 0:** "not presently in the sample" (incorrectly tallied before, procedural change, or nonsampled condition).
- **Verification:** D56 verifier 64 / 64, incl. B12 (psamp = the share, recomputed independently of build) and C1 (the brute force uses the mixture). N1 compares with D55 on identical tensors with the share binarised (Δ = 0). Retrain under am. 5 + 6.

**D55 amendment 7 (2026-11-01; user: "how could you take CONDID as a persistent numbering over the visits — a rookie mistake"): no CONDID is carried between visits; condition fields are subplot-level.**
- **The mistake.** Since D54, `load54` gave every slot without a record the CONDID of the tree's nearest-in-time real record (falling back to the first record's, then CONDID 1) and read that CONDID's COND row at the visit: status, SICOND, SITECLCD, PHYSCLCD, SLOPE, ASPECT, TRTCD1–3, DSTRBCD1–3, FORTYPCD, LIVE_CANOPY_CVR_PCT, STDORGCD.
  - FIADB assigns CONDIDs per visit (conditions split / merge / are remapped), and only a tree record ties a tree to a condition.
  - Not checked against the User Guide when written. The verifiers checked the code against my rules, not the rules against FIADB semantics.
- **Exposure** (3,256,382 no-record slots): the subplot has > 1 condition at the visit on 6.63 %, where the tree's condition is unknowable; the plot has > 1 condition on 43.52 %, where the borrowed CONDID may point at a condition on another subplot. Fields drive the treatment / disturbance channels of the end hazards and the context of E1.
- **Fix:** condition fields per subplot-visit from `base_subplot_cond` (+ COND for PHYSCLCD / canopy), area-weighted by SUBPCOND_PROP over the subplot's accessible-forest conditions (all conditions when it has none):
  - weighted means: SICOND, SLOPE, canopy; ASPECT circular;
  - area-dominant classes: FORTYPCD, SITECLCD, PHYSCLCD, STDORGCD;
  - per code group the AREA SHARE carrying a treatment (trt_s10–50) or disturbance (dst_s10–90), replacing the borrowed 0 / 1 flags.
  - Applied at every slot, records included. Using the tree's own condition at record slots only would let the decoder tell record from no-record slots by the covariates' form (a leak).
  - Per-tree statics: `planted` is plot-level (curation land_use), unaffected.
- **Code:** nimiwae_prep.load54 (nearest-record CONDID CTE removed; cond_status deprecated, NULL); nimiwae56.build reads the shares (legacy frames unchanged). The D53 `load` keeps the old logic (legacy, unused).
- **Data rebuilt as d54d.** KY check: same 363,138 slots; null shares SICOND 25 %, canopy 53 % (older inventories), others < 0.3 %.
- **All models so far predate am. 5–7:** retrain on d54d.

## D59 — FIA Truth: one pipeline and DB per region, natural ids primary (user, 2026-11-01; plan approved in auto mode)
- **Request:** consolidate curation into a single source of curated truth for every downstream module; never assume a local id carries over between visits.
- **User decisions:** all consumers move; one DB per region; new schema with Pan's loaders updated; A1 (species-matched STDAGE in planted conditions); A2 (AGENTCD 80 relabelled `silvicultural_death`).
- **Identity (user, after bahaelaila7/FIA_DATA_PREP#1): do not trust CN keys; rely on natural ids.** This replaces the approved plan's CN-keyed design. Measured in CURATION_FIADB_AUDIT.md §Identifier audit.
  - Options: (a) CN primary (the plan as first written); (b) natural ids primary, CN never joined on; (c) both required on every join. **Chosen (b)**, with CN-vs-natural disagreements quarantined.
  - Visit = (STATECD, UNITCD, COUNTYCD, PLOT, INVYR); subplot + SUBP; condition + CONDID (scoped to the visit, never compared across visits); tree + SUBP, TREE.
  - Tree across visits: (plot, SUBP, TREE) under an unchanged DESIGNCD (guide §3.1.10), split where a number is reused after an end.
  - Conditions across visits: SUBP_COND_CHNG_MTRX, resolved to natural keys on both ends (its PREV_PLT_CN is validated against the plot's natural predecessor), or subplot-level evidence.
  - Plot key changes: explicit `plot_renumber` table, evidence-checked. 34 annual links here.
- **Deviations from the approved plan:**
  - Flat DB with the curation's table names, not a new `core` schema. With natural ids primary the existing composite keys are the ids, so a new key layer would add nothing and Pan's loaders would churn. Consumers change their path and CN joins only.
  - Schema `raw` added: genveg needs periodic and nonsampled visits, which the annual copies exclude. Its CN columns hold the natural visit id, so existing joins stay natural by construction; FIA's values are FIA_CN / FIA_PLT_CN.
  - No per-module product tables; consumers read the shared tables.
  - `curated_trees_fvs` is not built: only `tools/legacy` reads it.
  - NIMIWAE's legacy D53 `load` and the `--frame` / `--fiadb` options are removed.

## D60 — R4 regional fit: tree-number closure and the re-measured age cells (2026-11-01)
- **Closed tree numbers (verifier n19).** One AL plot (1/2/25/105) was closed STATUSCD 0 RC9 in 2001 and re-tallied in 2007 as RC3 on the same numbers with different species and sizes. FIA's PREV_STATUS_CD is 0 there, so "PREV_STATUS_CD non-null = link" merged 5 pairs of different trees.
  - **Fix:** PREV_STATUS_CD = 0 starts a new tree. Those are the only 5 such records in R4; D59's equivalence on 2.76 M successors stands, because those links point at the dropped STATUSCD 0 record.
- **Age cells.** One DB per region gives one age fit over 8 states, a scope that had never been measured. Bars are unchanged; the 4 cells that fail them are recorded as KNOWN with the drift guard, per D14 / D24:
  - (j) FL planted 10–15 in −3.6 yr and 15+ in −4.9 yr, flag `known_bias_fl_planted_model_10plus`;
  - (j) KY planted 5–10 in −4.4 yr, flag `known_bias_ky_planted_model_5to10`;
  - (h) KY planted step 5.6 vs limit 4.4 yr, 31 condition-visits, below the reliability floor.
  - **Exposure:** only trees without a TreeAge record take the model age: 86 FL and 123 KY live records.
  - **Option rejected:** fitting per state inside the regional DB. It would keep the single-state cells, but it changes the agreed one-fit-per-region design and gives up pooled support where single-state planted data are thin (KY 31 condition-visits).

## D61 — Forest Explorer's FVS engine stays on FIA's FVS tables (2026-11-01)
- **Situation:** the FVS engine starts from `FVS_STANDINIT_PLOT` / `FVS_TREEINIT_PLOT` in `SQLite_FIADB_ENTIRE.db`, picked by TreeMap's CN, and FVS's DBS reads SQLite. These are FIA's own FVS-ready tables, not curated records.
- **Options:** (a) keep them as a documented exception; (b) copy them into the truth DB, which moves the same uncurated rows and adds a DuckDB-to-SQLite step; (c) derive FVS inputs from curated trees, a new model input needing its own validation and FVS re-baselining. **Chosen (a)**; (c) is open if FVS should start from curated trees.
- **Audit:** R4 has 358,303 stands. 358,254 STAND_CNs resolve to a PLOT; all 358,254 agree on plot number, and state, county and INVYR agree wherever the stand records an inventory year. The 49 others are in the SQLite but not in FIADB.duckdb, so they are not in the truth DB.

## D62 — Region 4 only until the pipeline settles (user, 2026-11-01)
- Forest Explorer's FIA plots layer shrinks from the old table's 48 states to the 8 R4 states, which also removes the pre-fix national rows from the map.
- **No other region is built** until this pipeline is solid and checked further downstream. Many downstream products will move from bare curation to NIMIWAE-completed data once that work succeeds, so the consumer contracts in `docs/FIA_TRUTH.md` should expect a completed-data source later.

## D63 — Work deferred until after NIMIWAE (user, 2026-11-01)
- **After NIMIWAE, because some of it moves to completed data:** the interval-product rebuilds for HBAD v2, HBAD3P and HBAD4P, and the genveg table run.
- **After NIMIWAE:** the Forest Explorer restart; the explorer will move to completed data.
- **FVS stays on direct FIA for now** (D61): it is calibrated on it.

## D64 — Does conditioning on crown class explain sapling growth stalls? (diagnostic, 2026-11-01; nothing changed)
- **Test:** VAL only; checkpoints d58_ep12 (no noise, 12 epochs), d56_base and d56_noise (4 epochs), on d54c, so before am. 5–7.
  - Forecast: the tree's records hidden from its third record on.
  - Back-cast: 4,678 debuts ≥ 1.5 in with a clean pre-debut FALSE label, label hidden, scored as P(exists) at that visit.
- **Forward, already-suppressed trees: sufficient.** d58_ep12 mean rate, in/yr, predicted vs actual: canopy classes 0.224 vs 0.213; intermediate / overtopped 0.062 vs 0.056. The residual is within ±0.012 across the main crown classes.
- **Fast saplings that stall: not captured.** Of 1,970 fast trees, 163 stalled (8.3 %); predicted rate 0.206 vs actual 0.052. Predicted stall share 2.9 %. AUC 0.749. Part of this is unknowable forward, because the crown class at the interval's end is hidden.
- **Back-cast: crown class barely matters.** d58_ep12 P(exists) at the labelled-absent visit, debuts with early rate > 2× later rate: already suppressed 0.901, fell out of the canopy 0.863, stayed in the canopy 0.915; unflagged debuts 0.507. The later growth rate drives it, not the crown history.
- **Process noise did not fix it.** d56_noise: 0.900 / 0.859 / 0.952, unflagged 0.787 (d56_base 0.718); E1 0.131 vs base 0.113. Trained for 4 epochs only.
- **Corrected the same day (user challenge):** the mechanism first written here, "a change of phase is not representable", was wrong, and the proposed per-slot status state is withdrawn. The test hid the FALSE label, which training uses, and it used a 12-epoch model.
  - z does receive the tree's own CCLCD and damage, and the flex decoder is free per slot, so fast-then-stalled paths are representable.
  - Label shown vs hidden, P(exists), d58_ep24, VAL: fell out of canopy 0.386 vs 0.731; already suppressed 0.557 vs 0.851; stayed in canopy 0.524 vs 0.853; unflagged 0.169 vs 0.389.
  - More training helps: fell out of canopy, hidden, 0.858 at 12 epochs, 0.731 at 24; the gap to the other flagged groups grows from about 0.06 to 0.12.
  - z responds to crown class in the direction of the stunted scenario: rewriting records to overtopped vs codominant moves P(exists) by a mean absolute 0.12 per tree (p90 0.37), higher when overtopped.
  - VAL matches the trees seen in training (fell out, hidden: 0.731 vs 0.746), so this is not overfitting. Training used 150,000 trees, about an eighth of the train split.
- **Decision:** no structural change. Finish training on the full train split with am. 5–7, then re-measure these groups. Revisit only if they plateau. Watch the learned ρ: 0.007, 0.020, 0.032 over 1, 12 and 24 epochs against a cap of 0.05, because it bounds the FALSE label's cost at about 3 nats per slot.

## D65 — The "re-tally" at MANUAL 1.0 is a microplot move, not a re-census (diagnostic, 2026-11-01; nothing changed yet)
- **Finding:** PLOT.MICROPLOT_LOC goes CENTER → OFFSET at the end of MANUAL 1.0 (guide §2.4: the offset center is 12 ft due east of subplot center). All 28,295 MANUAL 1.0 visits are CENTER; no later one is. Saplings after the move stand on different ground.
- **Coverage:** of the 13,653 detected breaks with saplings on the old list, 13,334 (97.7 %) are moves; 13,737 such visits are moves in total.
  - 403 moves are not in `procedural_breaks` (1,531 saplings).
  - 319 breaks are not moves (2,385 saplings, 80 % continuing).
- **Census at moves:** 100,378 old live saplings: 8,201 continue (5,063 past 5 in, 3,138 still saplings, 3.1 % of the old list), 89,259 closed RC8, 2,406 unrecorded. New microplot list 97,583. Circles of 6.8 ft radius 12 ft apart overlap on 4.8 % of their area.
- **Relinking rejected.** AZIMUTH and DIST are withheld from FIADB (guide §3.1.12–13, available from FIA SDS), so only species, size and height remain.
  - Same-visit test: 60,585 closed trees were measured at the move. A same-species new tree within 0.2 in and 4 ft: 10 % on the own subplot, 4–5 % on the plot's other subplots. The excess of about 6 % is the size of the overlap.
  - Growth candidates: 30 % vs 17–18 %. Spatial autocorrelation of species also inflates the own subplot, so these are upper bounds.
  - Matcher on normal visits with numbers hidden: a unique candidate is right 82 % of the time, where the truth is available. At a move it mostly is not.
  - KY beech: T8 was on the CENTER microplot in 2000, T10 on the OFFSET one in 2010. "Very likely the same tree" is withdrawn. They are probably two trees.
- **Consequences:** both lists are real trees, so per-tree fills are legitimate; the pre-debut FALSE label is unjustified because the spot was not sampled; RC 3 at a move does not mean missed. Keeping both lists at the 75 TPA expansion gives 1.97 × the old sapling count after a move, against 1.05 with one list.
- **Proposed (not applied; needs the user's approval for the E1 truth change):**
  1. Identify moves from MICROPLOT_LOC, not from the break heuristics.
  2. At microplot level, treat the spot of a post-move debut as not sampled before the move (no FALSE label, no cutoff, no soft TRUE from RC 3), for debuts of every code.
  3. Stand and cohort tables of completed data use one list per visit: the list on the microplot sampled at that visit.
  4. Consider the 60,585 closure measurements as real last sizes; curation drops them.
- **Supersedes** the cut-lineages proposal: lineages stay; only the stand-table membership changes.
- **Closure records split by size (same day).** At moves 60,585 RC8 closures carry a size and 28,674 do not. Recorded deaths are only 116, against about 30 % of saplings per normal interval.
  - **With size:** alive. Growth matches ordinary remeasurement (median 0.049 vs 0.050 in/yr). DIA, HT and TPA only; no CR, crown class or agent. None reach 5 in, because those trees stay on the subplot.
  - **Without size:** behaves like death or cut. Size-less share by the plot's timber-cut share at the visit, vs the sapling dead share at normal visits in the same bin: 0 %: 0.191 / 0.210; up to 25 %: 0.333 / 0.351; 25–50 %: 0.482 / 0.503; 50–75 %: 0.634 / 0.667; over 75 %: 0.645 / 0.884. Indirect evidence; the guide does not define it.
  - 1,895 plots (9,222 trees, including GA MANUAL 1.0 → 4.0) have no sized closure at all, so size-less is uninformative there.
- **Proposed placement (not applied):** the move visit is a seam: the old list's last visit and the new list's first.
  - Sized closure: a real last record at the move, then censored. Not a live row in Sim A or Sim B.
  - Size-less closure on a plot with sized closures: a soft "gone" signal with label noise. Never hard.
  - Both together: adding only the sized ones would select survivors and bias mortality low over that interval.
  - Stand tables at the seam use one list, never the sum.

**D65 amendment 1 (2026-11-01; user: link saplings that graduate to subplot-level records).** The relinking rejected above was old list to new list. This is a different link, and it works as a constraint.
- **Why it can work:** the CENTER circle lies inside the 24-ft subplot, and the subplot tally of trees ≥ 5 in continues through the move. A closed sapling that reaches 5 in must reappear as a new number at subplot level.
- **Measured:** 91,665 closed or unrecorded at moves; 88,415 have a later visit. A same-species subplot debut with growth 0–0.6 in/yr and height not lower by more than 5 ft exists for 29,304 (33 %), and for none of 59,111 (67 %).
- **Candidate rate, own subplot vs placebo (mean of the plot's other subplots):** sized 36 % vs 20 %, size-less 27 % vs 19 %. Excess about 11,200 trees, an upper bound because species cluster.
- **Next visit, sized closures:** expected graduates from normal saplings by size class 4,958; excess 4,468. By size it does not line up: excess is too high under 3 in (spatial autocorrelation) and about half of expected at 4 in and over (1,617 of 3,149). The shortfall is unexplained.
- **One-to-one links are not safe:** 3.25 candidates per tree that has any, 2.35 per debut. Mutual-unique pairs: 4,121 (precision ≈ 0.45); at ≥ 4 in 1,572 (0.59); at ≥ 4.5 in 879 (0.63). With numbers hidden on normal visits, 91.5 % of true graduates pass the band and a unique candidate is right 97.7 % of the time, but 59 % of those passing have a rival debut.
- **Proposed (not applied):**
  - No candidate at a later visit: the slot is a below-5-in cutoff, not `ignore`, so the tree stayed under 5 in or died.
  - Candidates: stays `ignore` at first; later a soft mixture over candidates plus no-graduate.
  - No tree is renumbered.
  - Item 2 of D65 keeps the subplot-level 5-in limit before the move; only the microplot-level evidence goes.

**D65 amendment 2 (2026-11-01; user: think harder). Closure records are three different things, and curation has been wrong about one of them since r1.** Every RC8 closure at a move, with PREV_STATUS_CD 1 (89,460; the guide's AGENTCD text covers trees "dead or removed"):

| Closure | Records | Evidence |
|---|---|---|
| Alive | 60,585 | DIA, HT, ACTUALHT, TPA_UNADJ, TREECLCD, DIACHECK; no AGENTCD |
| Dead or cut | 26,445 | AGENTCD and MORTYR; no size |
| Unknown | 2,430 | neither (GA and KY moving to MANUAL 4.0, MS, FL) |

- **Agents:** 80 silvicultural 11,918; 60 vegetation 9,899; 20 disease 1,571; 70 unknown 982; 30 fire 857; 50 weather 842; 40 animal 210; 10 insect 166. MORTYR is 0–10 yr before the visit, median 2.
- **Curation bug:** `CENSOR_REASON` maps every STATUSCD 0 + RC 8 to censoring, so all 26,445 end as `censored_procedural`: no death, no agent, no cut event, no disturbance. That is 21 % on top of the 125,816 dead sapling records in curated_trees.
- **Withdrawn:** "size-less closures behave like deaths" (they record it), the soft-gone proposal, and the claim that a closure means nothing happened to the tree. The 19,450-tree estimate is replaced by these counts.
- **Why this holds together:** the old list was fully re-visited at the move. Live share there 68.4 % (60,585 + 8,085 continuing) vs 69.0 % at normal visits; recorded dead or cut 26.5 % plus 5.3 % unknown vs 29.7 %. Trees ≥ 5 in stayed on the subplot, which is why no closure is ≥ 5 in.
- **Graduation constraint:** applies to the alive and unknown closures only. Alive with no compatible debut: 37,272 of 58,340 with a later visit (64 %).
- **MORTYR (user):** a crew's estimate, not a measurement. Use it only as a flag that the tree died, together with AGENTCD; the death date stays interval-censored in (previous visit, move visit]. Its exact year is never a model input or a time axis.
- **Proposed fix (not applied):** curation turns a closure with AGENTCD into a dead or cut record with the agent (80 → `silvicultural_death`), dated by the visit like any other dead record, and a sized closure into a real last record, then censored. Disturbance, drops and cut events follow; verifier (c1) re-derives it from raw. Needs a chain rerun and a NIMIWAE rebuild.

**D65 amendment 3 (2026-11-01; user: is graduation in moved plots the same as in normal plots?).**
- **Same graduation rates.** Share of live microplot saplings ≥ 5 in, alive, one interval later, under their own number, by start size (< 2 / 2–3 / 3–4 / 4–4.5 / 4.5+ in):
  - normal OFFSET plots: 0.007 / 0.027 / 0.095 / 0.256 / 0.512;
  - CENTER list, previous visit to the move: 0.007 / 0.027 / 0.092 / 0.244 / 0.508;
  - new OFFSET list, move to next visit: 0.007 / 0.025 / 0.104 / 0.255 / 0.497.
  - Observed vs expected from normal plots, standardised on state × wood × size: 0.96 and 0.97.
- **Correction to am. 1:** "about half of expected at 4 in and over" was wrong. That expected count included dead records ≥ 5 in. With live graduates only, using the OFFSET list in the same plots:

| Size at closure | Closures | Expected graduates | Found (chance-corrected) | P(graduated given no candidate) |
|---|---|---|---|---|
| < 2 in | 22,210 | 0.5 % | 0.1 %+ | under 1 % |
| 2–3 in | 16,063 | 2.0 % | all | under 3 % at worst |
| 3–4 in | 9,836 | 8.7 % | all | 0 to about 12 % |
| 4–4.5 in | 3,571 | 24 % | 0.68–0.93 | 3–12 % |
| 4.5+ in | 3,208 | 49 % | 0.67–0.79 | 21–33 % |

  The lower end of each range uses the estimate as measured; the upper end removes the species-clustering uplift seen in the small classes. Found is above 1 under 4 in, which is that same uplift. Widening the filters gains little (0.79 to 0.82 at 4.5+ in).
- **Consequence:** the no-candidate signal is safe under about 4 in and biased above it. Apply it for closures under 4 in (92 % of no-candidate trees at the next visit) as a soft signal with label noise, and keep `ignore` at 4 in and over. Tested at the next visit only; not tested for later visits, where the tree's size is unknown.

**D65 amendment 4 (2026-11-01; user: dead trees ≥ 5 in count unless there is evidence the tree died before the sapling's last live record; a subplot candidate can serve only one sapling). Replaces the numbers of am. 1 and am. 3.**
- **Method:** a graduate is alive, dead or cut at ≥ 5 in. Dead candidates dropped only on evidence: RC 4 (dead at the previous visit) or crew MORTYR more than 1 yr before the closure (1,115 of 8,956 pairs; the margin because MORTYR is an estimate). Closures with an agent are finished and are not sources. One-to-one assignment per subplot: most pairs, then the most probable sources.
- **Rates by start size (< 2 / 2–3 / 3–4 / 4–4.5 / 4.5+ in):** normal 0.007 / 0.027 / 0.096 / 0.286 / 0.657; OFFSET list after the move 0.007 / 0.025 / 0.105 / 0.284 / 0.670 (standardised 0.985). CENTER list before the move 0.007 / 0.027 / 0.093 / 0.245 / 0.516 (0.85): the gap at 4 in and over is dead trees, which close without a size there; live rates match (0.508 vs 0.512).
- **Sized closures with a later visit, 58,340. One-to-one candidates, species and 0–0.6 in/yr:** next visit 7,697 (placebo 3,982; excess 3,715; expected 4,652 with dead, 3,730 live). All later visits 16,565 (placebo 9,147; excess at most 7,418). About 45–48 % of paired candidates are real, so the two-representations scale is about 3,700 at the next visit and at most 7,400 overall.
- **No candidate after assignment:** next visit 50,643 (87 %); all later visits 41,775 (72 %).
- **Hidden graduates among no-candidate trees at the next visit, as measured and after removing the clustering uplift of about 0.03:**

| Size at closure | Any status | Alive only |
|---|---|---|
| Under 3 in | ≤ 2 % | ≤ 2 % |
| 3–4 in | 0 to 12 % | 0 to 12 % |
| 4–4.5 in | 10–14 % | 7–11 % |
| 4.5+ in | 56–62 % | 24–30 % |

- **Dead graduates rarely leave a candidate:** new dead subplot records (RC 1, 3, 7) are about 2 % of the size of live RC 1 debuts, while about 22 % of tracked 4.5+ in graduates are dead. A sapling that crossed 5 in and died is usually never tallied, which fits "stayed under 5 in or died". The signal is broken by hidden live graduates, so the alive column is the one that matters.
- **Unchanged:** apply the no-candidate signal under 4 in only (91.7 % of no-candidate trees at the next visit), soft, and test later visits first.

**D65 amendment 5 (2026-11-01; user: why 4 in, test later visits, check those). A pseudo-move with truth.** On each plot's first OFFSET visit with a later visit (23,664 plots, 167,707 saplings), every microplot sapling is treated as closed and its number hidden. A tree's first live record ≥ 5 in joins the subplot debut pool; dead graduates do not, because they are rarely tallied in a real move. The same filters and one-to-one assignment run through visits +1, +2, +3.
- **"4 in" was chosen by eye** from the am. 3 and am. 4 tables. Bar now: hidden live graduates ≤ 0.05, the cap on the model's label noise (RHO_MAX).
- **P(live graduate | no candidate):**

| Size at closure | +1 | +2 | +3 |
|---|---|---|---|
| < 2 in | 0.005 | 0.004 | 0.006 |
| 2–3 in | 0.008 | 0.009 | 0.013 |
| 3–3.5 in | 0.010 | 0.015 | 0.025 |
| 3.5–4 in | 0.014 | 0.025 | 0.035 |
| 4–4.5 in | 0.027 | 0.045 | 0.063 |
| 4.5+ in | 0.071 | 0.101 | 0.119 |

- **Rule:** under 4 in passes at all three visits. 4–4.5 in passes through +2. 4.5+ in never passes. Keep 4 in as the single limit. Visit +4 is not tested.
- **Caveat:** the pseudo-move assumes every live graduate is re-tallied, so these are lower bounds. The placebo estimates of am. 4 (24–30 % at 4.5+ in) are higher, but species clustering affects them. Real and pseudo candidate shares agree in pattern, real lower by about a quarter (4.5+ in 0.49 vs 0.57) at every size, including sizes with almost no graduates.
- **Matching is worse than the placebo suggested:** matched pairs are right 13 % overall (35–41 % at 4.5+ in), and 31 % of live graduates get their true debut. This replaces the 45–48 % of am. 4. It confirms no renumbering on species, size and height. Any soft link weight must come from these rates.

**D65 amendment 6 (2026-11-01; user: compare 10–15 yr outcomes of microplot saplings, normal plots vs moved plots including silent moves, to test the bias from relinking).** Saplings at the visit A before a move, followed about 12.4 yr. Comparators: never-CENTER plots (63,308 saplings) and the OFFSET list after the move in the same plots (81,070). Moved set 77,444. Percentages of saplings at A, standardised to the moved plots on state × wood × size. Relinked = hide numbers after the next visit and match one-to-one, as at a real move.

| Outcome | Normal | OFFSET after move | Moved |
|---|---|---|---|
| Dead or cut by the next visit | 29.0 | 28.0 | 27.4 |
| Lost track | 0.8 | 0.8 | 3.4 |
| Graduated, true (by number) | 9.9 | 10.3 | not observable |
| Graduated, relinked | 17.1 | 17.5 | 15.6 |
| Not graduated, true | 60.3 | 60.9 | not observable |
| Not graduated, relinked | 53.2 | 53.7 | 53.6 |

- Of the true not-graduated: still a live sapling 37.9 / 37.5; died later 21.8 / 22.8. Moved plots cannot make that split.
- **Graduated by size at A (< 2 / 2–3 / 3–4 / 4–5 in):** normal true 2.1 / 7.4 / 21.5 / 51.4; normal relinked 7.7 / 20.1 / 32.2 / 51.6; moved relinked 7.3 / 16.1 / 26.0 / 47.2.
- **Finding:** relinking inflates graduation by about 7 points (17 vs 10, 3.7× under 2 in, 1.5× at 3–4 in), because false links outnumber misses. Early mortality matches. Moved plots run through the same relink come out 1.5–1.9 points below normal, so the relink bias looks the same in both and could be calibrated by size from normal plots. Moved vs normal is 4–6 points lower at 2–5 in, unexplained.
- **Silent moves:** 566 KY saplings on 118 plots with a 10–15 yr horizon. Relinked from the previous visit 26.9 vs KY + TN normal plots relinked the same way 21.2, true 8.3. Too few to read, and the link spans an extra interval.
- **AZIMUTH / DIST:** in neither FIADB.duckdb nor SQLite_FIADB_ENTIRE.db; FVS_TREEINIT DISTANCE is empty on 2,000,000 rows checked. Scrambling cannot be tested from local data. The guide's fuzzing and swapping covers plot LAT / LON only.

**D65 amendment 7 (2026-11-01; user: more constraints to suppress the graduation inflation).** Tested on the 10–15 yr setup of am. 6, scored against tree numbers.
- **Hard limits barely help.** Graduated, normal plots, true 9.9: base 17.1; size and wood growth limit (p99 of tracked saplings) 15.8; plus height growth limits 15.7; plus under 5 in at the previous visit 15.7. Precision only 0.16 to 0.18. Most debuts are ordinary ingrowth from outside the microplot and pass any plausibility test, because the circle is about 8 % of the subplot.
- **A calibrated link probability works.** Gradient boosting on pair features (sapling size, debut size and height, growth, interval, wood, rival counts), trained on half of the normal plots (1,149 true pairs of 12,770), tested on the other half and on the after-move group.
  - Calibration, predicted vs true, after-move group: 0.02 / 0.02, 0.15 / 0.15, 0.36 / 0.35, 0.63 / 0.65, 0.84 / 0.90.
  - Soft graduated, each pair weighted by its probability and capped one-to-one: after-move 9.1 vs true 10.3; held-out normal 12.2 vs 13.3. It runs low by about 1 point; dead graduates can't be found.
  - Hard links: p ≥ 0.5 precision 0.75–0.77, recall 0.26–0.30; p ≥ 0.7 precision 0.87, recall 0.18.
  - Moved plots: soft graduated 8.2, against the 9 implied in am. 6.
- **Assumption:** training plots have every live graduate re-tallied. Moved plots may not, and cannot be checked there.

**D65 amendment 8 (2026-11-01): the am. 6 table with the closure fix and link probabilities.** Normal plots are now scored out of fold on all plots, replacing the 12.2 vs 13.3 of am. 7, which covered half of them with a different mix. % of saplings at A, standardised to the moved plots.

| Outcome | Normal | After move | Moved |
|---|---|---|---|
| Dead or cut by next visit, curation today | 29.0 | 28.0 | 0.1 |
| Dead or cut by next visit, closure fix | 29.0 | 28.0 | 27.4 |
| Lost track | 0.8 | 0.8 | 3.4 |
| Graduated, true | 9.9 | 10.3 | unknown |
| Graduated, relinked | 17.1 | 17.5 | 15.6 |
| Graduated, link probability | 9.0 | 9.2 | 8.3 |
| Not graduated, true | 60.3 | 60.9 | unknown |
| Not graduated, link probability | 61.2 | 62.0 | 60.9 |

By size (< 2 / 2–3 / 3–4 / 4–5 in), link probability: normal 1.5 / 6.3 / 20.0 / 47.8; after move 1.7 / 6.0 / 19.7 / 47.7; moved 1.5 / 5.2 / 16.5 / 43.9.

**D65 amendment 9 (2026-11-01; user: include silent re-tally in the table).** Silent moves with a 10–15 yr horizon: 906 saplings on 177 plots (883 KY, 15 GA, 8 TN), 9.4 yr to the next visit against 5.8 in normal plots. None keeps its number even at ≥ 5 in, and 899 have no record at all, so death, cut and survival at the next visit are unknown. The closure-based model does not fit: its first pass gave 1.7, because it had learned that first-interval debuts are never graduates. Refit with all numbers hidden from the start, no visit-gap features, on normal plots out of fold (calibration 0.03 / 0.03, 0.15 / 0.15, 0.35 / 0.35, 0.61 / 0.63, 0.83 / 0.90). Standardised to the silent mix by wood × size, graduated: normal KY + TN true 7.8, relinked 20.2, link probability 6.3; silent relinked 24.8, link probability 6.7.

**D65 amendment 10 (2026-11-01; user: exclude dead graduates from recall). Bug found doing this; corrects am. 6–8.** The hidden-number test added the later records of trees already ≥ 5 in at the next visit to the candidate pool, which a real move would not have (2,880 false pool entries in normal plots, 3,408 after the move). Fixed by restricting the pool to hidden saplings. am. 9 and the am. 5 pseudo-move were built differently and are not affected. Moved-plot relinked values have no such pool and do not change.
- **Corrected table, % of saplings at A:** graduated relinked 16.6 / 17.0 / 15.6 (was 17.1 / 17.5 / 15.6); link probability 9.0 / 9.2 / 8.4; not graduated relinked 53.6 / 54.2 / 53.6; link probability 61.2 / 62.0 / 60.8.
- **By size (< 2 / 2–3 / 3–4 / 4–5 in), link probability:** normal 1.6 / 6.4 / 20.1 / 47.5; after move 1.8 / 6.2 / 19.7 / 47.5; moved 1.5 / 5.4 / 16.8 / 44.0.
- **Hard limits:** 16.6 → 15.3 → 15.2 → 15.2 (normal, true 9.9), precision 0.17 to 0.20.
- **Accuracy, out of fold on all plots, recall on graduates alive at 5 in (2,410 normal, 2,994 after the move):**

| Method | Precision normal / after | Recall normal / after |
|---|---|---|
| Relinked | 0.17 / 0.17 | 0.53 / 0.51 |
| p ≥ 0.3 | 0.62 / 0.64 | 0.48 / 0.48 |
| p ≥ 0.5 | 0.76 / 0.80 | 0.35 / 0.35 |
| p ≥ 0.7 | 0.85 / 0.88 | 0.23 / 0.24 |

  Recall at p ≥ 0.5 by size: under 2 in 0.06–0.08, 2–3 in 0.17–0.21, 3–4 in 0.37–0.38, 4–5 in 0.65–0.69.

**D65 amendment 11 (2026-11-01; user: train on normal and after-move plots together).** There was no need to keep the after-move plots out: five-fold cross-fitting by plot still scores every plot out of fold. Training pairs 56,087 (5,276 true). Calibration out of fold, normal / after: 0.15 → 0.15 / 0.15, 0.35 → 0.35 / 0.35, 0.62 → 0.63 / 0.64, 0.85 → 0.89 / 0.89.
- Graduated, link probability: 9.0 / 9.2 / 8.4 (unchanged). By size, moved 1.5 / 5.4 / 16.9 / 44.2.
- Precision normal / after, recall on live graduates: p ≥ 0.3 0.64 / 0.65, 0.49 / 0.48; p ≥ 0.5 0.77 / 0.79, 0.37 / 0.36; p ≥ 0.7 0.87 / 0.87, 0.25 / 0.26.
- Silent (all numbers hidden; 233,876 pairs, 13,282 true): link probability 7.0 vs after-move plots 6.5 (true 8.2) and normal KY + TN 6.3 (true 7.8).
- Keep this pooled model. Moved plots are the same plots as the after-move list, so it is also the closest training population.

**D65 amendment 12 (2026-11-01; user: stop trusting the numbers, recheck the whole issue). `retally_audit.py` plus `docs/RETALLY_AUDIT.json` are now the only source for these figures; they supersede the figures in am. 1–11.** New SQL implementation from PLOT and TREE, tested on hand-built plots with known answers and on 400 random matching cases against brute force. Tree chains break at a reused number (164 records).
- **New bug found:** equal-cost matches were broken by column order, and hidden debuts carry negative ids, so tie-breaking depended on the truth. Precision and recall of the plain relink moved in either direction depending on the order. Ties now use a seeded jitter and a hashed column order.
- **Corrections:**
  - 36,753 visits are CENTER, all MANUAL 1.0; one MANUAL 1.0 visit is not CENTER. "28,295" was only visits with a following visit.
  - 23,823 move visits in all; 13,737 have saplings on the old list.
  - Closures with neither size nor agent among saplings: 2,229, not 2,430, which counted all sizes.
  - Continuing at moves, alive: 5,016 ≥ 5 in, 3,069 saplings; 116 dead. The earlier 5,063 and 3,138 included dead.
  - Normal graduation one visit later, any status: 0.007 / 0.028 / 0.098 / 0.291 / 0.678; alive 0.007 / 0.026 / 0.094 / 0.252 / 0.508.
- **Table, normal / after / moved:** dead 29.0 / 28.0 / 27.4; lost 0.8 / 0.8 / 3.4; graduated true 9.9 / 10.3 / unknown; relinked 16.4 / 16.9 / 15.6; link probability 8.8 / 9.0 / 8.3; not graduated true 60.3 / 60.9 / unknown; relinked 53.8 / 54.3 / 53.6; link probability 61.4 / 62.2 / 60.9.
- **Accuracy, normal / after, precision then recall on live graduates:** relinked 0.19 / 0.18, 0.57 / 0.55; p ≥ 0.3 0.62 / 0.64, 0.44 / 0.43; p ≥ 0.5 0.76 / 0.79, 0.33 / 0.33; p ≥ 0.7 0.87 / 0.87, 0.22 / 0.23.
- **Silent:** relinked 24.8, link probability 6.8; normal KY + TN true 7.8, relinked 19.8, probability 6.0; after-move true 8.2, relinked 21.1, probability 6.2.
- **Reproduced unchanged:** the closure counts (60,585 / 26,445), agents, the no-candidate table within 0.2 points, move and break coverage, early mortality, all true outcomes.
- **Retired, not re-derived:** the placebo estimates of am. 1, 3, 4 (own subplot vs other subplots). The 24–30 % upper range for hidden graduates at 4.5+ in rests on those and should not be quoted. The curated-fate counts (all but about 10 of 26,445 censored; 125,816 dead sapling records) come from one query and were not rewritten.

**D65 amendment 13 (2026-11-01; user: did the link model condition on NIMIWAE's tree inputs?).** It did not. Added crown class and crown ratio at A and at the debut, damage at the debut, species, subplot basal area and stems, growth of the subplot's ≥ 5 in trees, stand origin, site class, forest type, stand age, BALIVE, slope, disturbance and treatment codes, L3. Not added: climate anomalies, aspect, physiographic class, sapling neighbour growth. Hidden trees contribute nothing after A.
- **Average precision, normal / after:** base 0.607 / 0.600; all inputs 0.626 / 0.615; context only 0.626 / 0.612; tree only 0.613 / 0.606.
- **Links, all inputs vs base:** p ≥ 0.7 precision 0.88 / 0.88 vs 0.87 / 0.87, recall 0.23 / 0.24 vs 0.22 / 0.23. Graduated unchanged (8.8 / 9.1 vs 8.8 / 9.0); moved 8.3.
- **Reading:** a small real gain, mostly from context. Use the full inputs. The remaining uncertainty is identity: most debuts come from outside the microplot and look like graduates.
- **Determinism:** rows are now sorted before matching and fitting; two full runs give byte-identical JSON. Before this, link accuracy moved by up to about 1 point between runs because SQL row order varied. am. 12 figures are replaced by `docs/RETALLY_AUDIT.json`: graduated relinked 16.5 / 16.9 / 15.6; not graduated relinked 53.7 / 54.3 / 53.6; accuracy p ≥ 0.3 0.62 / 0.64, 0.44 / 0.44; p ≥ 0.5 0.76 / 0.78, 0.33 / 0.33; p ≥ 0.7 0.87 / 0.87, 0.22 / 0.23.

## D66 — Natural ids and no row-order logic in the curation (user, 2026-11-01)
- **Request:** use natural unique ids, not CNs and not local ids, and do not rely on sorting.
- **Rules:**
  - One selection helper, `fia_ids.pick(df, key, by, which)`: the row of each key with the smallest or largest `by`. A tie is an error, never a coin flip.
  - Windows state their order: `.over(key, order_by=...)`. A frame's `.sort` is for storage and display only.
  - Ids are never positions: `cohort_id` is the cohort's natural key as text (was a row index offset per state).
  - CN appears once for plot chains, as FIA's claim about the previous visit, then chains run on natural visit ids. SUBP_COND_CHNG_MTRX and the quarantine check stay at the boundary. `curated_trees.CN` stays as an attribute.
  - Age-model order and draws use the natural record id, not CN. That order stays because binning and bootstraps in the fit are order-sensitive; it is an id order, not row luck.
  - NIMIWAE prep joins climate on (tree, MEASDATE), not a row number; area-dominant classes break ties by value.
- **Found and fixed:**
  - a cross-visit shift over CONDID in a diagnostic of `fia_curation_v3` that the lint missed (removed);
  - `cohort_id` as a row index;
  - `unique(keep=...)` with no order in `build_tree_trajectories`, `cohort_disturbance`, `cohorts_landis2`;
  - last-digit float differences in `curated_cohorts` and `curated_snapshots` from summation order, now rounded to 6 decimals.
- **Tests:**
  - `fia_truth_lint.py` gains L4 (no `keep=`, no unordered shift or cumulative window, no bare `.first()` in an aggregate, no row index) and catches `cond_id_cols`.
  - `fia_order_test.py`: steps 1–10 on a county, plain vs loaded trees shuffled and every table rewritten in random order after each step. GA 13:87 and KY 21:175: all 40 tables identical.
- **Consequence:** age-model bootstrap draws change with the id, so model ages move slightly. Full R4 rebuild goes to a separate folder and through the verifier before it replaces the truth DB.

**D66 amendment 1 (2026-11-01): full R4 rebuild with the revision, in `FIA/truth/r4_ids`; the live truth DB is unchanged.**
- **Verifier:** 213 passed, 0 failed, same 4 KNOWN cells within the drift guard ((j) FL 15+ −5.0, KY 5–10 −4.5). Full-region determinism was not rerun.
- **Against the current `FIA/truth/r4`:** curated_trees has the same 4,496,120 records and keys, same columns. Only age columns change, plus 12 last-bit floats in `subp_forest_subpcond_prop` (1e-16), a float sum still to round. Live model ages move 0.48 yr on average (−0.12 signed, 5.6 at most), from the new draws. Sim A rows −4,712 (−0.12 %), trajectories −4,688, Sim B −36, cohort_disturbance −6. Plot renumbering and remaps are identical.
- **`docs/RETALLY_AUDIT.json` final:** shuffled and plain runs byte-identical, with tree ids and no sorting. Relinked 16.4 / 16.9 / 15.6; probability 8.8 / 9.0 / 8.3. Accuracy normal / after: relinked 0.20 / 0.19, recall 0.60 / 0.58; p ≥ 0.3 0.63 / 0.64, 0.44 / 0.44; p ≥ 0.5 0.76 / 0.78, 0.33 / 0.33; p ≥ 0.7 0.87 / 0.86, 0.22 / 0.23. All inputs: average precision 0.629 / 0.620, p ≥ 0.7 0.88 / 0.88, recall 0.24 / 0.25. Silent unchanged. These replace the accuracy figures of D65 am. 12–13.
- **Next:** the closure fix (D65) needs another rebuild, so the live DB is replaced once, with both.

## D67 — CNs out of the curation: measurements (2026-11-01; applied, am. 2)
- **Previous visit:** natural (same plot key, previous annual visit) vs PREV_PLT_CN, 209,100 annual visits: 209,064 agree (155,413 same, 53,651 none on both sides); 33 link only (32 key changes), 2 differ (key changes), 1 natural only. All visits, periodic included: 343 differ, 4,062 link only, 3,611 natural only; plot numbers were reassigned at the periodic-to-annual change (guide §1.2.2), so natural matching across that boundary is not safe. Curation is annual only.
- **Previous status:** natural previous record's STATUSCD vs PREV_STATUS_CD, 3,659,053 records with a previous visit: 2,895,129 comparable, 0 disagree. 31,410 carry PREV_STATUS_CD with no previous record (new-number records at moves), 5 have a previous record and no PREV_STATUS_CD, 732,509 new trees. 47 Georgia records have a PREV_TRE_CN to another record of the same number at an older visit; status still agrees.
- **SUBP_COND_CHNG_MTRX:** used only to find condition resets, which set STDAGE eligibility and propagate to the age fit through the calibration rows. Steps 1–2 on GA 13:87, KY 21:175, TN 47:93 (11,847 live records):
  - no links at all: 30 of 56 resets, 296 records change eligibility; final ages change only in GA (mean 0.42 yr, max 11);
  - TREE.PREVCOND links: 52 of 56 resets, no new ones, 31 records change eligibility; final ages identical in all three.
- **Proposed:** natural previous visit and previous status; key changes found from tree evidence (27 of 29 accepted links, no false match); condition links from TREE.PREVCOND; CNs kept only for TreeMap and for TreeAge at load, and in the verifier as an independent check. Needs a full chain and verifier.

## D68 — INVYR is an id, not a time; annual dates (user, 2026-11-01)
- **Rule:** INVYR identifies a visit; ordering and intervals use MEASYEAR, MEASMON, MEASDAY only. Lint L5 rejects ordering or date comparison on INVYR.
- **Sites fixed:** `lineage_break_visits` and verifier n19 ordered by (MEASYEAR, INVYR); the retally detector, verifier and audit used INVYR as a date tie-break; the verifier's era tables binned on INVYR; plot location used it as a tie-break.
- **Effect:** none on annual ordering in R4: 155,416 consecutive annual pairs, 0 with date and INVYR order reversed, 0 on the same date, 42 in the same calendar year. MEASYEAR differs from INVYR on 80,117 of 209,100 annual visits. County row-order test still identical; the verifier's changed lines have not been rerun.
- **Dates (R4):** annual 209,100 visits: none lacks a year, month or day. Periodic 167,637: 7,507 lack year and month (4.5 %), 165,886 lack the day (99 %). All states: annual 92 of 1,256,461 lack a date. The guide says these fields "may be blank (null) for periodic inventory"; it does not rank their accuracy.
- **D67 caveat:** its all-visit comparison ordered by (MEASYEAR, INVYR) and covers periodic visits without dates, so those counts are rough. Annual counts stand. Its 27-of-29 tree search compared INVYR for "earlier"; to be redone with dates when implemented.

**D68 amendment 1 (user, 2026-11-01):** INVYR has two uses: part of the natural id, and ordering a plot's records chronologically. It is not used for modelling; any time a model sees comes from MEASYEAR, MEASMON, MEASDAY. Lint L5 now rejects time arithmetic on INVYR and allows ordering. The date-based orderings from D68 stay; the two orders agree on all 155,416 consecutive annual pairs in R4. INVYR ordering is the option for periodic records with no date.

**D67 amendment 1 (2026-11-01): rerun in `cn_audit.py` with visits ordered by INVYR (D68 am. 1); results in `docs/CN_AUDIT.json`.** R4 annual counts are unchanged. R4 all visits are replaced: 376,737 visits, 373,411 agree, 3 differ, 1,887 link only (1,751 periodic key changes), 1,436 natural only (1,338 across the periodic-to-annual change). All states, annual (1,221,386): 1,183,299 agree, 28 differ, 3,625 natural only, 34,434 link only, almost all a first annual visit pointing to a periodic one, which annual-only scope excludes. Previous status, all states: 10,262,768 agree, 124 disagree. Renumbered: R4 27 of 34 links, all states 34 of 45, no false match in either. Conditions: R4 124,288 of 212,549, dominant 120,275 agree (96.8 %); all states 410,429 of 985,921, 398,296 agree (97.0 %).

## D69 — Measurement dates are never ids (user, 2026-11-01; applied)
- **Rule:** stay with FIA's semantics. Ids are ids: a visit is (STATECD, UNITCD, COUNTYCD, PLOT, INVYR), a subplot adds SUBP, a condition adds CONDID, a tree adds SUBP and TREE. MEASYEAR, MEASMON, MEASDAY are the timestamp: ordering, intervals and modelling only, never a key.
- **Current state:** the curation breaks this. About 100 sites key on MEASDATE (joins, groups, partitions, unique subsets), heaviest in `build_tree_trajectories`, `fia_curation_v3`, `cohort_tracking`, `cohorts_landis`, `nimiwae_prep`. The count is a text search and undercounts multi-line keys. Ordering uses (`order_by="MEASDATE"`, `pick(..., ["MEASDATE"])`) are correct and stay. This text's "CLAUDE.md" note that MEASDATE is unique per visit describes the same habit.
- **Tables without INVYR:** `curated_cohorts`, `curated_cohorts_landis` (and `_stdorg`), `_simB`, `tree_trajectories`, `cohort_disturbance`, `procedural_breaks`, `cond_link`. Each gains INVYR as an appended column; phantom slots also need the prior visit's INVYR. `retally_audit.py` joins silent moves on a date for the same reason.
- **Expected effect on data:** none. (plot, MEASDATE) is unique across all 205,977 R4 annual visits in the truth DB, so dates and INVYR map one-to-one. Test: tables EXCEPT-identical to the current build apart from the appended columns.
- **Plan:** one pass with D65 and D67, ids first so that step can be checked as a no-change refactor, then the data changes; lint L6 rejects a date in a key.

**D69 amendment 1 (2026-11-01): applied, stage by stage.** Every stage, `nimiwae_prep`, `nimiwae56`, `retally_audit` and the verifier key visits by INVYR; dates stay for ordering, intervals, interpolation and modelling.
- **New columns:** INVYR on `curated_cohorts`, `procedural_breaks`, `tree_censor_events`; INVYR and PREV_INVYR on `cond_link`; `invyr` as the last column of `curated_cohorts_landis`, `_stdorg`, `_simB`, `tree_trajectories`, `cohort_disturbance`; `prior_invyr` on both phantom source tables; `invyr` and `dead_invyr` in the NIMIWAE frame. `disturbance_events` carries `event_invyr`.
- **Result of the no-change test, GA 13:87 and KY 21:175, steps 1-10:** all 40 baseline tables identical on the baseline columns. NIMIWAE `seq.parquet` and `bench.parquet` identical from old and new code on both counties (scheme r3, with climate). Verifier on GA: 151 pass, 1 fail, same as before the conversion except one label; the fail is the planted monotonicity check, which has no rows at county scope.
- **`natural_record_id` moved from date to INVYR, last and on its own.** `row_draws` hashes this id, so the bootstrap draws change and every model-imputed age moves. No record, age source or estage age changes. GA: 3,242 of 7,452 records change, mean difference -0.004 yr, median 0, 99th percentile 2.1, max 4.1. KY: 1,129 of 4,319, mean +0.024, median 0, 99th percentile 1.1, max 5.4. This is a new resampling, not a correction, and the baselines were refrozen after it. (Corrected below: the regional fit moved more, not less.)
- **Also changed:** `cohorts_landis2.py` lost its full build, which refused to run and is in git history, so the script only attaches. `add_climate` in `nimiwae_prep` mixed aggregates with columns under GROUP BY ALL, which fails on duckdb 1.5.4; the rewrite gives the same values on both counties. `nimiwae_prep` reads DESIGNCD by (plot, INVYR) with no aggregate.
- **New guards:** lint L6 rejects a date in a key across the pipeline, `nimiwae56` and the verifier (`date-ok` marks a nearest-in-time join or a date carried beside INVYR). The verifier checks one date per visit, dates following INVYR, and tree x invyr unique in `tree_trajectories`.
- **Left as dates on purpose:** the verifier compares its re-derived event dates with pipeline dates as values. `e.ev_md = m.nmd` is one such equality, and `age_imputation` compares record dates in time windows.
- **Not yet run:** `nimiwae56_verify` needs a `seq.parquet` built from the rebuilt DB, so its edits (`stand_totals` default key, the two merges, `dead_invyr`) are untested until then. `retally_audit.py` on R4 needs `procedural_breaks.INVYR`, so its join change has passed the fixtures only; the full run comes with the rebuild and must reproduce `docs/RETALLY_AUDIT.json`.

**D67 amendment 2 (2026-11-01): applied.** No pipeline stage reads PREV_PLT_CN, PREV_TRE_CN or SUBP_COND_CHNG_MTRX; lint L7 enforces it. `curated_trees.CN` and `product_visits.PLT_CN` stay as lookup attributes for TreeMap and for the verifier, and no logic uses them.
- **Plot renumbering:** `dbconn.build_plot_canon_map` finds key changes from tree records. A visit is an orphan when fewer than 90 % of its trees match its own key's previous visit of any type (at least 2 trees). It links to an earlier visit of another key with the same SUBP and TREE and PREVDIA within 0.05 in of DIA on at least 2 trees and 90 % of the orphan's trees, in the same state, earlier by date and INVYR, and after the orphan key's own previous annual visit. Ties are left unlinked.
- **Rule added during the test:** the first version found all FIA links plus 5 nationally (1 in R4), each on 2 of 2 trees and each a pair of keys still visited in alternation afterwards. A plot is in one key at a time, so a candidate's key may not be visited again before the orphan's key last is. This rule uses no tree count. After it, 36 links nationally, all of them FIA links; the 9 FIA links not found are the 9 that already failed the tree evidence, each with 0 pairs. R4: 29 of 34, as before, now including GA 13/2/87 146 -> 45 -> 146, which the first audit missed. Search time 4 s nationally. `plot_key_remap` is identical on its keys, with reason `tree_evidence`.
- **Conditions:** `cond_link` is built from TREE.PREVCOND with `prop` = remeasured trees on the link, on natural previous visits. A condition with no remeasured tree has no link, so rows fall from 481 to 236 (GA) and 206 to 137 (KY). 235 of 236 and 137 of 137 rows are also in FIA's matrix.
- **Effect:** GA 13:87 and KY 21:175, steps 1-10: no record, `estimated_age` or `age_calc` changes, and Sim B is identical. Reset flags and STDAGE eligibility move: `stdage_eligible` on 28 and 3 records, `age_from_stdage` on 39 and 3, `is_reset` on 3 and 12. `tree_trajectories.age_stdage` changes on 58 and 8 rows. Verifier: same results before and after on KY; GA 151 pass; the remaining fails are county-scope (no planted rows, TreeAge mapping needs a state fit).
- **Changed from the proposal:** PREV_STATUS_CD stays. It is an FIA field, not a CN, it agrees with the natural previous status on all comparable records, and it also carries the 31,410 records with no previous record at moves. `prev_tre_cn` is dropped from `curated_trees`; the verifier reaches it through FIA's TREE.
- **Verifier as the independent check:** n6 compares the natural result with FIA's PREV_PLT_CN chain under its own evidence test, and now reports `cond_link` against the matrix.
- **Not yet applied:** TreeAge still loads by CN (allowed). `fia_truth_assemble` still converts raw PREV_PLT_CN to natural ids for the `raw` schema (allowed, cn-boundary).

**D65 amendment 14 (2026-11-01): closure fix and the move rule applied (am. 2, items 1 and 4 of the first proposal).**
- **Closures with an agent:** an RC8 closure of a tree alive at the previous visit, with AGENTCD, is now a dead or cut record in `curated_trees` (AGENTCD 80 is STATUSCD 3, the rest 2; `closure_dead`). It has no size. It is no longer a censoring event, so fate, death cause, cut events and disturbance follow from the normal paths. The date is the visit, like any dead record; MORTYR is not read.
- **Sized closures:** the tree stays censored, and `tree_status0_events` keeps the size (`closure_kind` = `sized`, DIA, HT, ACTUALHT, TPA_UNADJ, TREECLCD). It is deliberately not a row in `curated_trees`: that keeps it out of every live total, so Sim A and Sim B stay one list per visit. The NIMIWAE frame carries it as `s0_dia`, `s0_ht`, `s0_kind`.
- **Unknown closures:** censored, `closure_kind` = `unknown`.
- **Moves:** `procedural_breaks.is_microplot_move` is read from MICROPLOT_LOC, CENTER at the previous sampled annual visit and OFFSET at this one. (Sampled visits only: 113 plots moved during a nonsampled visit, and the first regional build flagged those on the nonsampled visit, which has no curated row.) A move that the closure and unrecorded detectors missed is a new row of kind `move`. Unrecorded saplings at those visits are censored, and phantoms do not cross them. The two detectors stay for breaks that are not moves.
- **Stand tables:** one list per visit needs no new code, because closures are not live rows and phantoms do not cross a move. Verifier checks hold.
- **Effect, GA 13:87 / KY 21:175, steps 1-10:** no live record, DIA or `estimated_age` changes. Closure dead records 68 (29 cut) / 8 (4 cut). `censored_procedural` trees 164 to 96 / 27 to 19, and dead plus cut rise by the same count. Breaks 23 to 56 / 11 to 18, all new ones moves. Tree phantoms 444 to 417 / 368 to 351. Sim B rows identical; `procedural_break` changes on 81 / 76 rows, and `subp_has_dstrb` on 10 rows in GA. Drops: 645 and 152 rows before and after.
- **Verifier:** re-derives closures and moves from raw (`rm`, CLOSURE_RAW) in n17, n18, n20, n21, n23. GA and KY give the same results as before the change. Only the county-scope checks fail: no planted rows in GA and KY; KY needs a state TreeAge fit.
- **Not applied here, belongs to the NIMIWAE retrain:** the no-candidate signal under 4 in and the link weights of am. 1, 4 and 13. They are frame inputs, and the sampled draws are untested. E1 (no FALSE labels on the spot before a move, item 2) stays the user's decision.

## D70 — NIMIWAE predicts age jointly with measured ages (user, 2026-11-01)
- **Design (user):** NIMIWAE and age modelling are not separate; they constrain each other. Each tally tree has one birth date, so its predicted age advances exactly with elapsed time. A tree predicted 12 yr old at a visit cannot be established more than 12 yr back, which bounds the E1 slots. Soil is an input.
- **Age targets (user):** source measurements only: SITETREE.AGEDIA, TOTAGE, BHAGE. STDAGE and estimates are never targets or inputs.
- **Data (user):** RSCD 22 and 26 tally ages are used for this model. R4 curation and products stay R4-only; those records are loaded for the model and are not curated into a truth DB.
- **Site trees tied to tally records (user):** usable as an extra anchor if the link is reliable. `age_anchor_audit.py` measures it. **Bar, set before the first run:** a tier needs estimated precision >= 0.95 by the DIA-shift placebo, and dominant or codominant share well above placebo. Ages are never used to choose or score a link.

**D70 amendment 1 (2026-11-01): `age_anchor_audit.py`, `docs/AGE_ANCHOR_AUDIT.json`.** R4 annual, 78,366 site-tree rows that are not carried forward.
- **Links:** by estimated precision, DIA only 0.826 (28,014); + SUBP 0.944 (9,876); + height within 5 ft 0.888 (26,639); both 0.959 (9,776). Added after the first run: exact height 0.984 (24,718); SUBP and exact height 0.994 (9,565).
- **The bar is not met as written.** The crown-class clause fails on every tier: dominant or codominant share is 97-98 % on real links and 96-98 % on placebo links, because any tally tree within 0.5 in of a site tree's size is already large. The clause does not discriminate. It is not dropped or replaced without the user; no link is used yet.
- **Exact height, a diagnostic added after the first run:** among DIA-only links 88.2% have the site tree's height exactly, against 8.0% of placebo links.
- **Coverage, RSCD 22 and 26, annual, live:** TOTAGE 127,683 records, of which 36,230 are 1-3 in, 6,979 are 3-5 in, 9,141 overtopped. BHAGE 521,650, of which 20,283 are 1-3 in, 25,084 are 3-5 in, 39,666 overtopped. No age under 1 in.
- **Repeat ages, RSCD 22 only:** TOTAGE 47,386 pairs, 96.1 % step within 1 yr of REMPER; BHAGE 77,153 pairs, 96.4 %. Median step and REMPER 10 yr. Under 1 % go backwards. Some of these may be computed by adding the interval rather than re-cored; the audit cannot tell.

**D70 amendment 12 (2026-11-02): age comes from a direct model; the joint model carries it as a true latent.** Replaces the growth curve, vigour and record likelihood of am. 2-11, kept in `nimiwae70_curve.py`.
- **Why:** d70b (400k trees, 12 epochs) scored G1 MAE 18.8 / bias +7.2 yr, with a tail to 754 yr and slow growth read as age (r -0.72). Inverting a size curve cannot tell slow growth from youth.
- **Gate, set before any joint work:** if a direct model cannot approach the current ages' G1 MAE of 9.4 yr, stop before GPU time. `nimiwae_age_direct.py`, TRAIN records only, scored on VAL. Current ages 9.40 / +0.18 (fitted partly in sample). Chapman-Richards 17.1 / +0.06. `f` 9.30 / -0.63, coverage 0.808. Gate passed. `f+g` 9.13 / -1.17 is not used: growth needs a later visit, so it could read a hidden record, and only western tally records train it.
- **Double check, gate blind spot:** the gate scored R4 only on site trees, all >= 5 in. Only 2.4 % of R4 sapling records are species seen under 5 in in training, and R4 temperature (12.0-21.9 C) sits mostly above the western range (1.0-13.7 C), so saplings are extrapolated. Planted stands' field age is the only outside check: a diagnostic, never a target or input. On VAL `f` ran +7.2 yr at 1-3 in and +7.7 at 3-5 in, coverage 0.15 and 0.20.
- **Adopted `f+p`: `f` plus stand origin**, `STDORGCD = 1` from the record's own condition at that visit, a field observation and not an age estimate. **G1 8.88 / -0.71, coverage 0.824**; G2 site -0.01, BHAGE +0.49, TOTAGE -0.54, coverage 0.825-0.826; crown -0.7 to +1.8; G3 +0.01; largest prediction 112 yr. Planted field-age bias by DIA class, 1-3, 3-5, 5-7, 7-9, 9-15, 15+ in: +3.2, +3.3, +2.5, +1.3, +1.2, +6.8 yr; coverage 0.38, 0.41, 0.53, 0.65, 0.79, 0.76.
- **Known limit, not fixed:** planted R4 saplings stay about 3 yr old against 7-10 yr field ages, with intervals too narrow, and natural R4 saplings have no check at all. Widening sigma from field age would use STDAGE as a target, so it is not done. `transfer_current` in the report is near zero by construction, because the current ages were trained on STDAGE: it is no independent reference. `nimiwae70_eval.py` reports `planted_field` for the joint ages on every run. Pre-registered: this is a reported diagnostic, not a bar, until the user sets one.
- **Model:** `log a_l = af_mu + af_sd z0`, `z0 ~ N(0, 1)` by fixing that prior dimension, at the tree's last visible live record. The unborn term uses the same soft step as the gate, so it reaches z0 (the hard mask gave z0 no gradient). `af_mu`, `af_sd` are per-slot columns of `seq.parquet`, fixed, on the total-age scale. Train plots use the fold that left them out, so a frame tree never sees its own age record. Exact steps, born gate, unborn term, E1 mask and soil statics stay.
- **Options rejected:** a penalty on `log a` from a head on z. It maximises at `a = af_mu`, so the model could collapse age to a point and intervals would be false (found while wiring it; the same reason vigour needed a standardised z0, am. 8). A separate `bhead` and any learned scale.
- **The decoder never reads z0**, so size paths cannot trade growth against age. They meet only through the born gate and the unborn term. The encoder reads `af_mu`, `af_sd` so it knows how close a tree sits to its birth limits. Age off reads neither.
- **Bars:** thresholds of am. 4 unchanged. G1, G4, G5, G6, G8 score lineages. G2 and G3 use western tally records, which have no lineage in the R4 frame, so they stay at record level on `f`: a change of where they are measured, stated here before the run. Pre-registered for this run: G1 MAE <= 9.4 on the joint ages; the joint must not be worse than `f+p` alone on G1.
- **Known limit:** measured ages reach the joint model only through `f`. Site-tree links are not used as anchors; that decision stays open. Ages at the frame's site trees therefore cannot beat what `f+p` and the birth limits give.
- **Verification:** `nimiwae70_verify.py` 34 / 34, three on the real frame (prior slot is the last visible live record, no hidden slot feeds it, age steps equal dates to 0.0000 yr). 3,729,318 of 3,729,318 real slots have a prior; median age 29.0 yr, median sd 0.282. Two identical site-tree rows naming different conditions keep one row, origin unknown (1,821 rows): `age_rec` keeps its 617,782 rows, no row changed.
- **Run:** Adam with OneCycle, as d70b, so the comparison changes one thing. Schedule-Free stays a separate test.

**D70 amendment 13 (2026-11-02): the am. 12 run; the prior moves to the first record.** `d70p`, 400k trees, 12 epochs, Adam, VAL, `d70p_report.json`, `nimiwae70_prior_read.py`.
| Bar | Threshold | d70p | Result |
|---|---|---|---|
| G1 linked trees | MAE <= 9.4; bias <= 2; not worse than `f+p` 8.88 | 11.80; -3.28 | **fail** |
| G4 seeds | <= 0.2 yr | 0.135 | pass |
| G5 coverage | 0.75-0.85 | 0.709 | **fail** |
| G6 size, E2, E3 | size <= 5 % worse; Brier <= 0.005 worse | 7.5 % better; +0.0002; +0.0003 | pass |
| G8 E1 | >= 0.005 better | 0.0126 better (0.0438 vs 0.0564) | pass |
- **Cause of G1, measured with no lineage model:** `f` is not time-consistent. Its age rises 0.52 yr per year across VAL trees (0.64 on the G1 trees). Reading it at the last record and subtracting elapsed time gives 11.35 / -3.24 on its own; the joint gives 11.81 / -3.09 on the same scoring, so the joint added 0.2 yr and did not cause it. This was a wiring error of am. 12, not a failure of the birth limits.
- **Readings, G1 trees:** current 9.40 / +0.18; at the scored record 8.88 / -0.71; last 11.35 / -3.24; mean of implied births 9.21 / -1.25; **first 8.24 / +0.25**.
- **Scored record left out**, so a reading cannot win by being the scored record: from an earlier record 8.53 / +1.23 (bias +0.88 at gaps to 7 yr, +2.02 past 12 yr); from a later record 12.12 / -5.36 (-2.41, then -10.17); mean of the others 9.74 / -1.64.
- **Decision: read the prior at the first visible record.** The bias stays small over long gaps. `mean_birth` is rejected: it mixes in the backward reading and fails the 8.88 clause. A pace correction to `f` is rejected: it adds a fitted step without evidence the first record needs one.
- **Consequence:** no visible record can fall before birth, so the born gate acts only on pre-debut slots, as the user's bound asks.
- **Costs, stated before the run:** chosen on VAL, so TEST stays untouched for the final check. Planted field-age bias worsens at mid sizes: 1-3, 3-5, 5-7, 7-9, 9-15, 15+ in go +2.6, +2.4, +1.3, +0.7, +1.6, +6.5 at the last record to +3.6, +3.9, +2.9, +2.9, +2.8, +4.2 at the first. Prior coverage on G1 trees is 0.777, and d70p lost 0.08 between prior and joint, so G5 may fail again.
- **Bars unchanged.** The next run is `d70r`, not `d70q`; see below.
- **Undertraining (user asked), and the G6 pass was overstated.** All 12-epoch runs end with the loss still falling and ESS near 7 of 32. Two age-off runs with the same settings gave size MAE 0.161 (d70b) and 0.178 (d70p), a 10 % gap, so the 7.5 % G6 gain cannot be read as an effect of age. Age-on seeds agree more closely: 0.164 and 0.161, E1 0.0436 and 0.0405. Evidence on the age-off side is one pair only.
- **Accidental cross-check, `d70p_trained_last_read_first.json`:** the d70p models scored after the change, so trained with the last-record prior and read with the first. Not a valid run, because the encoder never saw the first-record prior; a preview only. It shows G1 near the first-record reading, and G5 0.704 against 0.777 for the prior alone, so the joint still narrows intervals. Low ESS would do that: few effective draws give narrow weighted quantiles. That is a hypothesis, tested by the longer run.
- **Decision: `d70r`, 24 epochs, with a second age-off seed**, so G6 and G8 are read against seed spread on both arms. G1 is not expected to change much, because it is set by the prior. Epochs change together with the read-out, which is acceptable: `nimiwae70_prior_read.py` already isolates the read-out without training. Options rejected: 12 epochs (G5 and G6 stay unreadable), more K before more epochs (costlier and untested here).

**D70 amendment 14 (2026-11-03): `d70q` and the exact age posterior.** `d70q`, 400k trees, 12 epochs, Adam, VAL, first-record prior.
| Bar | Threshold | d70q, importance draws | d70q, exact posterior | Result |
|---|---|---|---|---|
| G1 | MAE <= 9.4; bias <= 2; not worse than `f+p` 8.88 | 8.76; +0.34 | 8.25; +0.25 | pass |
| G4 | <= 0.2 yr | 0.067 | 0.0001 | pass |
| G5 | 0.75-0.85 | 0.706 | 0.772 | pass |
| G6 | size <= 5 % worse; Brier <= 0.005 worse | 3.0 % better; +0.0002; +0.0002 | unchanged | pass |
| G8 | >= 0.005 better | 0.0126 better | unchanged | pass |
- **Cause of the G5 failure, measured:** on the 3,711 G1 trees with no slot before the first record, neither limit can act and the decoder never reads z0, so the exact posterior is the prior. Importance draws moved them by 0.24 sd on average with correlation 0.000 to the true error, coverage 0.806 to 0.748, MAE 8.62 to 8.99. Sampling noise, so not a training or model problem at the age level.
- **Fix: `age_posterior`, a grid on z0 with the rest of the model scored once.** No retraining. Those 3,711 trees now equal the prior exactly. Bars unchanged; only the estimator of the reported age changed, for a measured reason, and it is the exact answer of the same model. The am. 13 hypothesis that ESS drove G5 holds; the remedy differs.
- **What the exact posterior also shows:** the birth limits barely move age. On the 478 G1 trees with earlier slots the median moves 0.03 sd. So joint ages equal the direct model's on these trees, and the gain from D70 is E1 and existence, not age accuracy. G4 passes trivially for the same reason. Those 478 trees have prior coverage of only 0.55, unexplained.
- **Open:** `sample_lineages` and `impute` still use importance draws, so cohort products and E1 carry the noise in age. They need the grid before the ages reach curation. Planted saplings are unchanged: bias +3.6, +4.0; coverage 0.34, 0.33.

**D70 amendment 15 (2026-11-03): cross-validation replaces the 24-epoch run (user).** `nimiwae70_cv.py`, `nimiwae70_score.py`, `nimiwae70_refs.py`. The user pointed out that small deviations are expected after short training and worried about overtraining from a longer run.
- **Design:** 5 folds by plot on TRAIN only, the D54 crc32 rule. VAL carried design choices and is excluded, TEST stays untouched. 10 % of the fitting plots are a monitor, never trained on or scored. Age on and off per fold, 400k trees.
- **Schedule-Free AdamW, 36 epochs, scored at 12, 24, 36.** Averaged weights can be read at any epoch, so epoch 12 of a 36-epoch run is a real model and no decay schedule is tied to length. Replaces separate runs per length. Adam with OneCycle rejected for this: its mid-run weights are not a finished model.
- **Overtraining:** `curve.json` holds the bound on fitted against monitor trees every 2 epochs. It is read directly, not inferred from one end point.
- **Prior on held-out plots:** train plots use the 2-fold out-of-fold `f+p`, so a plot's own age records never set its prior. That model saw half the records, so scores may run slightly worse than the full model's. The bundle reads refs from parquet and needs no database.
- **Bars:** am. 4 thresholds, pooled over folds. The "not worse than `f+p`" clause reads `f+p` at the scored record, as registered. G4 is not rerun: it needs two seeds, and with the exact posterior it passes trivially.

**D70 amendment 16 (2026-11-03): semantics review, four fixes (user asked for a code read, then "fix all").**
- **Breast height (changes the model).** A tally tree's DIA is measured at 4.5 ft, and the age targets define total age as breast-height age + l0 (2 yr softwood, 5 yr hardwood). The gate allowed tally size from germination on. It now needs `a_t - l0 >= 0`: P(exists) = P(size step) * sigma(KAPPA_B (a_t - l0)), and `born` in sampled lineages means past breast height. l0 per tree from `sftwd_hrdwd`, the same values as the targets. Expected effect: the limits bind 2-5 yr earlier, so they may move age more than the 0.03 sd of am. 14.
- **Short-tree term is a mixture (changes the model).** Was P(unborn) * log P(below level), a geometric blend. Now log[P(at BH) + P(not) * P(below level)], the likelihood of the two cases. The two agree outside the half-year step.
- **No-prior fallback** anchored at the last visible record, the reading that failed in d70p. Now the first. No effect on this frame: every tree has a prior.
- **E1 mask** took a tree's debut from hidden records too, so a hidden record could decide which labels drop in a benchmark. Now visible records only. No effect on training frames, which have no hidden records.
- **Runs:** the two model changes act only when age is on. Age off is unchanged, so its am. 15 checkpoints are rescored with the fixed benchmark code, not retrained (`nimiwae70_cv.py --rescore`; tested: a rescore reproduces the training-time scores exactly). Age on is retrained, 5 folds, same settings, into `out/cv16`. Bars unchanged.
- **Checks:** `nimiwae70_verify.py` 47 / 47 (the gate against the written formula, the mixture against a hand formula, no penalty past breast height, hardwoods held longer, fallback anchor on 739 trees without a prior, l0 values, E1 mask on visible records).

## D72 — One definition per concept: shared visit and tree-end tables (user, 2026-11-03)
After the code-read review (`docs/SEMANTIC_REVIEW_2026-11-03.md`) the user asked whether refactoring would make such issues easier to spot, then: "go ahead with the refactor plan". Work log: `docs/REFACTOR_2026-11-03.md`.
- **Why:** four of the five medium findings were one concept implemented in several places that drifted (a tree's end classified four times with hand-kept string lists; lineage breaks known to the tree split only; the frame built from a downstream product).
- **Shared rules:** `fia_rules.py` (disturbance definition, cut reasons, tally split DIA, end kinds); stages import, none restates.
- **plot_segments / visit_status** (step 1): a plot's lineage segment starts at its first annual visit and at KINDCD 1 / 3 or a DESIGNCD change, ordered by date then INVYR. visit_status = the scaffold with forest shares, segment and microplot move. Tree numbers, frame spans, phantoms and the frame's slots never cross a segment start. The integer sim_year axis still spans segments: it is only an axis, and every quantity on it is segment-bounded. Option rejected: new subplot keys per segment (would change every consumer's key).
- **tree_end** (step 1): one row per tree, `end_kind` in alive / death / cut / inferred_removal / diverted / censored, `end_reason` (= final_tree_fate), `cause`, `death_kind`, end visit. Rules as before except:
  - **C3:** a tree alive at its last record is an inferred removal only if a later visit of its own segment had forest in its own tally area (microplot if last DIA < 5 in, else subplot); the removal is dated at the first such visit. With no such visit it is `censored_unobserved`. A partly forested tally area counts as sampled (the spot may be on either part; the frame's sampling probability handles it). Option rejected: requiring a fully forested area (would censor real removals on mixed subplots).
  - **C1:** the next visit starting a new segment gives `censored_lineage_break`.
  - **C7:** a cut record on land leaving forest (`diverted_landuse` with a record) is `end_kind` cut, cause cut. A live tree whose land left forest is `diverted`, no cause.
- **Consumers:** final_tree_fate, trajectories' terminal_fate / death_cause, `disturbance_events` (so `subp_has_dstrb` and the Sim B drops), and the frame read tree_end.
- **Frame (C8, C2):** real slots = every curated live record (STATUSCD 1, TPA > 0), aged or not; move masking by the latest move at or before the tree's debut. An end in tree_end before the tree's last live record (a data error the misrecorded-death rule misses) falls back to the first dead / cut record after it, as before.
- **Model (M1):** no short-tree factor; the design rule's "sampled, no record" term is log(1 - p_s g_t sigma(x_t)), g_t = P(at breast height). The observation model is listed once in the `nimiwae70` docstring.
- **Checks:** verifier n20 re-derives the end rules independently (segments from raw PLOT); n27: no phantom on another segment; audit F15-F18: every live record a real slot, every slot in its tree's segment, inferred removals where the tally area was sampled, cuts end as cuts in the frame.
- **Rebuild:** R4 into a new truth DB (`FIA/truth/fia_truth_r4_d72.duckdb`); the live DB stays until the regression is read.
- **Measured on R4 (rebuild 2026-11-03; `docs/D72_REGRESSION.md`, `fia_truth_d72_regression.py`).** Verifier 217 / 217, lint clean, audit 51 / 51 (F15-F18 pass; 2 trees end on the dead-record fallback, F18b).
  - curated_trees: every record and every column identical; final_tree_fate identical for every tree.
  - C1: all 2,001 segment starts are KINDCD 1 re-installations (no KINDCD 3, no DESIGNCD change). FIA closes every tree alive before one (mostly RECONCILECD 9), so no tree ends `censored_lineage_break`. Effect = slots and phantoms on the earlier segment: 17,315 trajectory phantoms, 1,109 Sim A / stdorg cohort phantoms (1,491 tree-pass sources), 41,910 frame slots (21,213 pre, 20,697 post). Knock-on: trajectories' plot / subplot visit counts on 790 / 2,083 rows, `land_use_4way` on 2 plots (a mode over trajectory rows), cohort_disturbance +8 full removals.
  - C3: 21 inferred removals before and after; none becomes `censored_unobserved`. The frame now dates them at the visit that sampled the spot.
  - C7: no frame cause changes: every land-clearing cut record in R4 carries AGENTCD 80.
  - C8: 0 (curated live records = trajectory real rows = 3,729,318).
  - C2: no E1 mask changes beyond the removed slots.
  - subp_has_dstrb unchanged on every subplot (Sim A and Sim B).
  - The review overstated C3, C7 and C8 for R4; they stay fixed so other regions or later data cannot hit them.
- **Next run:** `FIA/nimiwae_r8/d72`, both arms retrained (the frame changed), `out/cv72`; the age-off checkpoints of `out/cv` are not reused.

**D72 amendment 1 (2026-11-03): four fixes from review round 3** (`docs/SEMANTIC_REVIEW_2026-11-03.md`, round 3 and its double-check; user: "apply the fixes first", before cv72).
- **Tree split on a segment change** between two records of the same number, not only on a record AT a start: 1,100 of the 2,001 R4 starts are on nonsampled visits, where no record sits. 0 R4 trees affected (FIA renumbers at re-installation); the verifier's independent split re-derivation uses the same rule.
- **Frame ends from tree_end only.** The fallback to the first dead record after the last live one read misrecorded deaths and ended 2 diverted trees as deaths; no tree_end end precedes a live record, and `load54` now refuses a DB where one does. Audit F18b: every frame end is the tree_end end.
- **The age prior reads the record's own condition origin** (`stdorgcd_own`), as the age records carry it; the subplot's area-dominant origin differed on 5,223 trees (0.31 %). Audit F19.
- **The end benchmark's cut truth comes from `end_cause`**, not the fate list plus AGENTCD (identical labels in R4; one definition).
- **Withdrawn after the double-check:** R2 (the E1 mask in benchmarks: every benchmark either drops all pre-debut FALSE labels or never hides the debut) and R4 (the unobserved rule is the correct conservative reading; 0 trees).
- **Rebuild:** the first D72 outputs are kept as `FIA/truth/fia_truth_r4_d72am0.duckdb` and `FIA/truth/r4_d72am0` for the am. 0 vs am. 1 regression; the new build replaces `fia_truth_r4_d72.duckdb`.
- **Measured (am. 0 vs am. 1, `docs/D72_AM1_REGRESSION.md`):** truth DB identical on all 48 shared tables except run metadata; 0 records changed tree id (the 4 'visit' splits in GA meet the dead / new-tree rules too, in both builds). Verifier 217 / 217, lint clean. Frame: identical slots; 2 trees lose their (wrong) death end; the age prior changes on 10,994 real slots of 7,348 trees (mean |change| 6.7 yr, max 38 yr; more than the 5,223 first-record estimate because later records differ too); prior G1 8.877 -> 8.867. nimiwae70_verify 48 / 48, nimiwae56_verify 64 / 64, audit 53 / 53 (F18b, F19 new). Bundle rebuilt (seq md5 0b63609e), out/cv72, both arms. The am. 0 frame is kept as `FIA/nimiwae_r8/d72am0`.

**D70 amendment 17 (2026-11-03; user): the site-tree link rule for age anchors.** Closes the link-bar question left open in am. 1.
- **Rule:** a SITETREE record is tied to a tally record when they share the visit (plot, INVYR), CONDID (within the visit), SPCD and DIA to 0.1 in, one-to-one both ways, with **exactly the same HT**, and SITETREE.SUBP is either **equal to the tally SUBP or blank**. A recorded SUBP that differs excludes the link.
- **Measured (R4, annual, AGEDIA > 0, carry-forwards removed; 78,366 site trees, 19,027 with a SUBP):** 9,565 links with SUBP equal + 14,984 with SUBP blank = **24,549 anchors**; 169 conflicting-SUBP links excluded (26 % planted, 53 % loblolly, against 22 % / 44 % for SUBP equal); the within-5-ft tier (1,921) excluded. Exact-height placebo precision 0.984 (SUBP equal 0.994).
- **Why blank counts:** recording SITETREE.SUBP ("core optional" in the User Guide) is a state or crew practice (AL 256 equal vs 3,673 blank; MS 933 vs 211), and only 1.1 % of exact-height links without a match carry a SUBP that disagrees, so a blank is a missing field, not a mismatch.
- **The crown-class clause of am. 1 is not used:** it does not discriminate (dominant / codominant share 97-98 % on real links, 96-98 % on placebo links, because any tally tree within 0.5 in of a site tree's size is already large).
- **Coverage, stated:** about 23 species, mostly commercial timber (top 5 species 68-75 % of links, loblolly 32-44 %), 16-17 % under 9 in DIA. The anchors inform the timber end of the age-growth relation; saplings and minor species inherit it only through features and the latent.
- **Use:** these links are the measured-age observations the joint model was designed around (D70 design: "constrain each other"; am. 12 removed the record likelihood together with the growth curve). How they enter the joint likelihood is D74.

## D74 — Measured-age anchors, a data-calibrated age-vigour coupling, and method-aware height (user, 2026-11-03; recorded before any code)
User: anchors as joint-likelihood observations (the D70 design, "constrain each other"; am. 12 dropped the record likelihood together with the failed growth curve), plus "coupling age and vigour" so species without anchors are constrained too; "think this thoroughly first, identify the weaknesses and looseness, assess things from data"; then "go ahead".

**Evidence (2026-11-03, read-only on FIADB; scripts in the session scratchpad, numbers here):**
- **Growth carries modest age information beyond the direct prior.** 10,091 am. 17 anchors with an increment (PREVDIA, REMPER): out-of-fold by plot, prior recalibrated 9.45 yr MAE; + log DIA growth rate 8.76 (natural 10.63 -> 9.94, planted 4.71 -> 4.02), bias unchanged. Coefficient on log rate given the prior **-0.18** (residual log sd 0.272 -> 0.248); "age = size / rate" would be -1.
- **The coupling fades under suppression** (western BHAGE, 229k trees >= 5 in): coefficient on log rate -0.43 to -0.46 for crown classes 1-3, -0.27 intermediate, -0.20 overtopped; R2 with rate 0.59-0.70, 0.36, 0.22. The anchors are 90 % codominant, 40 % of frame trees are intermediate or overtopped.
- **Coverage:** 57 % of frame trees have >= 2 measured DIA (saplings 43 %, overtopped 48 %); the 9 main anchor species are 54 % of frame trees; anchors are 84 % >= 9 in.
- **PREVDIA pitfall:** at R4's first annual visit (MANUAL 1.0) PREVDIA mostly equals DIA (GA 1997 81 %, NC 2002 79 %; later visits 4-5 %). It is not a measurement there. Nothing here uses PREVDIA; rates come from consecutive annual DIA in the frame.
- **History that constrains the design:** a soft age-size curve (am. 3, 9, 10) failed (G1 18.8); a free vigour absorbed size (am. 7); a learned width collapsed (am. 9); D56 process noise was calibrated but did not move E1; am. 3 (user): no structured growth.

**Options considered for the coupling:** (a) a learned prior p(vigour | age, x): two latents traded off freely, weakly identified; (b) structural "size = integrated growth" (anchored struct ODE / SDE): over-couples about 5x against the data, conflicts with am. 3, large build; (c) **the chosen one: the age prior shifted by the tree's latent growth rate with strength and width fixed from data, outside the joint.**

**Design.**
1. **One link rule.** `site_links()` in one module implements am. 17 (visit, CONDID within the visit, SPCD, DIA to 0.1 in one-to-one both ways, exact HT, SITETREE.SUBP equal or blank). The audit, the G1 truth set and the anchors all call it (the G1 set used its own exact-DIA-and-HT query without the SUBP rule). G1 is reported on the new set and, for continuity with cv72, on the old one.
2. **Anchors as observations**, fit plots only (never held, monitor, VAL or TEST plots): at the linked visit t, log AGEDIA ~ N(log(a_t - l0), S_ANCHOR), S_ANCHOR = 0.10 fixed (ring counts; sensitivity 0.05 / 0.20 reported). AGEDIA is a breast-height age, so it constrains a - l0, the same quantity as the gate; l0 stays 2 / 5 yr until the R4 l0 prior is decided (open, see the l0 discussion; the validated quantity is breast-height age).
3. **Age-vigour coupling in the prior:** log a_l = af_mu + delta_c (rho - m_c) + af_sd' z0, z0 ~ N(0, 1) as now.
   - rho = the tree's latent log DIA growth rate (in / yr), mean over its visible real intervals of the decoder's path; defined only with >= 2 visible measured DIA records, else no shift. Hidden visits stay hidden (benchmarks unchanged).
   - delta_c, m_c and the width factor af_sd' / af_sd are **fixed, not learned in the joint**: calibrated per CV run on that run's fit-plot anchors (log total-age truth, AGEDIA + l0, regressed on af_mu and the log observed rate from consecutive frame DIA: the prior's own space, so the shift and the width factor apply to log a directly; m_c the class's mean log rate, so the mean shift is 0 and the prior's level is unchanged), crown class c of the record at la. Classes 1-3 from the anchors; intermediate and overtopped = the anchor value times the western ratios (0.61, 0.43), because the anchors hold 2.3 % of them.
   - **No shift below 5 in DIA at la** (no R4 sapling has an age; the IW 1.0-2.9 in TOTAGE saplings test whether a sapling coupling exists before one is added).
   - **Two-stage refit, once:** after training, delta_c is refitted on fit-plot anchors with the model's posterior latent rate (denoised, so the raw-rate value is attenuated). The refit and the retrain with it are pre-registered as one step, not a search.
   - The decoder still never reads z0; the exact grid stays exact (the prior term varies along the grid, the decoder is cached; rho comes from the cached path).
4. **Height measurement model.** HTCD joins the frame. Log HT residual: Student-t, nu = 4 fixed, scale learned per class: measured (1) and null; visual (2, 3). HTCD 4 heights are masked (they repeat the previous height: median change 0.0 ft, ratio 1.000). The latent height stays monotone; a broken top is not a decoder input (B10: no tree-own records on the generative side); its effect on growth comes through z, as for the broken-top flag. Height residuals after a break are reported.
5. **Unchanged:** the direct prior (`f+p`, af_mu / af_sd), flexible growth, the gate, the D72 observation model, process noise off, Gaussian q by default (D73 flow optional).

**Checks, set now. D74 replaces cv72's model only if all pass (same folds, frame and seed as cv72):**
- **G1** (held plots, am. 17 set): mean MAE at least 0.2 yr below cv72's on the same trees, no fold worse by more than 0.2; |median bias| <= 2; G1 <= direct prior.
- **G5** coverage 0.75-0.85; **G6, G8** as D72 against age off.
- **Coupling guard (am. 12):** on held anchors with a rate, the slope of posterior log age on latent log rate at fixed prior lies within 0.5x-1.5x of delta_c; on non-anchored held trees, by crown class, not steeper than delta_c in magnitude. Single-visit trees: posterior equals the prior (as now).
- **Anchor fit:** fit-plot anchor residuals (log AGEDIA - log posterior BH age) have median within +-0.05 and spread near S_ANCHOR; held anchors are G1.
- **Height:** learned scales by class reported; measured class below visual class.
- **Reported, not bars:** planted field age by DIA class (bias, coverage); E1; ESS; sensitivity of G1 to delta_c x0.5 / x1.5 and S_ANCHOR 0.05 / 0.20.

**Deferred, with reasons:** structural or SDE growth (over-couples, am. 3); OU noise and break jumps (the t-likelihood first); l0 as a latent and the R4 l0 prior (open user decision); a sapling coupling (after the IW check); recalibrating the prior's level (the coupling is centred so the prior's mean is unchanged).

**Build order (each step read semantically twice before anything runs):** site_links module and G1 refs -> frame (HTCD, anchor slot columns) -> calibration routine in the CV run -> model terms (anchor, coupling, height) -> verifier checks (anchor term against its formula, coupling inert when rho is undefined and below 5 in, grid exactness with the coupling, held-plot anchors never enter training, HTCD 4 masked) -> bundle.

**D74 measured: cv74flow (Q=flow, D74=1, PyTorch; FIA/nimiwae_r8/cv74flow), all 10 runs, epoch 36. Combined flow + D74; attribution open.**
- **G1 on the old link set, the same held trees as cv72 (counts equal): 7.968 yr mean vs cv72 8.278** (f0 8.040 / 8.388, f1 8.007 / 8.458, f2 7.930 / 8.128, f3 7.935 / 8.270, f4 7.929 / 8.146): better in every fold, by 0.20-0.45. New link set: 8.298 (n 3,561-3,751 per fold), bias -0.42 to +0.01, direct prior 9.16, current ages 9.81. The pre-registered G1 bar is on the new set against cv72 rescored there (`G1RESCORE=out/cv72`), still to run.
- **cv74flow's own bars at 36 (age on vs off): G1, G5 (0.768-0.783), G6 (size ratio 0.96-1.03; E2, E3 no worse), G8 (E1 0.054 vs 0.062, every fold) all pass.**
- **Residual-slope guard: passes.** Held G1 trees with a shift (n 15,067): slope of log truth - log posterior median on log rate +0.013, |slope| / |delta| = 0.10 (bar 0.5).
- **Coupling on the full fit sets:** delta -0.125 to -0.133 per log (in / yr), width factor 0.943-0.948, about 10,600 anchor rows per fold (smoke subset: -0.173).
- **Planted field age (diagnostic):** bias +2.1 to +4.4 yr by DIA class, 80 % coverage 0.27-0.33 at 1-5 in, 0.45-0.68 above: the sapling limit stays.
- **Trivial baselines, same held folds (old set, 20,687 trees):** training mean 18.3, median 18.1, species median 12.9, species x DIA class median 9.86, current ages 9.49, direct prior 8.77; joint cv72 8.28, cv74flow 7.97. New set: 18.1 / 13.3 / 10.3 / 9.81 / 9.16 / 8.30. The current curated ages barely beat a species x size lookup.
- **Flow check (fold 0, epoch 36, 2,000 held trees):** far from the identity (median shift 0.63 q-sd, p90 1.6; mean log-det -3.8; 98 % inside the spline range; forward-inverse round trip 6e-6). Flow off under the trained model: bound +0.59 -> -7.89 nats / tree and ESS 7.9 -> 1.2 (K 32; K 100: ESS 22.0 -> 1.5). An upper bound on the flow's value: the encoder co-adapted (a wide Gaussian the flow contracts), so a separately trained Gaussian (cv74) is still the attribution test.

**D74 adopted (user, 2026-11-05: "adopt now, I'll run cv74 gaussian later"). The selected joint age model is cv74flow's configuration: D73 flow q + D74 (anchors, calibrated coupling, Student-t height), on the D72 frame.**
- **Pre-registered G1 bar, new link set, cv72 rescored on the same trees (`--rescore-g1`):** cv72 f0 8.727, f1 8.795, f2 8.469, f3 8.563, f4 8.472 (epoch 36), mean 8.605, against cv74flow 8.377 / 8.327 / 8.287 / 8.232 / 8.267, mean 8.298: gain 0.307 (bar 0.2), every fold better (0.18-0.47; no fold worse, the bar's second clause). The rescore matches cv72's own old-set G1 within Monte Carlo noise (f0 8.388, f1 8.458, f3 8.270, f4 8.146 equal to three decimals; f2 8.125 vs 8.128: the rescore scores both sets in one grid pass, so the draws of the other latents fall differently). [Corrected 2026-11-05: an earlier version used f2's epoch-24 value, 8.482, and said the rescore reproduced cv72 to the last digit.] With bias, G5, G6, G8 and the residual-slope guard (recorded above), every D74 bar passes.
- **Recorded deviation:** D74 was registered as cv74 vs cv72 with the same q. cv74flow also changes the proposal, so the bars passed for flow + D74 together; the flow's separate contribution is unmeasured. The Gaussian D74 arm (`D74=1`, possibly `ARGS="--ckpts 12"`) is to run later and decides only whether the flow's 2x training cost is kept.
- **The official record** is `python -I nimiwae70_cv.py --out out/cv74flow --compare out/cv72_g1` once fold 2's rescore finishes; the numbers above come from the run logs.
- **What adoption does not yet mean:** the ages do not reach curation or consumers. Still open before that: sampled lineages and imputation draw age by importance sampling rather than the exact grid; planted saplings run 2-4 yr old with 80 % coverage near 0.3; the R4 years-to-breast-height prior; a sapling coupling; TEST plots, untouched so far, for the final check.

**D70 amendment 18 (2026-11-05; user: "go ahead with the grid fix in sample_lineages and impute"): the exact age grid in the products.**
- **Correction to the earlier description:** neither function output an age. Age reached them through the breast-height gate on existence, integrated by importance draws, so P(exists) near the debut and each lineage's start carried that noise.
- **Change:** `nimiwae70.AgeGrid` (one shared grid: rest of z drawn once, decoder cached, z0 on 61 nodes in +-3.6, log q(z0 = g) added back) now serves `age_posterior` (unchanged results), `posterior_grid` (impute's weights with z0 integrated on the grid) and `lineage_draws_grid` (each draw picks (grid age, draw of the rest) from their joint posterior, then end and cause given both). `sample_lineages` defaults to the grid for age models and outputs `age` (years at every slot of the draw), coherent with that draw's existence. `nimiwae56` was split into posterior weights (`posterior_draws`, `lineage_draws`) and the summaries built from them; the importance-draw path is unchanged (same draws, same order).
- **Scoring stays on importance draws** (`impute(age='draws')`, the default; `predictions(..., age=)` passes it through), as the CV scored and as the age-off arm needs. Measured on cv74flow fold 0, epoch 36, 13,163 held trees: size 0.1562 vs 0.1568, E1 0.0530 vs 0.0498 (n 381), E2 0.0906 vs 0.0905, E3 equal; the grid takes 9x the time. Switching the scored benchmarks to the grid is left for a separate decision (it would move E1 slightly in the age model's favour).
- **Checks** (nimiwae70_verify section 18, 80 / 80, 86 with the frame): grid weights sum to 1; P(exists) equals a brute-force loop over grid age, draw and end (6e-7); drawn ages follow the scored grid posterior; no drawn lineage exists before breast height; age steps equal elapsed years in every draw; grid impute respects the birth step; the default impute is bit-identical to the importance-draw path. nimiwae56_verify 64 / 64.

**D70 amendment 18, addendum (2026-11-05; semantic re-check of the grid code): the code is correct; the grid range was too narrow for products, and the age gate absorbs unexplained absences.**
- **Re-read:** lwg = log p(x, z0 = g, rest_k) - log q(rest_k) is valid because q factorises (z0's Gaussian is separate, with or without the flow); the z0 prior is inside log p; everything that depends on z0 is re-scored per node (gate, cut-off term, anchors, prior term), only the decoder output is cached; indexing (g K + k), per-draw end, cause, birth gate and ages, and the cache clearing on every exit, as intended.
- **Grid range, measured on cv74flow fold 0 (5,045 held trees, 2 % of plots):** on +-3.6, 0.67 % of trees put more than 1e-3 of their posterior on the edge nodes (worst 40 %), all on the YOUNG edge; 1.7 % of 2,000 anchored fit trees (worst 5.7 %). On +-8 (133 nodes) no tree does (largest outer-node mass 6e-12). Medians move by less than 0.3 yr for all but one bimodal tree (8.1 in, prior 42 yr: 46 % of its mass beyond -3.6; median 33.5 -> 8.6 yr). **Change:** products (posterior_grid, lineage_draws_grid) use PRODUCT_GRID (+-8.04, 135 nodes: the scored grid's 0.12 spacing exactly; about 2.2x the time); scoring keeps SCORE_GRID (+-3.6, 61 nodes) so cv72, cv74flow and the coming cv74 stay comparable.
- **Finding, not changed:** for large trees debuting after a sampled unrecorded visit (no missed code), the model's cheapest explanation of the absence is "not yet at breast height", so the gate makes them implausibly young: posterior median z0 < -2 for 0.32 % of such >= 5 in trees (< -3: 0.24 %), 0.14 % of all held trees, 0 % of trees recorded from the first slot (so G1's site trees are untouched). Likely truth: an uncoded crew miss or a procedural gap. **Candidate fix, to be decided and pre-registered before any run:** a small crew-miss probability in the "sampled, no record" term, P(no record) = 1 - p_s g sigma(x) (1 - eps), eps fixed from FIA QA or bounded like rho, so a present, tally-size tree can be missed without rewriting its age.

## D84 — The residual gate pulls: the bound rejected, structural growth withdrawn, diagnose first (user, 2026-11-08: "record it and build the dump mode")
**A one-sided breast-height bound (bh age >= D / G_max): rejected on data.** Growth since breast height depends strongly on breast-height age: site trees' 99.5 % of DIA / AGEDIA is 1.06-1.08 in / yr at AGEDIA 10-15, 0.87-0.91 at 15-25, 0.62-0.67 at 25-40, 0.45-0.50 at 40+; the pooled G_max (0.65-0.92) comes from old trees. On planted softwood (field age - l0 as breast-height age) a G_max of 0.92 is violated by 27 % of records with breast-height age < 10 (1.5 in / yr: 3 %): the bound would push genuinely young fast trees older (undoing D79). An age-dependent envelope permissive enough for plantations (1-1.5 in / yr young) only asks a 6 in tree for 4-6 yr since breast height, too weak where it matters; a tree-specific bound from its own slow growth reopens the am. 12 risk and cannot be validated on suppressed trees.
**Structural growth tied to age: withdrawn.** It would double-count size (the direct prior already conditions on DIA and HT), and the history rules it out: D55 (structured growth worse on sizes, E1, E2), D54 am. 3 and D70 am. 3 (user: no structured growth, bias risks), am. 3 / 9 / 10 (soft age-size curve, G1 18.8), D74 option (b) (integrated growth over-couples about 5x).
**The mechanism, as a cost trade-off.** An empty, sampled, subplot-level visit before the debut of a slow-growing large tree is explained by a crew miss at -ln eps ~ 4.0 nats per visit (eps ~ 0.0177), or by "not yet born" at about z0^2 / 2 (z0 = -2: 2 nats; -2.84: 4 nats); "too small" is unavailable when the measured growth is slow. With one empty visit, "not born" wins down to about z0 ~ -2.84, which is the model obeying eps (physically wrong, but nothing ties the flexible size path to age); below that, two or more empty visits are needed (two independent misses cost 8 nats, "not born" wins down to about -4). Approximate (medians, the soft gate, the size path).
**Pre-registered prediction (checked on the dump, before any design):** among subplot-level late large debuts of cv76flow on d78 (all five folds), at least 80 % of the pulls with posterior median z0 < -3 have two or more sampled empty pre-debut subplot-level visits (cutoff mode, unrecorded).
- **If it holds:** measure the repeated-miss rate from FIA's coded misses (trees FIA records as missed: at how many earlier visits were they already tally-size and absent), and if it is well above eps, design a correlated-miss extension of D76 (calibrated from data, fixed before training) as D85.
- **If it fails:** the dump shows which other mechanism drives the extreme pulls.
- **Either way:** the band -2.84 < z0 < -2 (the model obeying eps) is flagged per tree and documented in docs/NIMIWAE_AGE_LIMITS.md rather than forced; a physical measure (posterior growth since breast height above the data envelope) is added to gatepull's reports, not as a bar.
**The dump (`nimiwae70_gatepull.py --dump`, bundle mode `DUMP=d84`):** every pulled tree (z0 < -2) plus a fixed random control set of the other late large debuts (2,000 per fold, seed 0), with the posterior z0 quantiles 10 / 50 / 90, the number of sampled empty pre-debut subplot-level visits (all, and fully sampled) and the years since the first and the last, DIA at the debut and at the prior's slot, the observed growth rate, the prior's median and sd, the posterior median age, l0, species, stand origin, wood type, crown class and the reconcile code at the debut. `--analyse-dump` evaluates the prediction.

## D84 reads (2026-11-08; the dump here, FIA/nimiwae_r8/out_d84; FIADB light reads; no decision yet)
- **The residual is mostly palms.** Cabbage palmetto (SPCD 912) is 206 of the 280 pulls with z0 < -3 (74 %) and 166 of the 352 with -3 <= z0 < -2 (47 %), nearly all in Florida; 26 of the 10,000 controls. FIADB: Florida has tallied cabbage palm since 2002; from 2009 on 86-267 new live ones >= 5 in a year, almost all RECONCILECD 1, median DIA about 11 in at their first tally. Palms have no secondary growth: the trunk is near full diameter before it reaches 4.5 ft, so a palm enters the tally when its trunk crosses breast height, already about 11 in. **"Not yet at breast height at the earlier visits" is correct for palms;** what is wrong is their age: the prior reads diameter (12 in -> about 64 yr), which carries no age for a palm, and l0 is the hardwood default (5 yr) where a palm's trunk can take decades to reach 4.5 ft. Palm species in the frame: 14,793 real records (912: 14,673; 913: 57; 915: 55; 909, 907: 3; 8686: 2); no palm has a site-tree age (no rings).
- **Without palms:** 74 pulls with z0 < -3 and 186 with -3 <= z0 < -2: about 260 of about 334,000 non-palm trees, about **0.078 %** (D76's bar is 0.10 %; excluding palms from that pre-registered population would be a post-hoc change, the user's decision). Their prediction still holds: 93.2 % of the z0 < -3 pulls have >= 2 tally-size empty visits vs 7.1 % of the controls; 73 % natural hardwood.
- **Repeated misses are strongly correlated.** FIA's coded missed-live trees (RECONCILECD 3, >= 5 in at the debut, R4 annual, non-palm, 10,096): tally-size empty visits before the debut (diameter backcast with the tree's own later growth, or its wood type's median when it has one record; subplot sampled = SUBP_STATUS_CD 1) 0: 3,206, 1: 4,386, 2: 1,784, 3+: 720. A tree missed at its first tally-size visit is either recorded or missed again at the next, so the repeated-miss rate rho = N(>= 2) / N(>= 1) = 2,504 / 6,890 = **0.363** (hardwood 0.362, softwood 0.366), against eps ~ 0.018 if misses were independent (20x). Caveat: the backcast uses later growth; 3,206 coded misses look under-limit at the previous visit by it.
- **What a correlated-miss term can and cannot do:** with rho, k consecutive misses cost -ln eps - (k - 1) ln rho = 4.0 + 1.0 (k - 1) nats instead of 4.0 k (two: 5.0 vs 8.0). "Not born" still wins wherever its prior cost is below that, so pulls would stop near z0 ~ -2.84 (k = 1), -3.16 (k = 2), -3.46 (k = 3) instead of -4 and below: fewer and shallower pulls, not none (the non-palm extreme pulls' priors are wide, sd about 0.5).

**D84 reads, palms (2026-11-08; user: "diameter-lead first then fixed diameter height-only growth"):** confirmed on FIADB, R4 annual, live cabbage palmetto (14,645 records; FL 14,156, GA 330, SC 159).
- **Fixed diameter after the tally:** median DIA about 12 in in every total-height class from 5 to 30 ft (10th-90th % 8-15 in; 40 ft+: 10.7 in, trunk taper); 9,034 remeasured pairs: median annual DIA change 0.0 in every class from 5 in (49-76 % exactly unchanged), height +0.36-0.73 ft / yr at the median (90th % 1.5-2.2).
- **The diameter-lead phase is below breast height and so invisible to the tally:** 12 records under 5 in (0.1 %; 7 remeasured pairs, +1.0-1.9 in / yr); the seedling table holds 9,036 cabbage palm seedlings on 652 plots (counts only, no per-palm size). A palm goes from a seedling count straight to an 8-15 in tally tree.
- **No root-collar diameters either (user asked):** every R4 palm record is measured at breast height (DIAHTCD 1: cabbage palm 23,711 live records over all years, other palms 633); DIAHTCD 2 occurs 34 times in R4 over all species (code 0: 4,554). The 37 cabbage palm records ever under 5 in DBH have a median height of 10 ft (thin trunks past 4.5 ft, not the establishment phase). Nothing in FIA measures a palm's diameter while its trunk is below 4.5 ft.
- **Consequences:** diameter carries no age for palms (the direct prior's palm ages are meaningless); height after the tally is a clock for the time since breast height only (and FIA HT includes the fronds); the establishment phase is unobservable per palm, so total palm age cannot be estimated from FIA data. Proposed palm policy (user decision): flag palm ages as unsupported (per tree), keep their diameters and existence, leave palms out of the gatepull population; optionally a separate, labelled "years since breast height" from height.

## D85 — A calibrated lower tail for the age prior and correlated crew misses, every species alike (user, 2026-11-08: "I refuse to give palm a special treatment"; "yes"; recorded before any code)
**Why.** The residual gate pulls (D84) come from a prior whose lower tail is too heavy (note below: site trees fall below -2 prior sd 0.26x as often as the Gaussian prior assumes, below -3 0.04x) and from misses treated as independent although a missed tree is missed again 36 % of the time (D84 reads). Palms are the extreme case of the same mechanism, not a separate one: no species-specific rule.
**1. Lower-side width (all species, age on):** log a = prior mean + width x z_eff with z_eff = z0 above the prior median and sigma_L z0 below it; the latent keeps its exact N(0, 1) prior (the exact grid is unchanged) and the prior median does not move. sigma_L is fixed per run before training from the fit plots' anchors against the coupled prior: the half-normal fit on the anchors below the prior median, sqrt(mean z^2 | z < 0), clipped to [0.5, 1] (site trees: 0.81). The upper side stays at 1 (reported: 1.02; it belongs to the accepted old-tree limit, D81).
**2. Correlated misses (both arms):** at the pre-debut subplot-level slots where D76 applies eps, the miss rate becomes eps + (rho - eps) Q_t per draw, Q_t = 1 - prod over earlier such slots s of (1 - p_s g_s sigma(x_s)), the probability that the tree was already present and tally-size at an earlier empty visit (and so missed there). rho fixed per run before training from the fit plots' coded misses (mode 'missed' at the visit before a debut >= 5 in, subplot level): N(>= 2 tally-size empty visits) / N(>= 1), the diameter backcast with the tree's observed rate or its wood type's median (FIADB, R4: 0.363). eps stays D76's.
**3. The gatepull metric moves to the age scale:** a pull is a posterior median below the prior's -2 sd point in age, i.e. z_age = sigma_L z0 below the median; identical to the old metric when sigma_L = 1, so every earlier number stays valid.
**Not in D85:** the height-based breast-height gate (FIA's height includes palm fronds, so it cannot see stem height; for dicots the diameter step binds first; it would need per-species entry heights); the age lower bound from the height path (does not work: an unborn tree has no size); a data-support width rule for species without age records (a direct-prior refit; later, on the GPU machine).
**Scoring-only test first (no training; `nimiwae70_d85test.py`, bundle mode TEST=d85; cv76flow epoch-36 checkpoints on the d78 frame; test constants sigma_L = 0.80 and rho = 0.363, training calibrates its own):** variants base (D76 as trained), tail, rho, both. Reported per variant: gate pulls on the age scale over all five folds, all species (palms reported separately, not excluded), G1 / G5 (both link sets) and the age-limit tables over all folds, E1 / E2 / E3 and size on fold 0. **Pre-registered expectations (a reading, not adoption):** base reproduces XCHECK (632 pulls); tail removes most pulls below -2.26 sd in age; both brings the share below D76's 0.10 %; G1 within 0.05 yr of base and G5 within 0.75-0.85. **Adoption bars come with the next CV's registration** (D76's primary on the age scale, the no-harm bars).
**JAX:** the port covers up to D76; D85 runs on PyTorch (guarded).

**D85 amendment 1 (2026-11-08; semantic review, before the test has run): the miss memory uses the posterior miss probability; sigma_L's meaning made precise.**
- **Fixed (correctness):** Q_t, the probability that the tree was already missed at an earlier eligible visit, was built from q_s = p_s g_s sigma(x_s) itself (the prior probability that the tree was there). It must be conditioned on the tree being unrecorded there: m_s = q_s eps_s / (1 - q_s (1 - eps_s)), Q_{t+1} = 1 - (1 - Q_t)(1 - m_t), sequentially over the slots (eps_s depends on the earlier misses). Both agree when q_s ~ 1 (the gate-pull case), but at q_s = 0.5 the old form gave a next absence about 2x too likely, biasing size and existence inference for ordinary ingrowth near the tally limit. Now: keep at three slots 0.98 / 0.64 / 0.64 (q = 1), 0.98 / 0.973 / 0.965 (q = 0.5), 0.98 throughout (q = 0). Verifier formula updated; 99 / 99.
- **sigma_L, precisely:** most of the site trees' "light lower tail" is the prior sitting young of the truth (mean z +0.21; a shifted normal N(0.21, 0.915) gives a lower half-normal fit of 0.84 against the observed 0.81) plus a slightly narrow width; only the far tail is lighter still (z < -3: observed 0.005 %, shifted normal 0.023 %, split normal with 0.81 0.011 %). For the gate-pull cost only the lower-tail density matters, and the split normal matches it as well or better; the center bias is the separate, accepted old-tree issue (D81). Training calibrates sigma_L against the coupled prior (the coordinates the model uses), so its value may differ from 0.81.

**D85 amendment 2 (2026-11-08; third review pass, no code change): consequences to read the test with.**
- **Consistency:** every latent-to-age conversion goes through `ages()` (G1 quantiles via `m.ages`, gatepull via `z_age` before ages or counts; the encoder input and the training log use prior statistics or the latent only). The generative model stays valid: z0 ~ N(0, 1) with age a monotone piecewise map of it (a split-normal prior in log age); the proposal and the exact grid are untouched; the miss memory and the age map are re-scored at every grid node.
- **Young trees get older by design:** the true-age class < 20 yr is already biased old (+3.1 yr, D81 tables); compressing the lower side moves young trees further from very young ages, so that class's bias can grow. The test's `age_limits` tables show it; it is the cost of not letting a large tree be implausibly young.
- **rho is conservative:** 32 % of the coded misses look under-limit at their previous visit by the backcast (they must have been tally-size, FIA coded them missed), so they leave both counts; and only trees FIA eventually found carry the code. Both make rho, if anything, too low (misses not cheap enough), not too high.
- **Palms (no special rule):** with the lower tail, "not yet born" becomes costly for them too, so their empty visits are explained as repeated misses and their ages stay near the prior (which, for palms, is diameter-based and uninformative); not pulled, not informative. Their existence before the debut is then read as "present but missed" rather than "below breast height". Recorded, not acted on.

**D85 amendment 3 (2026-11-08; registered while TEST=d85 runs, before any result is seen): which variant the capacity round trains with.** The test picks the training configuration; adoption stays with the next CV's registration (as above).
- **Eligible:** a variant passes D76's no-harm bars against `base`, where the test measures them: G1 (both link sets) not worse by more than 0.05 yr, |G1 median bias| <= 2, G5 0.75-0.85, fold-0 E1 / E2 / E3 Brier not worse by more than 0.002, fold-0 size MAE ratio <= 1.01.
- **Useful:** it lowers the gate-pull share (age scale, z < -2, all species, all five folds) by at least 25 % relative to `base`.
- **Choice:** among eligible and useful variants, the lowest share; a single component (tail or rho) is taken over `both` if its share is within 10 % (relative) of `both`'s. None eligible and useful: no D85 in the capacity round.
- **D76 in the capacity round:** on, because every test variant is scored on the D76-trained run (rho needs its eps); separating D76 would need another trained run. D76's own verdict is unchanged (primary failed, tabled) and is decided with the next CV.
- **Reported, not bars:** the < 20 yr class's bias in `age_limits` (am. 2), palms vs other species, below -3, the E1-E3 / size deltas per variant.
- **Code consequence:** `--d85` today switches both components; a single-component choice needs `--d85 tail|rho` (small change, verified before the bundle). D85 runs on the torch backend only (the JAX trainer refuses it).

**D85 test measured (2026-11-08; TEST=d85 on cv76flow epoch 36, d78 frame, all five folds; FIA/nimiwae_r8/out_d84/d85test): `both` is chosen by am. 3.**
- **Gate pulls (age scale, z < -2, 335,381 subplot-level late large debuts):** base 632 (0.188 %, reproduces XCHECK) / tail 164 (0.049 %) / rho 193 (0.058 %) / **both 17 (0.005 %)**. Below -3: 280 / 16 / 12 / 0. Palms / other species: base 372 / 260, tail 123 / 41, rho 61 / 132, both 3 / 14. The two components remove different trees (tail mostly other species, rho mostly palms) and together remove 97 %. Every pre-registered expectation holds.
- **No harm (am. 3 bars, vs base):** G1 8.409 -> 8.406 (tail, both) / 8.408 (rho); D70 link set 8.088 -> 8.085; bias -1.66 -> -1.65; **G5 0.795 -> 0.753 (tail, both; bar >= 0.75, margin 0.003; folds 0.748-0.757)**, rho 0.795; fold-0 E1 0.0542 -> 0.0526 (tail, both: better), E2 / E3 unchanged, size MAE ratio 1.0009. Eligible and useful: all three; lowest share: both; no single component within 10 % of it.
- **Why G5 falls:** the lower side becomes calibrated and exposes the upper side. Pooled over folds, truth below the 10 % limit 0.071 -> 0.113 (nominal 0.10), above the 90 % limit 0.134 unchanged (the accepted old-tree shrinkage, D81). Base's 0.795 was two errors cancelling. By true age (the D81 grouping, regression to the mean): below the 10 % limit < 20 yr 0.130 -> 0.196, 20-40 0.111 -> 0.167, 40-60 0.056 -> 0.101, 60-80 0.021 -> 0.040; medians and their biases unchanged (< 20 yr +0.45 -> +0.46: am. 2's worry about the bias did not happen, the young class's lower limit is what moves).
- **Planted field ages (reported):** 80 % coverage falls with the tail, fold 0 [0, 3) in 0.759 -> 0.741, 15+ in 0.749 -> 0.727: one pooled sigma_L also narrows the planted model's lower side.
- **Population tail (D81 check):** expected count above 60 / 80 yr from the posteriors moves toward the observed (fold 0, 60 yr: 917 -> 943 vs 952; 80 yr: 302 -> 306 vs 327).
- **Risk carried into training:** the next CV's G5 bar (0.75-0.85) has a 0.003 margin at sigma_L = 0.80; training calibrates its own sigma_L, and a smaller value would fail the bar. The bar is not changed.

**D85 amendment 4 (2026-11-08, user: "yes, include per-model sigma_L"; after the test, a design change, no bar changed): one lower-side width per direct model.** The test's pooled 0.80 narrowed the planted model's lower side too (planted field 80 % coverage fell 0.759 -> 0.741 / 0.749 -> 0.727, am. 3 reading). `calibrate_tail` now fits sigma_L separately for trees whose prior came from the planted model (`B['af_P']`, D79's `af_model == 'P'` at the prior's slot) and for natural-model priors, on the same anchors and the same half-normal rule, clipped to [0.5, 1]; a model with fewer than 200 anchors below its median takes the pooled width (logged). **Review fix (same day, before any run):** only anchors of trees WITH a prior enter the calibration (a tree without one sits on the wide default N(log 25, 0.8), not a measurement; the D74 coupling already excluded them, the original D85 calibration did not), and trees without a prior keep sigma_L = 1 in a trained run (the widths were not calibrated on them). `vocab['age_tail']` is {'N', 'P'} for trained runs; a single value (the test) still applies to every tree, so the test's numbers stay reproducible. The rule is the same for every species, so no species is treated apart. Verifier 102 / 102 (per-model recovery 0.85 / 0.70, the pooled fallback, no-prior anchors excluded, routing incl. no-prior trees; a frame check that af_P equals the planted-model prior). Fingerprints of D85 runs carry the dict; no D85 run has been trained yet.

## Note 2026-11-08: the direct prior's lower tail is too heavy (data facts for D85; no decision)
- **Site trees (18,364 linked, d78 frame, cross-fitted priors at the record; z = (log truth - af_mu) / af_sd):** mean +0.21, sd 0.915; 41.8 % of truths below the prior median. Lower tail, observed vs Gaussian: z < -1.5 2.52 % vs 6.68 % (0.38x), < -2 0.59 % vs 2.28 % (0.26x), < -2.5 0.13 % vs 0.62 % (0.21x), < -3 0.005 % (one tree) vs 0.135 % (0.04x), < -3.5 none. Upper tail near Gaussian: z > 2 2.50 % vs 2.28 % (1.10x), > 3 0.14 % (1.05x). Light in every stratum and DIA class (z < -2: natural hardwood 0.8-1.1 %, natural softwood 0.1-0.6 %, planted softwood 0-0.4 %). Half-normal fits: lower side sd 0.813 (n 7,670), upper side 1.020 (n 10,694); a lower sd of 0.8 reproduces P(z < -2) (0.62 % vs 0.59 %).
- **Planted (562,852 field-age records, planted model, cross-fitted):** z < -2 0.37x Gaussian, < -2.5 0.49x, < -3 1.15x; upper z > 2 0.54x, > 3 1.24x. The bulk is light on both sides; the extremes are most likely field-age noise (legacy trees carrying the stand's age).
- **Reading:** the Gaussian lower tail makes "not yet born" cheap (z0 = -3.2 costs 5 nats where such ages essentially never occur). Site trees are dominants, the youngest trees for their size, so other trees' young tail should be lighter still: calibrating on site trees is conservative.
- **Correction:** the D85 idea of an age lower bound from the height path does not work: an unborn tree has no size, so nothing penalizes "unborn but 45 ft by the decoder"; the only cost is the prior's lower tail.

## D90 measured (2026-11-12; PROBE=d90 on the d90 frame, fold 0, 60 epochs, both arms; FIA/nimiwae_r8/out_d90/d90_compare.json): `frame` adopted; `nbfate` NOT adopted (fails one no-harm bar by 0.0003)
- **`frame` vs `d86_alltrees`, no harm: PASS.** E1 -0.0012, E2 +0.0003, E3 +0.0002, size ratio 0.986, G1 -0.012 yr. 9,614 of 258,155 held trees have changed inputs (a measured closure or cutoff slots).
- **`nbfate` vs `frame`, primary: both PASS.**
  - E2 on 6,935 fire instances (247 plots): 0.1132 -> 0.1078, gain 0.0054 (5th percentile 0.0027).
  - E3 on 13,931 neighbour-gone instances (790 plots): 0.0352 -> 0.0198, gain 0.0154 (5th percentile 0.0120).
- **`nbfate` vs `frame`, no harm: FAIL on E1 only.**
  - E1 +0.0023, above the bar of 0.002 by 0.0003.
  - The other bars pass: E2 -0.0025, E3 -0.0157 (0.0380 -> 0.0223, 41 % lower), size ratio 0.971, G1 +0.0005 yr.
- **Readings (not bars).**
  - E1 by checkpoint, `frame` / `nbfate`: 24: 0.0483 / 0.0475; 36: 0.0474 / 0.0482; 48: 0.0459 / 0.0490; 60: 0.0457 / 0.0481. `frame` keeps improving E1; `nbfate` stays flat near 0.048, so the gap is not one noisy checkpoint (above the bar at 48 and 60).
  - E2, E3 and size are better for `nbfate` at every checkpoint.
  - Held-out (monitor) bound at 24 / 36 / 48 / 60: `frame` 0.834 / 0.932 / 0.993 / 1.036, `nbfate` 0.937 / 1.046 / 1.099 / 1.136 (about +0.10 nats throughout). Both are still rising; the fit - monitor gap narrows alike (-0.052 / -0.038 at 60).
- **Verdict as registered:** items 1-2 (closure measured, graduation cutoff) are adopted through `frame`; item 4 (neighbour fates) is not adopted. The bar is not loosened. `LAYER=ga` takes `out/d90_frame` epoch 60 (am. 2).
- **Open:** E1 scores existence at hidden visits before a tree's debut. Neighbour fates describe what happened to trees already in the population, and they are fed at every slot, pre-debut slots included. That is a candidate for the E1 harm, not a finding.

## D91 — A subplot level for the completion model: trees read a per-visit subplot state (user, 2026-11-12: "still sorta NIMIWAE encoder-decoder, but two levels. a tree pulls subplot information from the second level"; "yes to all"; recorded before any code)
**Why.** The network never looks across trees: both transformers attend over one tree's visits, batches are random trees, and a tree knows its subplot only through covariates computed in the frame (others' basal area, stems, growth, disturbance shares, and since D90 neighbour fates). The model can use only what someone thought to compute; D90's fire case went unseen until neighbour fates were added by hand.

**Design.**
- **Level 2 = the subplot** (not the condition: the subplot is what trees share physically and it is fixed across visits). A small transformer over the subplot's visit sequence; per visit its input is the pooled embeddings of the subplot's tree records at that visit (live, dead, cut and closure records, with a count) plus the visit covariates; its output is one state per visit.
- **Level 1 = the tree model as it is** (D90 `nbfate` setup). The tree's encoder and decoder read the subplot's per-visit state.
- **No likelihood for level 2 of its own:** subplot totals are the same tree records summed.
- **Stage A, deterministic level 2.** The per-visit state has no randomness and is built from observed records only, so every tree's likelihood stays separate (importance weights and the exact age grid unchanged). A tree's own records are left out of the state it reads, and there is one pooling layer only (a second would return a tree's record to itself through a neighbour). A benchmark instance pools the same neighbours as its original and never its own hidden records.
- **Stage B, level 2 as a latent** with a prior and an encoder: one or a few draws of the subplot state, K importance draws per tree given it (the hybrid bound of standmap G54). A tree's own records then inform the state legitimately; a benchmark hides its records from the subplot encoder too. Watched: the information the latent carries (collapse), with a warm-up on the prior term if needed.
- **Batches are whole subplots** in both stages.

**Runs (fold 0, D90's setup, 60 epochs).** Reference: `out/d90_nbfate`. Stage A arm `pool`: level 2 in place of the hand-built neighbour inputs (comp, stems, nbs, nbp, nbn, nf_*). Stage A arm `pool_nf`: level 2 with them kept. Stage B after A's result.

**Bars for stage A (every bar: paired plot bootstrap, 1,000 resamples, 3 scoring seeds averaged, all held plots, instance rows saved).**
- **No harm vs `nbfate`:** the 95th percentile of (arm - reference) is at most +0.002 Brier for E1, E2, E3, at most +1 % for size MAE, at most +0.05 yr for G1.
- **Gain:** the 5th percentile of the gain is above 0 on at least one of E2 on fire instances, E3 on neighbour-gone instances, E1, size MAE.
- **Adopt** the arm that passes no harm and gain; if both pass, `pool` (fewer hand-built inputs) unless `pool_nf` beats it with a 5th percentile above 0 on a gain measure.
- **Stage B's bars** (no harm vs the adopted A arm, and the spread of subplot totals across draws against held-out totals) are registered in an amendment before any stage B code.

**Scope (amends D87).** D87 left the hierarchical model to genveg and kept NIMIWAE to completion. A subplot level for completion stays inside that boundary; genveg (G54) may reuse it. The condition-level stand state, satellite inputs and the stand generator remain genveg's.

**The diameter fix is NOT a prerequisite (measured 2026-11-12, before registering; corrects the review).** D56 already tested per-interval innovations (tie; effective draws 2.3 -> 2.7; not selected). With the adopted model on 6 Georgia plots (336 trees, K 2000, importance draws for every latent): effective draws median 379 (closed trees 227); share below 10: 0 % of other trees, 5 % of closed trees; no dependence on the number of records (1 record: 489; 4+: 294). Removing the DIA or HT measurement terms LOWERS the effective draws for nearly all trees (the trained encoder matches the full posterior). Tree 13_1_179_28 4-3 is the exception: 3.7, and 65 without the DIA term. So "a deterministic path with tight noise collapses the draws" holds for rare unusual trees, not in general; the review over-generalised from one tree and from D86 used at inference. The proportionate remedy is per-tree refinement where `ess_k` is low, sized from the Georgia layer's `ess_k` distribution when it arrives. Records as hard constraints is shelved.

**D91 amendment 1 (2026-11-12; user: "revise the semantics and the code thoroughly, and make the default use the JAX implementation, upgrade the diagram, before I run it"; before any D91 run).**
- **Review of the stage A code, findings and fixes:**
  - *Batches stay random trees.* The registration said whole subplots. Each slot instead holds the indices of the other trees' records in one shared table (`Context.R`), so nothing about batching changes and every tree still reads its whole recorded subplot at every step.
  - *No subplot is cut short.* The read cap is 60 records per slot, the largest subplot visit in R4 (461,794 visits, none above it); it was 32.
  - *Scale.* On the whole TRAIN frame (5.2 M slots, 3.3 M records) the index builds in 10 s at 5.3 GB peak, in pieces of 400,000 slots; no slot reads its own tree, and the counts equal the index.
  - *Comparison made robust.* A size row is dropped where a model's median is undefined, so the arms can score slightly different size instances; `compare91` joins on the instances both scored and requires 99.5 % of the reference's (it asserted equality, which would have failed after the runs).
  - *What a tree reads.* Live records (DIA, HT, CR), measured closures, and ends with cause (cut, fire, weather, biotic, other), with softwood and below-5-in flags. Species is not in the record features (the softwood flag only): left for stage B's registration.
  - *Checked and left as is:* the state never enters the age prior; the encoder's copy is an encoder parameter (DReG), the decoder's a generative one; D76 / D85 calibrations do not read it; a benchmark copy reads its original's neighbours; held, monitor and fit plots share no neighbours (a subplot lies in one plot).
- **JAX is the default training backend** (`--backend jax`; PyTorch still scores). The port now covers D85 (lower age tail, correlated crew misses), the D90 frame rules and neighbour-fate channels, and the D91 subplot level. `nimiwae_jax/equivalence.py` on a real batch: log weights within 6e-7 and both gradient sets within 2e-4 of PyTorch in all 13 configurations (the six of D75, forced branches, D85 with both proposals, nbfate, pool + nohand, pool + nbfate), weights round-trip exactly. PyTorch remains for `--censor mar`, other network sizes and `--extend`; earlier probes in the bundle name it explicitly.
- **Reference retrained with the same backend.** D75 left "a backend comparison on the same folds" open, and optax's warmup differs slightly from the PyTorch one, so comparing JAX-trained arms with the PyTorch-trained `out/d90_nbfate` would mix the backend into the result. `PROBE=d91` therefore trains three arms: `ref` (the adopted setup, `--d90 1 --nbfate 1`), `pool`, `pool_nf`. The bars are against `out/d91_ref`. `out/d90_nbfate` is rescored alongside and reported against `d91_ref` under the same no-harm bars: the backend reading D75 asked for, not a bar.
- **Diagram** (NIMIWAE Lineage Model artifact) updated: D90 rows and terms, the neighbour-fate channels, the record table and the subplot level.

**D91 amendment 2 (2026-11-12; user: "revise the semantics and the code once more"; before any D91 run).** A second read of the stage A code and its meaning:
- **`pool` keeps the plot-level inputs.** `nohand` zeroed all seven hand-built neighbour inputs, but the subplot level reads one subplot: the growth and count of trees on the plot's other subplots (nbp, mnbp, nbn) have no replacement in it. `nohand` now zeroes the subplot-level ones only (comp, stems, nbs, mnbs). This changes the registered `pool` arm ("in place of the hand-built neighbour inputs") to "in place of the hand-built subplot-level inputs".
- **Each record carries its own growth.** Records are averaged per visit, so the level cannot pair a neighbour's record with its earlier one and could not rebuild "the neighbours' growth" (nbs). Two record features are added (17 in all): the record's annual log-DIA increment since the tree's previous measured record, clipped and scaled as nbs is, and its mask. Checked against a direct computation on 147 records (difference 1e-7).
- **A stale record table is refused.** Tensors store the id of the table their indices point into; the subplot level asserts it matches the table in force (verify check added).
- **Read and found right:** the sort order of the record table (subplot, visit, tree number); the end record is the first slot on or after the end date and never a live slot; own-record exclusion and counts; the only id-changing copy is the end benchmark's, which keeps its original number; `compare91`'s subsets, joins and adoption rule; the JAX trainer's calibration order and fingerprint.
- **Checks after the changes:** verify 125 / 125; equivalence PASS in all 14 configurations.

## D109 — One package against trainings that come apart: the latent's prior fixed at N(0, 1), the proposal's gradient without inverting the flow, a clip per side, and a trainer that stops at the first loss that is not finite (user, 2026-12-05: "what's your suggestion", then "If they all make sense why not all together?", then "yes")

**Why.** D108: the latent's place is not pinned (the learned prior and the proposal move together at no cost to the bound; with the predictive term the largest prior mean reaches 659), the flow's analytic inverse and its conditioning break in float32 once it is fed such values, one joint clip lets one entry that is not finite end the run, and the trainer went on after the loss was not finite and wrote over the last finite state.

**Registered before any code.** Nothing below is built at the time of writing.

**What is built: four changes, the first three each behind its own switch, so that leaving one out is a flag and not a rebuild.**
1. **`--prior01 1`: the latent's prior is N(0, 1) in all 16 dimensions** (the age latent is N(0, 1) already). The network of the learned prior (`prior_head`) stays in the parameter tree, so the saved layouts and the PyTorch twin are unchanged; it is not read, takes no gradient, and only the weight decay acts on it. The decoder still reads the tree's statics (`prior_statics`): what the learned prior knew of a tree reaches the model there. What is given up: a scale and a place of the latent per tree; the decoder has to make up for it. Not with `--d101 1` (the frame of a fixed prior is the identity).
2. **`--origin 1`: DReG's fixed density at the draw's known origin.** z is made from the Gaussian draw e by the flow; DReG needs log q(z) with q's parameters held and z's path kept. As built it inverts the flow at z, which recomputes e from the rounded z (D108, finding 2; the same failure class as arXiv 2611.30835). With the switch e's value is taken as it was drawn, and only its path through z is computed, layer by layer, from the forward spline's slope (the implicit function theorem). In exact arithmetic it is the same gradient. JAX trainer only: PyTorch's analytic inverse stays and is the independent reference of the PyTorch = JAX gate. It cannot rescue a flow that is itself ill-conditioned (D108).
3. **`--clip2 1`: a clip per side.** The proposal's gradient (DReG) and the generative side's (the bound's, less the predictive term's) are each clipped at norm 5 by their own norm, in place of one clip at 5 on both together. The one of the three with the least evidence (D108: nothing measured shows the joint clip doing harm beyond spreading an entry that is not finite); it is in because the user asked for the package whole.
4. **The trainer stops at the first loss that is not finite** (no switch; every run from here on). Every 32 steps and at an epoch's end the summed loss is read. Not finite: the trainer goes back to the state of the last look that passed (kept in memory), takes the steps since one by one with the inputs they had, and finds the first step after which the loss or a parameter is not finite. It writes `nonfinite.json` in the run's fold folder (the epoch and step; for the bound's gradient, DReG's and the score's: the norm and the arrays with entries that are not finite; the latent's range; whether the repeat showed it again), an epoch line with a loss that is not finite in `run.log` (so rule 1 of D93 am. 8 reads it as before), and ends with exit code 76. The saved state stays that of the last completed epoch; a folder with `nonfinite.json` is not resumed. The compiled step is the same program, so no number of any run changes (the D99 reference decides).

**Not in the package: limits on the flow (D108, R3).** There are no defensible numbers for them yet. `POST=d109m` measures first, on saved checkpoints, CPU, no training (`nimiwae109_flow.py`): per run and checkpoint, at the proposal's draws on fitting trees, the splines' raw parameters, the smallest and largest bin and knot slope and the slope at the draws by layer, the flow's log determinant, the share of coordinates outside the box before and after the flow, the round trip e -> z -> e in float32 and float64, what is not finite; and the norms of the bound's and DReG's gradient (and the score's times its weight where the run has the term) over four batches of the trainer's size, with each side's share of the joint clip. Runs: `d92_cft`, `d93_s1`, `d105_stand` (held), `d93_pred`, `d93_pp_pred` (came apart), `d93_pd101` (if trained). The checkpoints hold Schedule-Free's averaged weights, not the iterate the trainer takes gradients at: a reading of the trained flow, not of a step. Limits are proposed after this reading, with the user.

**The runs** (fold 0, 60 epochs, on the setup of `d92_cft`; one training a step):
- `d109_pkg`, `d109_pkg_s1`: the package (`--prior01 1 --origin 1 --clip2 1`), seeds 0 and 1.
- `d109_pred`: the package with the predictive term as built (`--pred 1`), seed 0; `d109_pred_s1` only where the first held.
- Arms that leave a part out are named by letters (`p` prior, `o` origin, `c` clip; `pkg` = `poc`; `_pred`, `_s1` as above): `D109_ARMS="oc"` trains the package without the fixed prior. None is in the queue: they are for a reading that disappoints.

**Readings and bars.**
- *Rule 1 (D93 am. 8) on every training:* came apart = a loss or a monitor bound not finite at any epoch, or the monitor bound at epoch 60 more than 0.25 nats under its largest value. A training that came apart is `not_adopted` and is not trained again.
- *The package on the base:* D107's rule, `d109_pkg` and `d109_pkg_s1` against `d92_cft` and `d93_s1` (`out/d107_d109_pkg_compare.json`). The package is for holding, not for a gain: it **passes** when both trainings held and D107's verdict is not `not_adopted` (no harm shown). `adopt` (a gain shown) is not asked of it. Whether it becomes the base is the user's to accept.
- *The package with the predictive term:* rule 1 at seed 0; held: seed 1; both held: D107's rule against the base's two (`out/d107_d109_pred_compare.json`: this one decides) and against the package's two (`out/d107_d109_pred_on_pkg_compare.json`: what the term adds on the package, a reading).
- *Is the cause removed (readings, no bars):* the latent's place by checkpoint (`nimiwae98_turn.py`: the proposal's mean and sd by dimension, the share of draws outside the flow's box, entries at the variance limits) on the package's runs beside `d92_cft` and `d93_pred` (`out/d109_turn.json`); a `nonfinite.json`, if a training wrote one.
- *Said before the reading:* D107 cannot decide the +1 % size bar at two seeds (its own text). If the package shows harm, the first arm to train is `oc` (the fixed prior left out): the fixed prior is the part that changes what the model states. If `d109_pred` comes apart with the latent pinned, finding 1 of D108 was not the whole cause, and `nonfinite.json` says where to look.

**Cost.** About 1.5 h a training without the term and 1.7 h with it: 3 h for the package's two, 1.7 to 3.4 h for the term's.

**Options.** (1) The package whole, each part behind a switch: taken (user). (2) A ladder, one change a rung, each read on its own (8 to 9.5 h): proposed first, not taken: the user wants a model that holds, and leaving one part out later costs no more. (3) D101 as the pin: not the fix (it keeps the proposal aligned with the prior and does not stop the drift; it cost 3.8 % on size on the base); `d93_pd101` is training and is read as the comparison. (4) Flow limits now, with guessed numbers: rejected, a limit set too tight takes flexibility from the proposal and the package would be blamed for it.

**Not changed:** the base, the ruler, D107's rule, rule 1, past verdicts; with the three switches off the model and the step are those of before (the D99 gates).

**D109 amendment 1 (2026-12-06; the package, the stop and the measurement are built and checked; nothing has trained).**
- **The three switches** (each recorded in a run's `q.json` only when on, so older run folders and states still match; a base's switches are rebuilt from its record with them, `flags_of`):
  - `--prior01 1`: `TreeModel.prior` returns mean 0 and log variance 0 in all 16 dimensions, in both backends (`nimiwae/model.py`, `nimiwae/jax/model.py`; the model's saved config says `fixed_prior`). `prior_head` stays in the parameter tree and is not read: the gate PyTorch = JAX shows its gradient exactly 0 in both (`unused_zero`). Refused with `--d101 1`.
  - `--origin 1`: `nimiwae/jax/flow.py::CondFlow.at_origin` (per layer `Coupling.at_origin`): the layers' inputs are recomputed forward from the draw e (values only); going back, each layer's known input takes z's path from the forward spline (x + ((y − sg y) − (g(x) − sg g(x))) / g′(x)), and the log determinant is minus the forward spline's log slope there. No spline is inverted. `TreeModel.log_q_fixed(..., origin)` uses it; `sample_latent` hands the draw back. JAX only; the saved training state says `origin`. Needs `--q flow`.
  - `--clip2 1`: `nimiwae/jax/train.py::clip_by_side` in the step (the proposal's arrays and the generative side's, each by its own norm at 5, optax's form); the optimizer's chain keeps its first place (an identity), so the optimizer's state has one layout. The step takes the choice as a value that is not an array (made when the step is compiled, as D93 am. 9's switch). The saved training state says `clip_sides`.
- **The stop** (every run, no switch): `LOOK_EVERY = 32`. At a look and at an epoch's end the summed loss and the parameters are read (`healthy`); the state of the last look that passed is held as plain dicts of device arrays (`pure_state`), with the inputs of the steps since. Not finite: `first_not_finite` goes back and takes those steps one by one; `step_report` (the step's own computation, compiled only when needed) gives the numbers at the first bad step; the trainer raises `NotFinite`; the command (`nimiwae/cli.py`) writes `nonfinite.json` (strict JSON: a number that is not finite is written as text), `model_nonfinite.pt` (the iterate's weights of just before that step, loadable as any saved model), an epoch line with a loss that is not finite, and ends with exit code 76. A folder with `nonfinite.json` is not trained again (76 at once).
- **Readings of the registration, said here:**
  1. *The look reads the parameters too.* Registered: "the summed loss is read". A step can leave a finite loss and parameters that are not finite (the loss is computed before the update); such a state would have been saved at the epoch's end. The epoch line is written with a loss that is not finite in that case too, so rule 1 reads it.
  2. *Where the repeat does not show it* (two runs of one step need not agree to the last digit, D96 am. 3; or the cause is not a step): `nonfinite.json` says `shown_again: false` and names no step; no `model_nonfinite.pt`; exit 76 all the same.
  3. *The readings' files are per run*, not one `out/d109_turn.json`: `out/<run>_turn.json` (the latent's place by checkpoint beside the base; `d93_pred`'s is `out/d93_pred_turn.json` of `POST=d93r`), `out/<run>_nonfinite_turn.json` (a copy of the run's `nonfinite.json`, so that the watcher serves it), `out/<run>_nonfinite_flow_turn.json` (the flow measured at the weights a stopped training kept), `out/d109_arms_flow_turn.json` (the flow measured on every package run with a finite checkpoint: the same reading as `POST=d109m`, on the new runs).
  4. *The queue's order:* seed 0 of both arms, the first look, then the second seeds, the look again, D107 three times. The two answers that matter (does the package hold, does it hold with the term) come first.
  5. *The rule's file* for D109's arms is `out/d109_apart_compare.json` (`POST=d107` takes its name as `D107_APART_NAME`); D93's `out/d93_remedy_apart_compare.json` is not written over. A training step asks the rule in a file of its own (`out/.d109_next.json`).
- **Also built, from D93 am. 10:** `PROBE=d93` with `D93_ARMS="pnw"` or `"pd101"` asks rule 1 first (a first training that came apart is not trained again; the step ends with exit 0). When the queue takes this bundle it tries its failed steps again: `d93_pnw` then ends without a training. A training that the trainer stops (exit 76) counts as a result in `PROBE=d93` too.
- **The measurement** (`nimiwae109_flow.py`, PyTorch, CPU; self-test 5 of 5): as registered. On the small frame's two-epoch runs it reads six checkpoints in 76 s (about 10 s a checkpoint after the frame is loaded). Not a result (two epochs, 300 plots), but it shows the step works and what to expect: on all six the joint clip at 5 is active at every batch (joint gradient norms 50 to 150; the proposal holds 18 to 43 % of the squared norm).
- **The steps** (`package_gpu.sh`): `POST=d109m` (the measurement: `out/d109_flow_turn.json`, lines in `out/d109_flow.log`); `PROBE=d109` (`D109_ARMS`: `pkg`, `pred`, `pkg_s1`, `pred_s1`, or letters `p` / `o` / `c` with `_pred` and `_s1`; one training a step; the checks of the parts first; rule 1 first; exit 76 = a result, the step ends with 0); `POST=d109` (the first look: rule 1, what a stopped training wrote, the latent's place, the flow; a training that stopped for another reason is named and the step fails, so that a later start does it again).
- **The queue** after `batch_e`: `d109_measure`, `d109_pkg`, `d109_pred`, `d109_look`, `d109_pkg_s1`, `d109_pred_s1`, `d109_look2`, `d107_d109_pkg` (`out/d107_d109_pkg_compare.json`), `d107_d109_pred` (`out/d107_d109_pred_compare.json`), `d107_d109_pred_on_pkg` (`out/d107_d109_pred_on_pkg_compare.json`), then `batch_f | @unpack ../nimiwae70_gpu_next4.tar`.
- **Gates** (all on the code as committed):

| gate | result |
|---|---|
| the parts, no data (`tests/nimiwae_d109.py`) | at the known origin = the analytic inverse in float64 (gradients within 4.9e-14 of the largest entry, bar 1e-7; e returned bitwise; log determinant within 1.6e-13); in float32 the two differ by 2.2e-6 / 8.7e-5 / 1.4e-2 of the largest entry at last-layer sd 0.02 / 0.05 / 0.10, nothing not finite; a clip per side = optax on each side alone (bitwise in eager mode, 1e-12 compiled); the report's arithmetic |
| the stop (`tests/nimiwae_d109_stop.py`) | the looks change no number (a look every 3 steps = a look at the epoch's end on 175 of 175 tensors); each switch changes the training; one step's batch weights made NaN (epoch 2, step 3): stopped and named there under a look every 3 steps, a look at the epoch's end, and the package with the term (the saved state is the first epoch's, the weights handed back are finite); through the command: exit 76, strict JSON, `model_nonfinite.pt` loads, rule 1 `came_apart`, the same command again 76 without training; an unread array made NaN from outside a step, the loss finite: stopped at the next look, `shown_again: false`, no step named, 76 |
| switches off = the trainer of before (commit `d559ca1`'s package beside the new one, one process, 7 setups: cft, with the term, with D101, the plot level, the term with fixed weights, a Gaussian proposal, hir) | identical on every tensor (largest difference 0) |
| resumed = straight | identical: cft, cft with the package, cft with the term, cft with the term and the package, hir, hir with the package |
| PyTorch = JAX, every configuration (67, of which 7 new: the fixed prior, the known origin, both; a Gaussian proposal with the fixed prior; the known origin with D101; both with the disturbance latent; the predictive score with the fixed prior) | 67 of 67 on the real frame's sample and on the small frame; the new ones differ by at most 3.4e-5 (the bar is 5e-3) |
| the D99 reference (`nimiwae_golden.py diff`) | 246 files, 0 differ |
| verifier | 170 of 170 (real), 169 of 169 (small frame) |
| port tests (tensors, model) | identical; gradients within 1e-5 |
| self-tests (`nimiwae70_cv.py`, `nimiwae_golden.py`, `nimiwae98_turn.py`, `nimiwae93_diag.py`, `nimiwae105_frame.py`, `nimiwae109_flow.py`), `tests/nimiwae_d107.py` (8 of 8), `tests/nimiwae_d93_apart.py` (9 of 9) | pass |
| the bundle through the queue on the small frame | the folder as the machine has it (every step before `batch_e` done, the queue of the bundle before waiting), the bundle packed from `stub105/data_val`, 2 epochs: the queue took it and ran the 10 new steps, 0 failed, 0 tracebacks, 51 minutes (the measurement 89 s; four trainings about 7 min each). Both arms `compare107`; the three D107 files written (`no_gain` on two-epoch runs: not a result); the look's reading of a package run shows the prior at mean 0, sd 1. By hand: `d93_pnw` with a loss that is not finite in its log: not trained, exit 0; the term's arm with one step's batch weights made NaN in the second epoch: the trainer stops and names epoch 2, step 30 (seen at the look of step 32), the step ends with 0; that step again and the second seed: not trained, 0; the look: the stopped run's two files written; D107 on that arm: `not_adopted` without a comparison; an unknown arm, a look with no arm there, a second seed before the first: exit 1 with the reason; the arm `oc`: trained with `origin` and `clip2` only |

- **What the small frame cannot show:** whether the package holds at 1,803 steps an epoch (D93 am. 10: the trial could not show `d93_pnw`'s failure either). That is what the runs are for.
- **The bundle:** `nimiwae_r8/nimiwae70_gpu_next3.tar`, code only: 1,464,320 bytes, 74 members, the last the end mark; `data.md5` is the frame `d105`'s (`1ef51a1fc4460b5872f8f105b3b4fd2d`). Built from the tree of this commit and checked against the commit after it was made. It does not carry `d102_lines.parquet` (5.5 MB in the bundles before: no step of this list reads it, and the machine's folder keeps its own). **Handing over: the one file beside the `nimiwae70` folder; the queue takes it at `batch_e` by itself.** On the machine: the measurement about 10 minutes, four trainings of 1.5 to 1.7 hours (two if a first training comes apart), the looks and D107: 7 to 8 hours.

**D109 amendment 2 (2026-12-06; the code read a second time before it is left to run: one change to a step, none to the model or the trainer).**
- **Read again, nothing found:** the prior in both backends and every place it is read (all go through `TreeModel.prior`; `prior_head` is read nowhere else); the draw, and DReG's fixed density at the draw's known origin (`log_q_fixed`, `CondFlow.at_origin`, `Coupling.at_origin`: the known input keeps its value, its path is (dy − dg/dθ dθ) / g′(x), the log determinant is taken again at that point); the step, the routing of the two gradients and the clip per side (one rule, `is_proposal`, assigns the sides for both); the looks, the repeat and what a stopped training writes; the command; rule 1; the steps and the queue. The compiled step donates no buffer, so the state held at a look stays valid on the card.
- **Against the machine** (the watcher at 00:44): every step of this bundle's `queue.txt` before `batch_e` is done there except `d93_pnw` (failed; the new code ends it without a training) and the three that are still to come (`d93_pd101_s1` in training, `d107_pnw`, `d107_pd101`). Of the runs `POST=d109m` reads, `d93_pp_pred` stops at epoch 48: its checkpoint 60 is skipped, as built.
- **One weakness, changed:** `tests/nimiwae_d109.py` stands before every training of `PROBE=d109`. It compares in float64 and bitwise, and had run on a CPU only; on the machine it would have run on the card, a setting it was never tried in. It checks the arithmetic, not the device: the step now runs it with `JAX_PLATFORMS=cpu` (11 s here, PASS). A failure of that check for a reason of the device would have kept all four trainings from starting.
- **The bundle** was packed again from this commit under the same name (`nimiwae_r8/nimiwae70_gpu_next3.tar`) and checked against it; only `run.sh` differs from the first build.
- **The watcher's page, on the user's word (01:05):** the page showed a comparison's outcome and not its numbers, and its rescoring table read only the older ruler's rows (`rows91`: two runs). `nimiwae_watch.py` now reads the D93 ruler's rows too (`rows93`, a column says which plots a row was scored on) and puts under each comparison line the numbers it was decided on (`compare_tables`: the reference's score, the arm's, the arm less the reference with its 5th and 95th percentile, in %, the cases; for two trainings a side also seed by seed, what two trainings of one setup differ by, and how the rule reads it). The tables are built in Python as text and the page shows them as they are. Checked: on the machine's own seven comparison files (the numbers are those of the files), on a file of another form (no table), the page's script under node on the machine's data and on the small frame's (every table's rows as wide as its header; nothing shows as undefined), the new page on an old server's data, and the server itself on the small frame's folder. It reads files only and touches no run. The bundle was packed a third time under the same name so that unpacking does not put the older page back; the page shows after the watcher is started again.

## D108 — An audit of the model for values and gradients that are not finite (user, 2026-12-05, on `d93_pnw`'s losses: "that means there is an issue with the gradient flows or semantics. thoroughly check the models"; recorded with the findings, before any change to the model)
**What was read, line by line.** The configuration that trains: `nimiwae/jax/model.py` (the joint density and its DReG twin), `jax/flow.py`, `jax/growth.py` (`TimeCell` and its helpers), `jax/layers.py`, `jax/train.py` (the step, the predictive score, the optimiser), with the PyTorch twins for the meaning. Not read: the growth forms that are not candidates, and the scoring code (no gradient passes there).

**How it was checked** (two committed scripts on the code as it is, and the checkpoints already read on the machine):
- `tests/nimiwae_flow_stress.py`: the flow's spline and the model's flow in float32 against float64.
- `tests/nimiwae_gradient_fuzz.py`: one training step on the small frame with the parameters pushed to extremes: which of the three gradients (the bound's, DReG's, the predictive score's) stops being finite.
- `out/d93_pred_turn.json`, `out/d93_pp_pred_turn.json`, `out/d104_turn.json` (`nimiwae98_turn.py`, full frame): where the prior and the proposal sit, by checkpoint.

**Findings.**
1. **Nothing pins the latent's place, and the predictive term makes it run away.** Known since D98 am. 3 and D101 as a slow drift of the base; new here is its size with the term:

| run | epoch | largest prior mean over the 16 dimensions | flow dimensions (of 15) wholly outside the flow's box of +-5 | dimensions with the prior's sd at its hard limit on more than half the trees | effective draws of 32 |
|---|---|---|---|---|---|
| `d92_cft` (base) | 12 / 24 / 36 / 48 / 60 | 3.1 / 6.2 / 8.4 / 10.1 / 12.5 | 0 / 0 / 0 / 0 / 1 | 0 / 0 / 0 / 0 / 0 | 8.6 / 9.2 / 9.7 / 10.1 / 10.2 |
| `d104_cft` | 12 / 24 / 36 / 48 / 60 | 5.1 / 7.8 / 10.3 / 12.6 / 13.9 | 0 / 0 / 0 / 1 / 1 | 0 / 0 / 0 / 0 / 0 | 8.4 / 9.0 / 9.5 / 9.9 / 10.2 |
| `d93_pred` | 12 / 24 / 36 / 48 / 60 | 45 / 231 / 410 / 417 / 659 | 7 / 8 / 8 / 9 / 10 | 1 / 2 / 4 / 4 / 8 | 7.3 / 7.5 / 7.1 / 3.0 / 2.0 |
| `d93_pp_pred` | 12 / 24 / 36 | 69 / 442 / 863 | 10 / 13 / 11 | 1 / 4 / 12 | 6.9 / 5.8 / 2.7 |

   The prior p(z | statics) and the proposal can move together at no cost to the bound, and the decoder reads z through a linear layer that can absorb the move. A hard limit on a log variance passes no gradient once reached (D101). At 60 epochs of `d93_pred` three dimensions of the proposal sit at their limit too (sd 7.39).
2. **The flow is not safe in float32 once its conditioner is fed such values, and the proposal's gradient is where it breaks.** The proposal's gradient (DReG) needs log q(z) at fixed parameters as a function of z, and gets it by inverting the flow (`model.log_q_fixed`): a quadratic root per point, with a square root of a difference of products.
   - One spline, 200,000 points, parameters normal with the sd given (`nimiwae_flow_stress.py`, part A):

| sd of the spline's parameters | forward: not finite (value, log slope, gradient) | inverse: log slope not finite | inverse: gradient not finite (also at a draw of weight 0) | inverse(forward(x)) - x, float32: p99 / largest | the same in float64, largest |
|---|---|---|---|---|---|
| 1 | 0 | 0 | 0 | 2.6e-5 / 0.003 | 7e-12 |
| 3 | 0 | 0 | 0 | 0.075 / 0.99 | 2e-9 |
| 10 | 0 | 167 | 59 | 1.1 / 3.7 | 9e-9 |
| 30 | 0 | 493 | 168 | 3.3 / 6.5 | 3e-8 |
| 100 | 0 | 1,406 | 1,168 | 6.4 / 8.6 | 1e-7 |
| 300 | 0 | 4,032 | 2,427 | 8.3 / 9.7 | 3e-7 |

     The forward pass is finite at every size (values and gradient). The inverse is wrong by up to the width of the box (10) from a size of 3 and its gradient is not finite from a size of 10; at a draw of weight 0 the gradient is 0 x inf = nan.
   - The model's flow, 6 layers, with the last layer of each conditioner drawn at random (part B; a stress, not what a training gives): at a last-layer sd of 0.1 the conditioner gives spline parameters of sd 0.7 (largest 6.3), the smallest slope of one coordinate in one layer is 6e-5, and the inverse pass returns its input within 7e-9 in float64 but within 2.7 in float32. At 0.2 float64 fails as well (8.4): a layer may squeeze a coordinate by 1e-6 and more, and six layers multiply. The limits on bins and slopes (1e-3 of the box, 1e-3) allow it.
   - The conditioner of a coordinate inside the box reads the other coordinates as they are: at prior means of hundreds (finding 1) its inputs are a hundred times those it was started with. Not measured: its outputs on the real checkpoints.
   - One step on the small frame (`nimiwae_gradient_fuzz.py`; K 16, 256 trees, 64 copies; norms before the clip): with the flow at the identity every gradient stays finite, however far the other parameters are moved (every array x 2 and x 5; the generative arrays + noise of sd 0.3, 1, 3): PASS. With the flow's last layers moved, only DReG's gradient changes: norm 1.3e4 (sd 0.1), 2.0e4 (0.3), 1.6e10 (1), not finite in all 107 arrays of the proposal (3). The bound's gradient and the score's stay finite in every line.
3. **One entry that is not finite ends the run in one step.** The three gradients are summed and clipped by their joint norm (5): a norm that is not finite makes every parameter nan. The same clip ties the three while they are finite: at the start of a training the norms are 1.8e4 (bound), 1.0e4 (DReG), 28 (score), and whichever is largest at a step decides how much of the others is applied.
4. **The trainer goes on after a loss that is not finite** and saves its state after every epoch: `d93_pnw` trained five more epochs on nan, the last finite state was overwritten, and the scoring at the next checkpoint crashed. That the step of finding 2 is the one that ended `d93_pnw` is therefore **not shown**; why that run fails so much faster than the score as built is not shown either.
5. **The predictive score has two sides that do not share an objective** (a reading, not measured): the score is taken on the proposal's draws and weights at the practice copies, but the proposal's parameters receive DReG of the bound alone, and the copies are never in the bound. The generative side is pushed by bound + weight x score, the proposal by the bound on other inputs: there is no one quantity that both go up on.
6. **What holds** (read and fuzzed): the densities use `log_sigmoid`, `logaddexp`, `expm1` / `log1p` and a limit before every logarithm; the predictive variance is a sum of squares, not a difference; `IMPOSSIBLE` is -1e4, finite; padded slots multiply finite values by 0; the growth cell is a convex mix of values in (-1, 1). The observation scales (log sd of DIA, HT, crown ratio) have no limit: the fuzz reaches a gradient that is not finite only at a log sd of -40, out of reach of a training.

**The paper the user pointed to** (Yang et al., arXiv 2611.30835, "The KL Divergence Is Never Negative, Except in PyTorch"): closed-form KL values and gradients in float32 are noise where two distributions are close, because a second-order quantity is put together from first-order terms that cancel; its remedy is to write the quantity as a sum of non-negative terms, to compute from the parameters and not from rounded intermediates, and to code the gradient. The model calls no closed-form KL (searched). Its instance of the same failure is finding 2: the inverse recomputes from the rounded z what is known exactly (the e the draw came from), through a difference of products. The paper's remark that Adam turns a spurious gradient into a full-size step bears on finding 1: along a direction the bound does not see, any small persistent push is taken at full speed.

**Remedies, and which need a decision.**
- R1, no change to the model: the trainer stops at the first step whose loss or gradient is not finite, keeps the state of before that step, and writes what was not finite (which gradient, which arrays, where the latent and the flow's parameters were); a first training asks the came-apart rule before it trains (am. 10 of D93). To build.
- R2, the same estimator computed soundly: DReG's fixed density at the draw's known origin, with no spline inverted: per layer, x_b(y) = x_b + [(y_b - sg y_b) - (g(x_b; theta(y_a)) - sg g)] / g'(x_b), log |dx/dy| = -log g'(x_b(y); theta(y_a)), g the forward spline. Tried in the scratchpad: the value is the known input exactly and its gradient equals the analytic inverse's within 5e-14 in float64 on a well-conditioned flow. It does not rescue a flow that squeezes by 1e-6 a layer: there the gradient itself is of the order of 1e17 and beyond. It changes the last digits of every training: a new reference under D99.
- R3, a change of the proposal (an arm): limits on the flow so that one layer cannot squeeze beyond what float32 carries, and a conditioner that reads standardised coordinates. D101 does the second.
- R4, a change of the model (an arm): pin the latent. D101 (the proposal in the prior's coordinates, limits that pass a gradient) with the predictive term is training now (`d93_pd101`); a prior fixed at N(0, 1), with the statics read by the decoder alone, is the other form.
- R5, a change of the training (an arm): the proposal's gradient and the generative one clipped apart.
**Decision.** R1 and R2 are built next (no change of what the model states). R3 to R5 wait for the reading of `d93_pd101`, which says whether D101 holds the latent with the predictive term on; they are the user's to choose.

## D107 — Two trainings per arm: a difference counts when it is beyond what two trainings of one setup differ by (user, 2026-12-05: "yes to both: two seeds and diagnose the predictive score")

**Why.** D93 am. 5: the base's own setup trained with another seed differs from the base by 6.3 % on the size error (the no-harm bar is +1 %) and by +0.0009 Brier on E1 (bar +0.002). The plot bootstrap of a comparison holds the plots' sampling, not the training's, so one training against one called "harm" inside what trainings differ by (D104, D101).

**What is trained.** An arm that matters is trained twice, seed 0 (as always) and seed 1 (`--seed 1`, folder `<arm>_s1`), and read against the base's two: `d92_cft` (seed 0) and `d93_s1` (seed 1). First use: D105's `d105_stand` and `d105_stand_s1`.

**Readings** (the D93 ruler, held + VAL plots, the instances all four runs score, plot bootstrap 5 to 95 %), for each of E1, E2, E3 (Brier), the size error (a ratio) and G1 (yr):
- *seed by seed:* arm less base at seed 0, and at seed 1;
- *averaged:* the mean of the arm's two less the mean of the base's two, instance by instance, with its interval;
- *the spread:* the larger of |base at seed 1 less base at seed 0| and |arm at seed 1 less arm at seed 0|.
- A difference is **shown** when the two seed-by-seed differences have the same sign, the averaged difference is larger in size than the spread, and its interval excludes 0.

**Rule.** Harm: a worsening that is shown on E1, E2, E3, the size error or G1 and whose averaged 95th percentile is above the D91 bar (+0.002 Brier, +1 % size, +0.05 yr). Gain: an improvement that is shown on E1 or the size error. `adopt`: no harm and a gain (the user's to accept, as before); `no_gain`: neither; `not_adopted`: harm.

**What it cannot do, said before any run.** With two trainings a side, the averaged difference still carries about what one training varies by (on the size error, of the order of 5 %). A harm or a gain smaller than the spread cannot be shown: the +1 % size bar is not decidable at two seeds, and this rule does not pretend it is. On E1 the spread seen so far (0.0009) is under the bar (0.002). A measure that matters at 1 % needs more seeds: 1.7 h of GPU a training, the user's call where a reading is close.

**Options.** (1) This rule: taken. (2) Keep one training against one with the registered bars: rejected, it called harm inside the noise (D93 am. 5). (3) Four or more seeds a side from the start: not now (7 h and more an arm); taken up where a reading is close. (4) Bars scaled by an estimated variance of trainings: rejected, one pair gives no usable variance.

**Not changed:** past verdicts, D93's bars for its own arms, the ruler, the base.

**Am. 1 (2026-12-05; built and checked; nothing has trained).**
- **The comparison:** `nimiwae/compare.py::compare107`, `python -I nimiwae70_cv.py --out OUT --compare107 --bases BASE,BASE_S1 --arms ARM,ARM_S1 [--cmp-name FILE]` (seed 0 then seed 1 of each; four different runs, all on the D93 ruler: it stops otherwise). Per measure the file gives `seed_0`, `seed_1`, `averaged` with its 5th and 95th percentile, `spread_base`, `spread_arm`, `spread`, `shown`, `worse` / `better`, `harm`; then `harm`, `gains`, `verdict`, and the four comparisons it is made of in full.
- **Readings of the registration, said here:** (1) "the instances all four runs score": the averaged difference is taken on the instances scored by all four, and the comparison stops when they are under 99.5 % of the base's (a run that scores other trees is not this comparison); the seed-by-seed differences and the spread are each taken on the instances their two runs share, as every comparison before. (2) The spread is in the measure's own unit: for the size error the ratio of seed 1 to seed 0 less 1. (3) A harm counts on all five measures, a gain on E1 and the size error only, as registered; `adopt` in the file names the arm only with verdict `adopt`, and is the user's to accept.
- **Its test** (`tests/nimiwae_d107.py`, made-up runs whose every difference is known): the numbers (F1); a gain beyond the spread is `adopt` (F2); the same gain inside the spread is `no_gain` (F3); seeds that disagree in sign show nothing (F4); a worsening beyond the spread and above the bar is `not_adopted` (F5), under the bar it is no harm (F6); an averaged difference beyond the spread whose interval over plots includes 0 shows nothing (F7); a run that is not scored, a run named twice or one base alone is refused (F8). 8 of 8.
- **Run modes** (`package_gpu.sh`): `D105_ARMS="stand_s1" PROBE=d105` trains the arm `stand` with `--seed 1` into `out/d105_stand_s1` (the same gates first); `POST=d107` runs the test, puts the four runs on the D93 ruler (runs already scored are kept) and writes `out/d107_d105_stand_compare.json` (`D107_BASES`, `D107_ARMS`, `D107_NAME` name others). The watcher serves the file.
- **The queue** (`queue.txt` of every bundle from here on): after `batch_b` come `d93_diag` (D93 am. 7: short, CPU, first because the next arm is built on its answer), `d105_stand`, `d105_all`, `d105_score`, `d93_score2`, `d105_stand_s1`, `d107_stand`, then `batch_c | @unpack ../nimiwae70_gpu_next.tar` and `batch_d | @unpack ../nimiwae70_gpu_next2.tar`. A queue that took the first D105 bundle (am. 2 of D105: its list ends at `batch_c`) takes this list with the code-only bundle `nimiwae70_gpu_next.tar` and goes on with what is not done: `d93_diag`, `d105_stand_s1`, `d107_stand`, then it waits at `batch_d`.
- **Not recorded by a run:** `q.json` does not keep the seed; the folder name carries it (`_s1`), and the two trainings differ from the first step (small frame: loss of the first epoch 171.7 against 284.5).
- **Checks before the bundle** (no model, tensor or training file is changed: against commit `8272cfe` the package differs in `compare.py` and in the options of `cli.py` only, so the verifier, the port tests and PyTorch = JAX are those of D105 am. 2):

| check | result |
|---|---|
| self-tests (`nimiwae70_cv.py`, `nimiwae_golden.py`, `nimiwae98_turn.py`, `nimiwae93_diag.py`, `nimiwae105_frame.py`) | PASS |
| `tests/nimiwae_d107.py` | 8 of 8 |
| the D99 reference: every comparison made anew with this code (models, scores and the JAX training as made at `8272cfe`) | 246 files compared, 0 differ |
| the comparison on four small-frame runs (two epochs each) | runs to the end; 23,994 of 23,994 instances scored by all four |
| small frame through the queue, a queue that took the first D105 bundle (it waits at `batch_c`; the code-only bundle arrives) | takes it, runs `d93_diag` (5 min), `d105_stand_s1` (399 s), `d107_stand`, waits at `batch_d`; 0 failed steps, 0 tracebacks |
| small frame through the queue, the machine's state of today (it waits at `batch_b`; `d93_pp_pred` and `d105_all` marked done; the rebuilt full bundle arrives, the code-only one after it) | takes it, runs `d93_diag` first, `d105_stand`, `d105_score`, `d93_score2`, `d105_stand_s1`, `d107_stand`, takes `batch_c`, waits at `batch_d`; 0 failed steps, 0 tracebacks |

- **Bundles (from this commit):** `nimiwae_r8/nimiwae70_gpu_d105.tar` is built again, full, under the name the machine's queue waits for (the build of 04:48 was never unpacked there: on 2026-12-05 13:00 the queue still waited for the file, and the user chose to wait for this one), and `nimiwae_r8/nimiwae70_gpu_next.tar`, code only, the same code. Handing over: both files beside the `nimiwae70` folder. With both there the queue ends waiting at `batch_d` whichever D105 bundle it took.
- **The bundles' check against commit `70d6ac2`** (each unpacked into an empty folder): `nimiwae70_gpu_d105.tar` 296,601,600 bytes, built 13:14, 78 members, the last `nimiwae70/bundle.end`; its 60 code files equal the commit; `data.md5` and the md5 of its `data/seq.parquet` are `1ef51a1fc4460b5872f8f105b3b4fd2d` (the frame `d105`). `nimiwae70_gpu_next.tar` 6,881,280 bytes, 72 members, the last the end mark; the same 60 code files, no `data/`, the same `data.md5`. `run.sh` and `queue.txt` are equal in the two; `bash -n` passes on `run.sh` and `queue.sh`. The build of 04:48 (296,550,400 bytes, commit `8272cfe`) is replaced on this side; a copy of it on the GPU machine must not be used beside this one.
- **Taken by the machine's queue 2026-12-05 13:21** (08:21 on its clock): `batch_b` unpacked the rebuilt bundle and `d93_diag` started.
- **The watcher's page, found then (user: "cannot read the server: SyntaxError: JSON.parse"):** `data.json` carried the NaN losses of `d93_pp_pred` (from epoch 45) as the bare word `NaN`, which Python writes and reads and a browser refuses, so the page showed nothing. No run and no reading is touched (the readings of this file by script were never affected). Fixed in `nimiwae_watch.py` (`strict_json`: a number that is not finite becomes null; the page already skips a missing point); tested on the machine's own `data.json` of that minute and on the trial folder. It reaches the machine with the next bundle, or by copying the one file; either way the watcher has to be started again to use it.

**Am. 2 (2026-12-05; MEASURED on the GPU machine through the queue: `out/d107_d105_stand_compare.json`, epoch 60; the first use of the rule, on D105's `stand`).**
- **The runs:** bases `d92_cft` (seed 0), `d93_s1` (seed 1); arm `d105_stand`, `d105_stand_s1`. Both trainings of the arm held (monitor bound 2.166 and 2.083 at epoch 60, each its largest value). 535,620 of 535,620 instances are scored by all four.
- **The readings** (arm less base; averaged with its 5th to 95th percentile over plots; the spread of the base's two and of the arm's two):

| measure | seed 0 | seed 1 | averaged | spread, base / arm | shown |
|---|---|---|---|---|---|
| E1 (Brier) | −0.00117 | −0.00124 | −0.00121 (−0.00182 to −0.00059), −2.6 % | 0.00092 / 0.00085 | yes: better |
| E2 (Brier) | −0.00077 | −0.00086 | −0.00081 (−0.00093 to −0.00069), −1.0 % | 0.00003 / 0.00006 | yes: better |
| E3 (Brier) | +0.00026 | −0.00015 | +0.00006 (−0.00008 to +0.00020) | 0.00024 / 0.00016 | no |
| size error | +0.3 % | −6.1 % | −3.0 % (−3.8 % to −2.3 %) | 6.3 % / 0.4 % | no |
| G1 (yr) | −0.0006 | −0.0005 | −0.0005 (−0.0017 to +0.0004) | 0.0002 / 0.0003 | no |

- **By the rule:** no harm (nothing shown worse); a gain shown on E1. **Verdict `adopt`: `d105_stand`, the user's to accept.**
- **What the numbers carry, said plainly:**
  - *E1:* the two seeds give nearly the same difference, each with an interval under 0; the averaged gain is 1.3 times the spread. It is small: 0.0456 to 0.0444.
  - *E2:* shown by a wide margin (13 times the spread); a gain is not registered on E2, so it does not enter the verdict.
  - *Size:* nothing is shown. The arm's two trainings agree (0.1277, 0.1271) and so does the base at seed 0 (0.1273); the base at seed 1 stands apart (0.1354), and the averaged −3.0 % is that one training. Three of the four trainings sit at 0.127.
  - *The spread is one pair a side.* A third seed a side (two trainings, about 3 hours) would say more on E1; the rule as registered does not ask for it.
- **By checkpoint, the arm at seed 1** (its own scores, one scoring seed; epochs 12 to 60): E1 0.0471, 0.0456, 0.0444, 0.0430, 0.0425; size 0.1440, 0.1334, 0.1301, 0.1261, 0.1270 (the other three runs: D105 am. 3).
- **If accepted:** the base of later arms is `d92_cft`'s setup with `--stand 1` on the frame `d105`. The arms already registered against `d92_cft` (D93 am. 8) stay as registered. Owed before any product from it: the layer's port to the package (D99), and the production choice, which is still the user's.
- **The queue after it:** took `batch_c` at 17:48 and waits at `batch_d` for `../nimiwae70_gpu_next2.tar` (the bundle of D93 am. 9, handed over at 15:35 under both names).

## D105 — Before a tree's first record: what the stand shows at that visit as plain inputs, measured in the open first (user, 2026-12-05: "Revise the model (semantically) thoroughly, and let me know what we can improve to make the prediction better (fixing loose variables). Especially when it comes to pre-debut."; on the report: "yes start with step 1, and prepare the D93 arms"; then "prepare all the proposed fixes to run one after another"; recorded before the open test is run on the real frame and before any model code)

**What the review found** (a reading of `nimiwae/constants.py`, `model.py`, `growth.py`, `tensors.py`, `benchmarks.py`, `posterior.py` and of D86, D93, D101 to D103; no run).
1. Before the first record the adopted form (`cft`) is a free starting size and a free rate per interval; the only evidence there is the tally rule (no record: below the limit, or not yet at breast height, or outside the sampled area), which can only speak against a tree being there.
2. The birth date (z0) and the size path are two accounts that do not constrain each other: the decoder never reads z0 (D70, so that growth is not read as age); existence is "the diameter is at the smallest tally level" times "past breast height". Nothing says that the diameter at breast height is 0 on the day a tree reaches breast height.
3. Height is a second free path, tied neither to the diameter nor to 4.5 ft at the birth date.
4. What the stand shows at a visit before the first record reaches the size path through the subplot level only: its pooled records carry no "same species as this tree" (D103, the covariates audited: 4 % of the back-cast); the seedlings counted on the microplots, the stand's age and its size class are not in the frame at all.
5. D93's two levers for these slots (the predictive score on practice copies, the plot level) were never trained (D93 am. 4 queues them).
6. The latent's scale is not identified and drifts (D101; not part of this entry).

**Step 1, in the open (`nimiwae105_open.py`, with a selftest; the stand's columns from `nimiwae105_frame.py`, with a selftest).** The size benchmark's hidden records on the fold's held plots, boosted regressions fitted on the benchmark's instances of the fit plots: the lines K2, K3, K4 of D103's audit refitted (recorded there: 0.183, 0.151, 0.135; `d92_cft` 0.124), then K4 with one group added, each against K4 by the paired plot bootstrap:

| group | what |
|---|---|
| `age` | the birth date as the model's prior holds it (the first visible record that has a prior: exp(`af_mu`) years, `l0` of them below breast height): the years since breast height at the hidden visit and at the first visible record, their ratio, the prior's width |
| `seed` | the seedlings counted at the hidden visit on the plot's OTHER microplots, of the tree's species and of all, and how many microplots that is |
| `seed_own` | the same on the tree's own microplot; read apart: a benchmark tree stood in that microplot, so the count can hold the tree itself |
| `stand` | the stand's age and size classes at the hidden visit; its age and size class at the first visible record's visit |
| `small` | the other trees under 5 in at the hidden visit, of all species and of the tree's, on its subplot and on the plot's other subplots (how many, their mean diameter) |

K5: K4 with `age`, `seed`, `stand`, `small`. Beside the size lines: **the bare form of a path tied to the birth date** (the first visible diameter x (years since breast height then / at the first visible record) ^ p, in [1 in, the first visible diameter], one fitted exponent), and **existence** in the open for the first time: the benchmark's labelled slots before the first visible record (a hidden record: there; a clean visit before the real first record: not there), a boosted classifier, the Brier score, the lines E3, E4 and E4 with each group.
- **Fields, read in the FIADB guide (9.4) before use.** SEEDLING.TREECOUNT_CALC (3.9.13, 3.9.21): live stems under 1.0 in on the microplot by species and condition, conifers from 6 in tall and hardwoods from 12 in; before field manual 2.0 a 6 stood for six or more, so every record is capped at 6 (R4: 4.8 % of the records of manual 1 are a 6, 8 % of the later ones are above 6). COND.STDAGE (2.5.18): the field's stand age, 0 on nonstocked land; STDSZCD, FLDSZCD (2.5.19, 2.5.20). All joined by natural ids (the subplot visit, the species).
- **Seedlings that are not known.** A microplot without forest; and a state's inventory year in which fewer than 40 % of the forested microplots carry a seedling record: Georgia 1997 (20 %); every other state and year of R4 has 51 % or more (188 state-years looked at before this entry). A forested microplot without a record in a counted year has no seedlings.

**Readings, fixed before the test is run.**
- A group *carries* on size if K4 with the group against K4 has the 95th percentile of the paired bootstrap below 0; on existence the same for E4. Read on the held plots of fold 0, as every open line so far.
- **The frame rule `stand`** (below) gets each of `seed`, `stand`, `small` that carries on size or on existence. A group that carries on neither stays out, and is said so.
- **`seed_own` stays out of the rule this round whatever it shows.** For a tree that stood in the microplot the count of its species can be the tree itself; for a tree first seen at the subplot level it is its neighbours. One channel with two meanings would be learned from the first kind (where the labels are) and applied to the second (where the completion is). Its line is reported.
- **`age`:** if it carries (size or existence), the size path before the first record is tied to the birth date in a new form (registered as D106 before its code). If it does not, the birth date as the prior holds it adds nothing to what the stand and the first reading say, the form is not built in this round, and that is reported to the user with the numbers.
- The bare form's line is a reading: how far a path from 0 at the prior's median birth date lands from the truth on its own.

**The frame `d105`** (`nimiwae105_frame.py`: `d104` plus 16 columns `st_*`; every row, the order and every column of `d104` unchanged): seedlings (`st_seed_same_own`, `st_seed_all_own`, `st_seed_same_oth`, `st_seed_all_oth`, `st_micro_oth`), the stand (`st_age`, `st_stdsz`, `st_fldsz`: the subplot's forest conditions weighted by their share, the frame's own weights), the other trees under 5 in (`st_small_{n,dia}_{sub,oth}`, `st_small_same_{n,dia}_{sub,oth}`; a tree's own record is never counted). The frame holds every column; the rule decides what a model reads.
**The frame rule `stand`** (`--stand 1`, off by default; with it off a model's tensors are those of `d104` with its own rules, which is checked): the carried groups as covariate channels of every slot, after all others (so a slot before the first record is read with them, as plain inputs: measured quantities are not left to a latent). Counts as log1p, diameters in 5 in, the stand's age as log1p over 5, the size class as flags, a flag for "not known" beside every channel that can be unknown.

**Runs (fold 0, JAX, 60 epochs, on the adopted setup), each against `d92_cft` on the D93 ruler with D93's bars** (no harm: 95th percentile at most +0.002 Brier on E1, E2, E3, +1 % size, +0.05 yr G1; gain: 5th percentile above 0 on E1 or size; held + VAL plots, the held plots alone beside them; the design check and the sharpness as readings): `d105_stand` (the rule alone) and, last in the queue, `d105_all` (the rule with D93's two levers, and with D106's form if that is built): what the levers give together. D93 am. 4's second seed says what two trainings differ by, and is read the same way here.

**Not built in this round, with the reason.** *Height from the diameter* (item 3): the D103 forms have it, `cft` does not; for `cft` it is a new form in both frameworks, and in the open the first record's height and crown together are 2.7 % of the back-cast. *The latent's scale* (item 6): D101 is measured (+3.8 % size, not adopted); what is missing to read it is what two trainings differ by, which D93 am. 4 measures.

**Before the GPU:** the open test's result recorded here as an amendment; then the rule's own test (`tests/nimiwae_d105.py`, as D104's), PyTorch = JAX, the verifier, the port tests, the self-tests, the reference of D99 with the rule off, resumed = straight, every step on the small frame, the bundle's modes dry.

**Am. 1 (2026-12-05; MEASURED in the open, `nimiwae105_open.py` on `d104` with the truth database; `nimiwae_r8/out_d105/d105_open.json`, 78 s; no model code yet).**
- **The instances are D103's:** 5,827 hidden records of 3,662 lineages on the held plots, fitted on 21,310; K2 0.1831, K3 0.1513, K4 0.1347 here (recorded 0.183, 0.151, 0.135). `d92_cft` on them: 0.124. Existence: 6,868 labelled slots before a first visible record (84.8 % there), fitted on 25,520.

| group added | size: mean abs log DIA error | against K4 (5 to 95 %) | existence: Brier | against E4 (5 to 95 %) | carries |
|---|---|---|---|---|---|
| none (K4, E4) | 0.1347 | | 0.0253 | | |
| `age` | 0.1340 | -0.5 % (-1.6 to +0.5) | 0.0263 | +4.0 % (-0.4 to +9.0) | **no** |
| `seed` | 0.1339 | -0.6 % (-1.1 to -0.1) | 0.0252 | -0.6 % (-3.5 to +2.3) | size |
| `seed_own` | 0.1341 | -0.4 % (-1.0 to +0.2) | 0.0252 | -0.4 % (-3.7 to +2.9) | no (and out by the registration) |
| `stand` | 0.1325 | -1.6 % (-2.7 to -0.5) | 0.0234 | -7.4 % (-12.9 to -1.5) | size and existence |
| `small` | 0.1343 | -0.3 % (-0.9 to +0.3) | 0.0240 | -5.2 % (-10.2 to -0.3) | existence |
| `age`, `seed`, `stand`, `small` (K5, E5) | 0.1323 | -1.7 % (-2.9 to -0.6) | 0.0226 | -10.8 % (-16.7 to -4.2) | |
| the same with `seed_own` | 0.1320 | -2.0 % (-3.2 to -0.8) | 0.0225 | -11.2 % (-17.3 to -5.4) | |

  Other lines: E3 0.0353, the base rate 0.1288; no growth 0.4976; the bare form 0.2459 with the fitted exponent 0.75.
- **Where.** Size, K4 then K5, by years back: under 6: 0.093, 0.090 (n 2,035); 6 to 11: 0.127, 0.126 (2,276); 11 to 16: 0.192, 0.191 (1,145); 16 and more: 0.231, 0.224 (371). By the hidden diameter (mean signed error): 1 to 2 in 0.376 (+0.35), 0.364 (+0.32) (n 560); 2 to 3 in 0.196 (+0.09), 0.195 (+0.08) (888); 3 to 5 in 0.091, 0.090 (4,379). Natural 0.126, 0.125; planted 0.147, 0.143. Existence, E4 then E5: under 6 years back 0.0000 (2,035 slots, all there); 6 to 11: 0.0125, 0.0129 (2,417; 94 % there); 11 to 16: 0.0466, 0.0405 (1,552; 74 %); 16 and more: 0.0827, 0.0706 (864; 43 %).
- **By the registered readings.** (1) **The rule `stand` gets `seed`, `stand` and `small`**; `seed_own` stays out. (2) **`age` does not carry** (size -0.5 % with an interval across 0; existence +4.0 %): the birth date as the prior holds it tells nothing of the hidden sizes or of existence beyond what the first reading, the neighbours and the stand say. **D106 (the size path tied to the birth date) is not built in this round.** The bare form alone is far off (0.2459, worse than K2; the 1 to 2 in records +0.48 too large; the prior's median puts 2.2 % of the hidden records before breast height, where the tree stood). The two accounts stay unlinked in the model; that is a matter of coherence, and this test gives no reason to expect a better prediction from linking them.
- **What to expect of the rule, said before its run.** On size every open input together reaches 0.1323, and the model stands at 0.124 without them: a size gain is expected small or none. The open gain is on existence at 11 years back and more, which is E1's ground. One training against one is read against what two seeds differ by (D93 am. 4).
- **Seen on the way.** The smallest hidden records carry the error: 1 to 2 in is 10 % of the records and 27 % of the summed error of K4, and every open line puts them a third too large (+0.35 in the log). The model's own error by hidden diameter is in the D93 ruler's rows; to be read there before anything is built on it.
- **Runs, as registered, without D106:** `d105_stand` (the rule alone) and `d105_all` (the rule with `--plotpool 1 --pred 1`).

**Am. 2 (2026-12-05; the frame `d105` and the rule `stand` are built and checked; nothing has trained).**
- **The frame:** `nimiwae_r8/d105` (`nimiwae105_frame.py` on `d104` with the truth database, 57 s): 6,943,790 rows, `d104`'s 146 columns unchanged and 16 `st_*` columns; md5 of `seq.parquet` `1ef51a1fc4460b5872f8f105b3b4fd2d`. Known on the rows: seedlings on the other microplots 93.7 % (not known exactly where the plot has no other counted microplot: 438,432 rows), the stand's age 99.82 %, its size classes 99.82 % (118 rows with a class and no age); a mean diameter of the small trees is missing exactly where their count is 0 (all four pairs, every row). The state-year without seedling counts is Georgia 1997, as registered.
- **The rule as built** (`--stand 1`; `nimiwae/constants.py`, `tensors.py::stand_channels`): 26 covariate channels of every slot, after all others, at the registered scales. Seedlings on the other microplots of the tree's species and of all (log1p), "not known", the number of those microplots over 3; the stand's age (log1p over 5), "not known"; STDSZCD as four flags (1, 2, 3, 5) and "not known"; FLDSZCD as six flags (0 to 5) and "not known"; the other trees under 5 in on the subplot and on the plot's other subplots, of all species and of the tree's: log1p of how many (four channels), their mean diameter in 5 in (four). **One reading of the registration, said here:** a mean diameter where there is no small tree is 0 without a flag of its own: it is not "not known", there is no such tree, and the count beside it says so (checked on every row at build time; a frame where it does not hold stops the build). The model code is the width of the covariates (`model.py`, one line); the JAX model takes its width from the PyTorch one. `seed_own` is in the frame and not read.
- **Runs** (`package_gpu.sh`: `PROBE=d105`, `POST=d105`): `d105_stand` = the base's setup (`d92_cft`: its rules, growth law and K from its own record) with `--stand 1`; `d105_all` = with `--stand 1 --plotpool 1 --pred 1`; then the D93 ruler on the base and the arms and D93's bars into `out/d105_compare.json`. The rule's test runs first on the machine.
- **The queue:** the bundle's `queue.txt` keeps the first list's lines and adds `d105_stand`, `d105_all`, `d105_score`, then `d93_score2` (D93's comparison once more: an arm of the first list that failed is tried again when the queue starts anew after the unpack, and its scoring step is done by then; with nothing new it rewrites the same file) and `batch_c | @unpack ../nimiwae70_gpu_next.tar` (a later bundle, if one is made; `touch out/QUEUE_STOP` ends the wait).
- **The code read whole before the bundle (user: "go over the semantics of the code and make everything is correct as we intend").** `nimiwae105_frame.py`, `nimiwae105_open.py`, the rule in the package, its test, the bundle script's new modes, the queue and the watcher. Against the truth database: `base_subplot_cond` is unique by (subplot visit, CONDID) and its shares sum to 1; STDAGE carries no codes (largest 195); every SEEDLING record sits on a forest condition, in the same key space; the frame's `real` slots are live records, so the small trees are live trees; a tree's own record is never among them, also when the benchmark hides it. Found and settled:
  - *A tie that the docstring did not say:* where two forest conditions hold the same largest share of a subplot, the size class is the larger code (23 of 489,685 subplot visits). Explicit and deterministic in the code (`arg_max` over the pair (share, code)); now said in the docstring.
  - *A second route for the 16 columns* (`nimiwae105_frame.py --check FRAME TRUTH.duckdb N`): rows of the frame recomputed by one SQL statement a quantity, straight from the truth tables and the frame's own live records, none of the builder's tables. 200,000 rows of `d105`: all 16 columns equal.
  - *A design point, as registered:* the adopted setup takes the hand-built neighbour inputs out (`nohand`), and this rule puts hand-built summaries of the small trees in. They are not the inputs that were taken out: these count the trees under 5 in, of all species and of the tree's own, on the subplot and on the plot's other subplots. Am. 1 measured in the open that they carry (existence -5.2 %); whether they add to what the subplot level already gives the model is what the run measures.
- **The check PyTorch = JAX: one draw could not tell rounding from a difference of the code (repaired in the check; no bar and no model code changed).** The gate failed here on the new predictive configuration (`d105_all`'s setup: the stand, the plot level, `cft`): gradient 0.00546 from the float64 reference against the bar 0.005, at `log_sd_dia`; PyTorch's own float32 gradient 0.0022 from it. The two configurations of the bound with the rule pass at 3.3e-5 and 3.8e-5. On the machine the gate runs before every JAX training, so this would have stopped every training after the unpack.
  - *First remedy, withdrawn:* the decoder's fresh weights on the 26 channels at a tenth made the first draw pass (0.0020), with PyTorch's own float32 at 0.0050: a pass by the luck of the draw.
  - *Measured over six noise draws on that test point:* JAX 0.00546, 0.00074, 0.00010, 0.00499, 0.00037, 0.00010; PyTorch float32 against its own float64 value 0.00223, 0.00101, 0.00021, 0.00558, 0.00022, 0.00003. With the new channels' weights at zero in all four layers that read them: JAX up to 0.00084, PyTorch float32 up to 0.0021. The rounding changes with the draw by two orders (the draws' weights are compared at float32's resolution) and reaches the bar in PyTorch itself; it is not the rule's.
  - *Second and third remedies, withdrawn:* a miss judged by the median over 5 draws passed on `d105` (0.00074) and failed on the small frame's trees: JAX 0.0109, 0.0122, 0.0003, 0.00003, 0.0438 against PyTorch float32's own 0.0024, 0.0023, 0.0004, 0.00003, 0.0651 (three bad draws of five; at the good draws both sit at 0.0003 and 0.00003: rounding, not the code). Judging only the draws where PyTorch float32 is within 0.001 of its float64 value passed on both frames, and one draw of `d105` showed why it would not hold on another machine: PyTorch float32 at 0.00102, a hair outside, with JAX at 0.0083. PyTorch's rounding on the GPU machine is not this machine's, so the rule must not hang on it.
  - *The repair* (`check_predictive`): the first draw decides when it meets the bars, as before: every configuration that passed passes with the same numbers. When it misses, 12 draws are made; the score must meet its bar (2e-4) at every draw, and the gradient its bar (5e-3) at a quarter of the draws or more (the lower quartile of the gradient difference over the draws is under the bar). The line gives every draw, PyTorch float32's own beside it. Why a quarter: about 3 draws in 8 miss the bar by rounding (9 of 24 on three test points), in JAX and in PyTorch alike, so a majority rule fails by chance on one run in three; a difference of the code misses the bar at every draw.
  - *It still catches a difference of the code:* over 12 draws on the failing test point, JAX given weights 2 % stronger on the stand channels in the decoder: 0.16 to 21.9 at every draw (lower quartile 0.23, score off by up to 0.097); one channel 10 % stronger in the decoder's subplot level: 0.15 to 1.37 (lower quartile 0.24); JAX's gradient to the decoder's covariate weights 2 % larger with the score equal: 0.020 at every draw. All three FAIL, under the bar at 0 of 12 draws. Nothing planted: under the bar at 10 of 12, lower quartile 0.0001.
  - *After it:* `d105`: 59 of 59; the new predictive configuration is judged over 12 draws (JAX 0.00009 to 0.0083, under the bar at 10, lower quartile 0.0001, score within 6e-6 at every draw). Every other configuration passes on its first draw, as before. On the small frame's trees the predictive checks pass too: the new one (under the bar at 8 of 12, lower quartile 0.0002) and `cfd`, the long-known miss there (9 of 12, 0.0002): that miss was rounding as well.
- **Checks before the bundle:**

| check | result |
|---|---|
| self-tests (`nimiwae105_frame.py`, `nimiwae105_open.py`, `nimiwae70_cv.py`, `nimiwae_golden.py`, `nimiwae98_turn.py`) | PASS |
| the rule's test `tests/nimiwae_d105.py` (C1 to C6) on `stub105/data` against `stub104/data` and on `d105` against `d104` | 6 of 6, both |
| D104's test `tests/nimiwae_d104.py` on `d105` against `d92` (the older rule on the new frame) | PASS |
| the 16 columns by a second route (`--check`, 200,000 rows of `d105`) | all equal |
| verifier on `d105` / on `stub105/data_val` | 170 of 170 / 169 of 169 (on `stub105/data` it stops as on `stub104/data`: that fixture has no VAL plots) |
| port tests (tensors, model) on `d105`, `stub105/data`, `stub105/data_val` | identical |
| resumed = straight, also with `stand + plotpool + pred` | equal on 183 of 183 tensors |
| the D99 reference (`nimiwae_golden.py`: models, scores, a JAX training, diff) | 246 files compared, 0 differ |
| PyTorch = JAX on `d105` (59 configurations, the three new ones among them) | 59 of 59 (the predictive check of `d105_all`'s setup over 12 draws, see above) |

- **On the small frame, through the queue as on the machine** (the first queue's folder as handed over, its seven steps marked done, the new bundle packed from `stub105/data_val` and copied beside it; 2 epochs): the queue took the bundle by itself (end mark seen), unpacked it over the folder and started again with the new list; `d105_stand` (the rule's test first: 6 of 6; 312 s) and `d105_all` (370 s) trained, `d105_score` wrote `out/d105_compare.json`, `d93_score2` rewrote `out/d93_compare.json` byte for byte, the queue then waited for `../nimiwae70_gpu_next.tar` and ended on `out/QUEUE_STOP`. 0 failed steps, 0 tracebacks in any step's log. The machine's gates were stood in for in this trial (they are the rows above).
- **Bundle (full: it brings the frame):** `nimiwae_r8/nimiwae70_gpu_d105.tar`, built from this commit with `LINES102=../nimiwae_r8/out_d102/d102_lines.parquet bash package_gpu.sh ../nimiwae_r8/d105 ../nimiwae_r8/nimiwae70_gpu_d105.tar`. Handing over is one copy: the file beside the `nimiwae70` folder on the GPU machine; the queue started from the first bundle takes it after its own steps. Built 2026-12-05 04:48 from commit `8272cfe`: 296.6 MB, 70 files; its 58 code files equal that commit; `run.sh`, `queue.sh`, `queue.txt` and `requirements.txt` are the script's own (the last one byte for byte the first queue bundle's); `data.md5` and the md5 of `data/seq.parquet` inside the tar are the frame's; besides the data, the only file the first queue's bundle did not have is `tests/nimiwae_d105.py`; the last member is `nimiwae70/bundle.end`.
- **Not built, as am. 1 says:** D106. *Height from the diameter* and *the latent's scale*: as registered.

**Am. 3 (2026-12-05; MEASURED on the GPU machine through the queue, one training against one: `out/d105_compare.json`, epoch 60. No verdict here: D107 names this arm as its first use, and its two-seed reading decides).**
- **The training held:** the monitor bound rises to the end (2.166 at epoch 60, its largest value; `d92_cft` 2.089, `d93_s1` 1.973). The bound on 20,000 trees at K 100: 2.073 against the base's 2.004.
- **The table** (the D93 ruler, held + VAL plots, 535,620 of 535,620 instances; arm less base, 5th to 95th percentile over plots; the held plots alone beside it):

| measure | `d92_cft` | `d105_stand` | difference | held plots alone |
|---|---|---|---|---|
| E1 (Brier) | 0.0451 | 0.0439 | −0.0012 (−0.0020 to −0.0004), −2.6 % | −0.0015 (−0.0029 to −0.0002) |
| E2 (Brier) | 0.0823 | 0.0816 | −0.0008 (−0.0009 to −0.0006) | −0.0007 (−0.0009 to −0.0005) |
| E3 (Brier) | 0.0240 | 0.0243 | +0.0003 (+0.0001 to +0.0004) | +0.0002 (−0.0000 to +0.0005) |
| size error | 0.1273 | 0.1277 | +0.3 % (−0.7 % to +1.2 %) | +0.2 % (−1.2 % to +1.6 %) |
| G1 (yr) | 8.427 | 8.427 | −0.001 (−0.003 to +0.001) | |

- **By the registered one-seed bars** (the file's `passes`: false): a gain on E1 (its interval is under 0); no harm on E1, E2, E3 and G1 (E3's 95th percentile +0.0004 against the bar +0.002); the size error's 95th percentile is +1.24 %, above the +1 % bar.
- **Beside what two trainings of one setup differ by** (D93 am. 5, `d93_s1` less `d92_cft`: size +6.3 %, E1 +0.0009, E3 +0.0002, E2 +0.00003): the size difference (+0.3 %) is a twentieth of that, so the miss of the size bar says nothing, as D107 said before any run; the E1 difference (−0.0012) is of the size of the spread and is not shown by one training; E3's (+0.0003) equals the spread; E2's (−0.0008) is far beyond the base's spread on E2, and E2 is not a measure a gain is registered on.
- **Readings:** sharpness −1.2 % (−1.7 to −0.7), width +1.6 % (+1.3 to +1.9). Design check: no class of years since the last record leaves the microplot range where the base is inside it (the class under 6.5 yr is outside for both: 0.955 against the base's 0.957, range 0.991 to 1.000).
- **By checkpoint** (each run's own scores, one scoring seed; epochs 12, 24, 36, 48, 60). E1: arm 0.0495, 0.0471, 0.0443, 0.0435, 0.0419; base 0.0493, 0.0461, 0.0448, 0.0441, 0.0427; base at seed 1 0.0498, 0.0451, 0.0446, 0.0447, 0.0442. Size: arm 0.1436, 0.1350, 0.1311, 0.1313, 0.1286; base 0.1394, 0.1330, 0.1310, 0.1294, 0.1292; base at seed 1 0.1435, 0.1391, 0.1359, 0.1339, 0.1350.
- **What stands:** `d92_cft`. The reading agrees with what the open test foretold (am. 1: the rule can matter on existence, hardly on size), and one training cannot show it. Next: `d105_stand_s1` and `out/d107_d105_stand_compare.json` (D107's rule, registered before this arm trained).
- **`d105_all` was not run** (marked done on the machine): it carries the predictive term whose training comes apart (D93 am. 5); no reading.

**Am. 4 (2026-12-05; the two-seed reading is in: D107 am. 2).** Verdict by D107's rule: `adopt` for `d105_stand` (a gain shown on E1: −0.0012 Brier, −2.6 %, at both seeds; E2 −0.0008; nothing shown on size, E3 or G1; no harm). The user's to accept; until then `d92_cft` stands.

## D104 — The climate at the plot (PRISM rasters over a half-mile disc) beside the ecoregion's (user, 2026-12-04: "hmm, I think we need to redo NIMIWAE with this climate data (adding it, not replacing the current)"; then: "prepare a new bundle for NIMIWAE that incorporates this disc data."; recorded before any code)

**Why.** The model's climate is its L4 ecoregion's (D51): three anomalies per slot and three normals per tree, from yearly ecoregion means. The monthly PRISM rasters are now read at every plot (CONV C20: mean over the half-mile disc around the public coordinates, `prism_at_plots.duckdb`, extraction version 4). CONV C22 measured how much of the disc's variance the ecoregion carries: interval anomalies 0.89 (precipitation), 0.88 to 0.90 (temperature), 0.69 to 0.73 (vapour pressure deficit); normals 0.84 to 0.90 (temperature), 0.57 to 0.66 (precipitation). What the disc adds lies in the normals inside an ecoregion and in the vapour demand of an interval. The user's ruling: added beside the ecoregion's inputs, which stay as they are.

**Checked before this entry** (frame `d92` against the file; a look, no decision number): all 36,313 plots of the frame are in the file by natural key; every visit lies inside its plot's months, with the 12 months before every first slot; no interval of a tree starts before the file does. Four plots lie partly off the raster (Georgia coast, TRAIN): three have values from the cells they have, one (13-1-179-144, 15 rows) has none.

**The frame `d104`** (`nimiwae104_frame.py`: `d92` plus columns; every row, the order of the rows and every column of `d92` unchanged, asserted). The window of a slot is the months from the month after the tree's previous slot to the slot's own month; a tree's first slot: the 12 months ending at its month (what the file holds before a plot's first visit; D51's first slot takes five years, and keeps doing so). An anomaly is against the plot's own normal of the same calendar months (1991 to 2020), so a window that is not whole years carries no season.

| column | what |
|---|---|
| `dc_months` | months in the window |
| `dc_tm_anom` | mean of (tmean - normal), °C |
| `dc_pp_anom` | sum of ppt / sum of normal ppt - 1 |
| `dc_vp_anom` | mean of (vpdmax - normal), hPa |
| `dc_pp_low` | the driest 12 months that end inside the window: the lowest (sum of ppt / sum of normal - 1) |
| `dc_vp_high` | the 12 months of highest vapour demand that end inside the window: the highest mean of (vpdmax - normal), hPa |
| `dc_tm_n`, `dc_pp_n`, `dc_vp_n` | the plot's normal year: mean tmean, total ppt, mean vpdmax (the disc's counterparts of `tm_n`, `pp_n`, `vp_n`) |
| `dc_tn_cold`, `dc_tx_warm` | tmin of the coldest calendar month, tmax of the warmest |
| `dc_pp_season` | normal ppt of March to October |
| `dc_ok` | the plot has values; false: every `dc_` number is NULL |

The 12 months that end inside a later slot's window reach up to 11 months into the interval before; at a first slot there is one such year, the window itself. The spread inside the disc (`_sd` of the file) is not carried: at the median plot it is 0.04 °C.

**The frame rule `disc`** (`--disc 1`; off by default, so every earlier run, the verifier and the reference of D99 see what they saw):
- five channels join the covariates after all others (the three anomalies, the driest year, the year of highest demand), each divided as its ecoregion counterpart is (0.5 °C, 0.1, 0.5 hPa); no value: 0;
- seven numbers join a tree's statics (`disc_normals`: the six normals, standardised on the fitting rows as `tm_n` is, and 1 where the plot has no value), read by the encoder's and the prior's statics alike.
Nothing else of the model changes: no new latent, no new loss term. The inputs are measured, so they enter as plain inputs.

**What is trained.** One arm, `d104_cft`: the adopted setup (`d92_cft`: its frame rules, growth `cft`, fold 0, 60 epochs, K and seed as it) with `--disc 1`, on `d104`. The base and reference is `d92_cft` as it stands on the GPU machine: `d104` has `d92`'s rows, so the scored instances pair. `D104_SEED=1` trains the arm a second time with another seed (`d104_cft_s1`); where it is there, its difference from the first is reported: what two trainings of one setup differ by.

**Bars and readings, before any code.**
- G0, before any run: with the rule off `nimiwae_golden.py diff` is clean and the verifier, the port tests, the 40 equivalence configurations and the self-tests hold on `d92`; on `d104` the same hold, the equivalence also with the rule on (PyTorch = JAX), and `tests/nimiwae_d104.py` holds (the channels and statics equal a recomputation from the file by another route; rule off: the tensors of `d104` equal those of `d92`; every new input reaches the loss with a gradient).
- R1, no harm against `d92_cft` on the D91 ruler (the 95th percentile of arm - base at most +0.002 Brier on E1, E2, E3, +1 % on the size error, +0.05 yr on G1).
- R2, a gain: the 95th percentile of arm - base below 0 on E1, E2, E3 or the size error. Reported for each, with G1.
- R3, reported: the forecasting test of D102 (F one visit ahead) of the arm and the base against the open lines B2 and B3.
- R4, a clean reading: `nimiwae98_turn.py` on every checkpoint, as D101.
- The rule: `adopt` the arm if R1 holds, one of R2 holds and R4 is clean; R1 holds and no gain: `no_gain`, the ecoregion's climate is enough for this model and `d92_cft` stays; a bar of R1 missed: not adopted. One training against one training: the plot bootstrap does not hold what two trainings differ by, so a gain is the user's to accept; the second seed is the measure of it.
- Expected, said before the run: small. The model reads the tree's own records and its neighbours'; the ecoregion already carries most of an interval's weather.

**Options at the decision points** (the first of each is taken):
1. *What of the disc.* The ecoregion's three anomalies and three normals at the disc, plus the driest year, the year of highest demand and three more normals / those six mirrored inputs alone (leaves out what only monthly data can say: one dry year inside a five-year interval) / the months themselves through an encoder of their own (a new model part, not "adding the data").
2. *The first slot's window.* The 12 months the file holds / five years as D51, by an extraction with `prepare_request.py --lead-months 60` on the server (about 20 minutes there and a new file; a first slot ends no interval, and the ecoregion's channel still carries the five years).
3. *Windows.* The interval's months, month-matched normals / calendar years as D51 (throws the months away).
4. *Arms.* The adopted form with the rule / also `trh` (not adopted, D103 am. 3) / the disc in place of the ecoregion's (the user: adding, not replacing).
5. *The bundle.* With its data (the frame is new: `data.md5` changes; about 250 MB) / code only with the frame script and the 327 MB file sent along (two files to keep in step).

**What it does not do.** The disc sits on the public coordinates: moved by up to half a mile for most plots (the disc's radius), up to a mile for some, and swapped inside the county for up to a fifth of the private ones, whose disc is another plot's place. TEST plots carry the columns as they carry the ecoregion's; nothing of TEST is scored or goes to a product.

**Am. 1 (2026-12-04; built, no bar changed; nothing trained on the real frame yet).**
- **The divisors are not the registered ones** (decided on the frame's fitting rows, before any model run). The entry gave the disc's channels the ecoregion's divisors (0.5 °C, 0.1, 0.5 hPa). At the plot the vapour pressure deficit spreads wider than its ecoregion mean (sd 0.92 hPa against the ecoregion channel's divisor of 0.5), and the two yearly extremes have scales of their own (`dc_pp_low` sd 0.15, `dc_vp_high` sd 1.64 hPa, up to 8.4): divided as registered, `dc_vp_high` has a spread of 3.3 and reaches 17. The divisors are `0.5, 0.1, 1.0, 0.2, 2.0` (`DISC_CHANNELS`), a spread near 1 on the fitting rows (0.93, 1.05, 0.96, 0.72, 0.91 on the test's sample). A scale of an input, not a bar.
- **`dc_months` is filled on every row**, also where `dc_ok` is false (the window does not need the raster); every other `dc_` number is NULL there, as registered.
- **The frame** `nimiwae_r8/d104` (`nimiwae104_frame.py`, 31 s): 6,943,790 rows of 36,313 plots, md5 of `seq.parquet` `01470cb8cd739cc0e65e5cf8ec2c69b2`; `d92`'s rows, order and columns unchanged (asserted: joined by the natural key and date, `EXCEPT ALL` on the old columns empty, the order by position). 1,703,185 first slots (12 months); later slots 2 to 337 months, median 66. One plot (13-1-179-144, 15 rows, TRAIN) has no value. 3,146 slots recomputed month by month in Python (a sample, and every slot of the plots partly off the raster): largest difference 4.5e-13.
- **What the disc adds to the ecoregion's, on the fitting rows** (correlation of each new column with its ecoregion counterpart): temperature anomaly 0.73, precipitation anomaly 0.63, vapour anomaly 0.55; normals 0.94, 0.82, 0.88. The windows differ too (months of the interval against calendar years).
- **The comparison** (`--compare104`, `out/d104_compare.json`, served by the watcher): R1 to R4 as registered, `verdict` `adopt` / `no_gain` / `not_adopted` with the reasons, the forecasting test from a file of its own (`--compare102 --cmp-name d104_forecast.json`; `out/d102_compare.json` stays), and where the second seed is finished what it differs by from the first and from the base.
- **The bundle** (`package_gpu.sh`): `PROBE=d104` (asserts the base's record is the adopted setup, runs `tests/nimiwae_d104.py` on the bundle's data, trains `out/d104_cft`; `D104_SEED=1`: `out/d104_cft_s1`), then `POST=d104`. Full bundle: the data is the new frame, so `data.md5` changes; a code-only bundle made for `d92`'s md5 refuses the folder afterwards.
- **Found on the way, fixed here:** `tree_prior_readings` had lost its `@torch.no_grad()` in D103's commit `0520a46` (the decorator landed twice on the function above), so `--rescore91` of a run of the forms `hir` / `hic` stopped with "Can't call numpy() on Tensor that requires grad". No number is touched (the step stopped, it gave no value); with the fix the reference's rescorings are identical. Also noted: the reference's short JAX trainings were made on `stub98/data` (`nimiwae_golden.py make ../nimiwae_r8/stub98/data NEW --only jax`); `golden/data` has too few anchors for the coupling.
- **If the arm is adopted:** the product layer script (`nimiwae70_layer.py`, old code) cannot read a model with the rule until it is ported to the package (owed since D99).
- **Checks (G0):**

| check | result |
|---|---|
| `nimiwae104_frame.py selftest` (a made climate file and frame with known answers; 8 faults that must stop a run; two builds alike) | PASS |
| `tests/nimiwae_d104.py` on `d104` against `d92` | 6 of 6. Rule off: 66 tensors, 0 differ from `d92`'s, the vocabulary the same. Rule on: 28 → 33 covariates, 7 statics, every other tensor unchanged; channels equal the columns over the divisors by another route (0.0), normals 9e-8; the plot without values: 0, 0 and flag 1; every new input reaches the bound with a gradient |
| PyTorch = JAX, every configuration, on `d104` | 56 of 56: the 53 of before and three with the rule (`flex` + Gaussian q, `cft` + flow, `trh`): log weight ≤ 3.6e-7, gradient ≤ 1.7e-5 relative |
| the same on `d92` (rule off) | 53 of 53 |
| verifier | `d104` 170 of 170; `d92` 170 of 170; small frame with validation plots (`stub104/data_val`) 169 of 169 |
| port tests (tensors, model) | identical on `d104`, `d92` and the small frame (gradients within 1e-5) |
| self-tests (`nimiwae70_cv.py --selftest`, `nimiwae_golden.py selftest`, `nimiwae98_turn.py --selftest`) | PASS |
| the reference of D99 with the rule off (`nimiwae_golden.py diff --tol-grad 1e-5`: models through the package, rescorings and comparisons through the command, three short JAX trainings) | 246 files, 0 differ |
| resumed = straight with the rule (`tests/nimiwae_resume.py`, `cft,d90+pool+nohand+disc`) | 175 of 175 tensors |
| small frame (`stub104`, 30,063 trees): two trainings of two epochs with the rule (seeds 0 and 1), then every step of `POST=d104` | runs to `d104_compare.json` (loss 264.8 then 16.7; the base there 15.9). Not a result: after two epochs the two seeds differ by as much as the arm from the base (E2: arm - base +0.008, second seed - base -0.007), which is what the second seed is for |
| the bundle's `PROBE=d104` (seeds 0, 1, a wrong one) and `POST=d104` (one seed, two, no lines file, unfinished run), dry | the commands are as written; a wrong seed and an unfinished run are refused |
| PyTorch = JAX on the small frame | 55 of 56: the one miss is the long-known one of that frame (`cfd` predictive score, gradient to `log_sd_dia` 0.0155, D103), which passes on the real frame |

**Am. 2 (2026-12-04; user, before the run: "semantically double check the code before I run it on the server"; the code read whole, nothing changed, the bundle stands: md5 `d9373fcbaf95b7288d1d8dffd6bb431f`, its 57 code files equal commit `be9c944`).**
- **Read:** the frame script, the tensors, both models and the weight transfer, the command line, `compare104`, the bundle's two modes, the test. No defect.
- **The window is the model's interval.** D51 puts the ecoregion's climate of the interval ending at a slot on that slot; the disc does the same. On all 5,240,605 later slots `dc_months` is the tree's own slot spacing (days / 30.44) within -1.03 to +1.06 months; all 1,703,185 first slots have 12. A tree's rows are every visit of its subplot (pre-debut and after-end slots too), so the 12-month window sits at the subplot's first visit.
- **The calendar is right.** Later slots only, the disc's anomalies against the ecoregion's: 0.88, 0.82, 0.70 (temperature, precipitation, vapour); first slots 0.44, 0.41, 0.53 (12 months against five years, as registered). The 2007 drought shows in Alabama and Georgia (driest year of windows that hold it -0.37, of the others -0.28).
- **Positions.** The five channels are the last; the model, the readings and the scoring address covariates from the front only (`INTERVAL_CHANNEL`, `YEAR_CHANNEL`, the canopy channels, `event_year_channel`), so no existing channel moves.
- **Hidden records keep their rows** (the size, end and forecast copies hide, they do not remove), so a window never spans a removed slot. A hidden slot shows its climate, as it shows the ecoregion's.
- **The frame file:** the 133 old columns have the names, types and order of `d92`'s; no NULL among the new numbers where `dc_ok`; the plot without values is TRAIN.
- **The training line** is the base's (`PROBE=d92`: flow, D74, D76, D85, every fit tree, checkpoints 12 to 60, JAX) plus `--disc 1`; the vocabulary and the normalisation come from the fit plots; the split does not depend on the seed. `run.sh` runs under `pipefail`, so a failed check stops it.
- **A caveat for R3 (reported, no bar), said before the run:** the open lines B2 and B3 know the ecoregion's climate of the forecast interval, not the disc's (`d102_lines.parquet` is of `d92`). The arm against the base is like for like; the arm against the lines is slightly in the arm's favour. Lines refitted with the `dc_` columns would be a reading of their own.

**Am. 3 (2026-12-05; the first gate stopped the run on the GPU machine: "equivalence FAIL"; the check is repaired, no bar and no model code changed; nothing has trained).**
- **What stopped it.** `PROBE=d104` runs PyTorch = JAX first. One of the 56 configurations failed there: "predictive score with growth trb" (gradient 0.0083 at `decoder_head.bias` against the bar of 0.005; score 7e-8). The arm uses neither the form nor the predictive term (`cft`, no `--pred`), and the three configurations with the rule passed there. The gate showed its last line only, so naming the configuration cost the user a second run.
- **Cause: at that test point the bar was inside the reference's own rounding.** PyTorch's float32 gradient against the same in float64 (same weights, same noise), under the check's own measure: 0.0083, 0.0039, 0.0084, 0.0032, 0.0092 with 1, 2, 4, 6, 8 threads. So the check compared two float32 values whose own error is the bar's size: JAX against PyTorch gave 0.0020, 0.0020, 0.0028 here (1, 4, 8 threads) and 0.0083 on the GPU machine (18 threads). The test point is why: with the full noise on the weights of the tree effects' posterior the inverted step puts 15 % of the hidden sizes at the 1 in floor, and the score is -1,585 a copy (the other six: -8 to -99). "with D101 (cft)" had the same weakness at one thread count: PyTorch float32 against float64 0.0001 to 0.0006 with 1 to 6 threads, 0.0049 with 8, which is the 0.0049 that check showed here (D104 am. 1 ran it at 8 threads: 0.988 of the bar).
- **Repair, in the predictive check only** (`nimiwae/jax/equivalence.py`): (1) the reference is PyTorch in float64 (`_double_precision`: the default type, the model's `.float()` casts, every layer's inputs, the noise as the float32 values JAX is given); the scores of the two agree within 4e-6 (relative). Each result also reports PyTorch's own float32 difference from the reference (`grad_torch32`: the conditioning of the test point). (2) for `trb` the effect posterior's weights are perturbed at a tenth of the noise, as `trh`'s correction is (D103 am. 3, the same symptom): score -40.5. The bars are the registered ones (score 2e-4, gradient 5e-3, the floor 1e-5 of the largest gradient entry). The check of the bound is as it was (its largest value is 0.07 of its bar).
- **After, on `d104`** (JAX float32 against PyTorch float64; the same value with 1, 4 and 8 threads, so the thread dependence was the float32 reference's):

| predictive check | gradient | of the bar | PyTorch float32's own (1 / 4 / 8 threads) |
|---|---|---|---|
| the disturbance latent (`cfd`) | 7.6e-4 | 0.15 | 9.2e-4 / 9.2e-4 / 9.2e-4 |
| the plot level | 9.7e-4 | 0.19 | 3.7e-4 / 3.5e-4 / 6.3e-4 |
| D101 (`cft`) | 1.6e-3 | 0.32 | 4.0e-4 / 5.5e-4 / 4.9e-3 |
| `trm` | 2.6e-5 | 0.01 | 1.5e-5 / 1.2e-5 / 1.4e-5 |
| `tra` | 9.5e-4 | 0.19 | 3.1e-4 / 3.1e-4 / 5.0e-4 |
| `trb` | 2.1e-3 | 0.43 | 2.4e-4 / 2.1e-4 / 2.1e-3 |
| `trh` | 1.4e-4 | 0.03 | 5.0e-4 / 5.0e-4 / 5.0e-4 |

- **The gate says what failed:** its last line is `equivalence FAIL: <the configurations>`, and `run.sh` keeps every configuration's numbers in `out/equivalence.log`.
- **The GPU machine's numbers of the old check** (the user's log, JAX on the GPU against PyTorch float32 on 18 threads): `cfd` 5.3e-4, the plot level 8.5e-4, D101 (`cft`) 4.958e-3, `trm` 5.6e-5, `tra` 3.2e-4, `trb` 8.27e-3, `trh` 7.6e-4. D101 (`cft`) passed there at 0.992 of the bar, and its value is PyTorch float32's own difference from float64 here at 8 threads (4.947e-3) to three digits; `trb`'s is the size of the reference's own at the old point. A reading, not a measurement: on the GPU JAX sits near the float64 value, and what the old check showed there was mostly the reference. Libraries there: torch 2.9.1+cu128, jax 0.12.0.1, flax 0.12.12, optax 0.2.8 (the three the bundle was tested with; torch here is 2.15.0+cpu).
- **Not known:** JAX's own float32 difference from the float64 reference on the GPU (here it is the table's first column), so the repaired gate is not yet shown to pass there; and why the old check passed on that machine on 2026-11-19 and 20 (D103's bundles held it): with the reference's own error between 0.003 and 0.009 by thread count it could go either way.
- **Checks:** the whole gate on `d104`: 56 of 56; the 49 configurations of the bound give the numbers of D104 am. 1 to the last digit; largest share of a bar 0.43 (gradients), 0.02 (scores), 0.01 (log weights). On the small frame (`stub104/data`) the predictive checks: 6 of 7, the miss is the long-known one (`cfd`, gradient to `log_sd_dia`: 0.0075 against the float64 reference, PyTorch float32's own 0.0080; it was 0.0155 float32 against float32), and the last line names it; `tests/nimiwae_d104.py` 6 of 6 on `d104` against `d92`. No model code is changed (the commit touches the check's own file, `nimiwae/jax/equivalence.py`: the predictive check, the test point of one configuration and the last line; and the gate's line in `package_gpu.sh`; `perturbed`, which three tests import, is as it was), so the verifier, the port tests, the self-tests and the reference of D99 read nothing that changed and are not rerun.
- **Bundle (code only):** `nimiwae_r8/nimiwae70_gpu_d104b_code.tar` (6.8 MB, md5 `c8ebaa1228d2777f51899aed7d9e64d7`, this commit's 57 code files): unpacked over the folder made from `nimiwae70_gpu_d104.tar` (`run.sh` checks the frame's md5, `01470cb8...`); it differs from that bundle in `nimiwae/jax/equivalence.py` and the gate's line of `run.sh` only. Then `PROBE=d104 bash run.sh cuda` and `POST=d104 bash run.sh cuda` as before. The gate's line under `run.sh`'s shell options: a failure prints its last line and stops, a pass goes on, the log is kept either way.

**Am. 4 (2026-12-05; found before any training of the arm, on the user's question whether D101's construction makes better sense than `d92`'s; open, nothing changed).**
- **R4 as registered cannot be met by the base's own setup.** R4 is D101's G1 (`nimiwae98_turn.py`, `clean_reading`): flowed draws outside the box at most 5 % at every checkpoint, the gap between the bound with 512 and with 32 draws at epoch 60 at most its value at 24 + 0.10, the loss at 60 at most that at 30. `d92_cft` reads 1.8, 5.7, 7.7, 8.2, 8.6 % outside the box at epochs 12, 24, 36, 48, 60 (`nimiwae_r8/out_d101/d101_turn.json`): not a clean reading from epoch 24 on. The arm is that setup plus five inputs, so it will very likely miss R4 too, and the registered rule then says `not_adopted` whatever the climate does. The entry took R4 from D101 and D103 without holding the base to it: an oversight of the registration.
- **Options (the user's to choose):** (a) R4 relative to the base: the arm no less clean a reading than `d92_cft` (outside the box at each checkpoint at most the base's plus a margin said before the run; the gap and the loss as registered); the training is unchanged. Recommended: the entry asks what the climate adds, and both sides of every paired difference share the proposal. (b) R4 as registered: every measure is reported, and the verdict will name the reading as its reason. (c) the arm with `--d101 1` against `d101b_cft`: a clean pair; one more training, on a control whose size error is 3.8 % above `d92_cft`'s (D101).
- Nothing has trained (am. 3), so whichever is chosen is chosen before any result.

**Am. 5 (2026-12-05; MEASURED on the GPU machine with the bundle `nimiwae70_gpu_d104.tar` and the code of am. 3 (`d104b_code`): `out/d104_compare.json` and `out/d104_turn.json`, read from the watcher at 03:40; one training against one).**
- **Verdict by the registered rule: `not_adopted`; `d92_cft` stays.** R1 is missed on two bars and no measure gains (R2).

| measure (the D91 ruler, held plots) | `d92_cft` | `d104_cft` | arm - base (5 to 95 %) | |
|---|---|---|---|---|
| E1, Brier (n 6,868) | 0.04523 | 0.04706 | +0.00183 (+0.00054 to +0.00298) | **the bar (+0.002) missed** |
| E2 (n 212,708) | 0.08167 | 0.08186 | +0.00018 (+0.00001 to +0.00035) | |
| E3 (n 48,567) | 0.02297 | 0.02332 | +0.00035 (+0.00014 to +0.00058) | |
| size, mean abs log error (n 5,827) | 0.12725 | 0.13314 | +4.63 % (+3.12 to +6.12) | **the bar (+1 %) missed** |
| G1, yr (n 3,751) | 8.4274 | 8.4276 | +0.0002 (-0.0003 to +0.0006) | |

  Readings: E2 after fire -0.04 % (-0.95 to +0.90); E3 with neighbours gone +1.44 % (+0.30 to +2.59). Size by years back, base then arm: under 6: 0.0876, 0.0903; 6 to 11: 0.1189, 0.1230; 11 to 16: 0.1800, 0.1924; 16 and more: 0.2332, 0.2470 (worse at every distance).
- **R3 (reported):** F one visit ahead: base 0.04465, arm 0.04473 (+0.18 %, -0.05 to +0.42); the lines B2 0.04468, B3 0.03763. The arm sits at B2, as the base does; it does not carry the tree forward any better.
- **R4:** flowed draws outside the box at most 7.0 % (above the registered 5 %: not a clean reading as registered); the gap (0.127 at epoch 24, 0.115 at 60) and the loss (-1.68 at 30, -1.93 at 60) hold. The base's own reading is 8.6 % (am. 4), so the arm is no less clean than its base. **Am. 4's open choice no longer decides anything:** the verdict rests on R1 and R2 whichever way R4 is read. Closed without a choice. The held-aside bound at epoch 60 (512 draws): 2.4805 base, 2.4785 arm.
- **What was not known at this reading** (now measured, D93 am. 5: the base's second seed differs by 6.3 % on the size error and +0.0009 on E1, so the size difference below is inside it and "harm" is not shown; the verdict stands on no gain): what two trainings of one setup differ by. The size difference is one training against one (D101's change cost +3.8 % the same way). The second seeds in the queue (D93 am. 4: `d93_s1`, the base once more; `d104_seed1`) say whether the harm is the inputs' or what trainings differ by. No measure gains in either case, so the arm cannot be adopted on this evidence: for this model the ecoregion's climate is enough.
- **The queue's `d104_seed1` and `d104_score`** (about 1.5 h on the GPU) would only tell harm from noise for an arm that is not adopted; the base's second seed gives the noise. The user took both out before starting the queue (marked done in `out/queue_done.txt`, 2026-12-05): the arm's second seed is not trained.
- The product layer needs no port for this (am. 1's last line).

## D103 — A growth level per tree, on a path that starts every interval at the last reading (user, 2026-11-18, on the proposal after D102 measured, "a rate that belongs to the tree, and each interval free to depart from it a little; the path passes through the measurements; write that up as the next decision, with the forecast test as its bar, before building anything?": "yes, register it and build it"; the form was measured in the open before this entry, and the bars are written before any model code)

**Why.** D102 measured: the free forms (`cr`, `cft`) forecast as the conditions alone do, and the forms with one rate per tree (`hir`, `hic`) forecast worse than the tree's own last rate, because every reading is taken as noise around one curve from the first slot.

**Measured first, outside the model** (`nimiwae103_open.py`, with a selftest; the lesson of D97 and D98). Real frame `d92`, fold 0, the D102 instances one visit ahead (87,151 forecasts; B1 0.0501, B2 0.0447, B3 0.0376). The population is a boosted regression on what B2 knows, fitted on the 1,100,269 intervals of the fit plots; the tree's part is fitted by marginal likelihood on every fourth tree of them (131,214); the forecast is the posterior median, as the model's is. F (mean |log DIA error|), against B2, against B3 with the 5th to 95th percentile:

| the tree's part | F | against B2 | against B3 |
|---|---|---|---|
| none (the population alone) | 0.0456 | +2.2 % | +21.3 % |
| a level for life, Gaussian error | 0.0438 | -2.0 % | +16.4 % |
| a level for life, shrunk linearly on the log rate | 0.0415 | -7.1 % | +10.3 % |
| **a level for life, Student-t error** | **0.0410** | -8.3 % | +8.9 % (+8.2 to +9.6) |
| the same, the level read from the nearest interval alone | 0.0407 | -8.9 % | +8.2 % |
| **a level, and a share of the departure before** | **0.0405** | -9.4 % | +7.6 % (+6.9 to +8.2) |
| a level, a share for trees below and one for trees above | 0.0404 | -9.6 % | +7.3 % |
| a share of the departure before, no level | 0.0406 | -9.0 % | +8.0 % |
| a level, the reading error filtered (a Kalman filter along the records) | 0.0434 | -2.9 % | +15.3 % |

What it says:
1. **An interval starts at the last reading.** Filtering the reading error (the forecast starts from the diameter all readings give) is worse in F (0.0434 against 0.0410) and in likelihood (-1.190 against -1.108 per tree). One curve from the first slot (D98) is the far end of that filter. The noise is in the growth, not in the tape.
2. **The error has heavy tails** (2.4 degrees of freedom; 0.14 in and 18 % of the expected growth). A Gaussian error lets single intervals swing the tree's level and gives most of the gain away.
3. **What persists is recent.** The level read from the nearest interval alone forecasts as well as from all of them; the median tree keeps 50 to 100 % of its previous departure when it was slow and 55 to 60 % when it was fast, where a Gaussian shrinkage keeps 37 %.
4. **The scalar form closes half of the way** from B2 to B3 and stops 7 to 9 % above B3, with a level, with a share, or with both. With one visible interval it is at 0.0498 to 0.0501 where B3 is at 0.0465 on the same information, so what is missing is how persistence depends on the conditions, which four numbers cannot say.

**The form (`trm`: a tree's rate through the measurements).**
- **The path.** The interval that ends at slot t starts from the visible diameter at slot t - 1 where there is one, else from the path. It grows by years x rate. The first slot is a free size (the decoder's, as in `hir`).
- **The rate** (in / yr): log rate = population + level + share x (the departure before - level).
  - *population*: a network of the conditions (the prior's statics, the stand's canopy), the tree's state at the interval's start (the diameter it starts from; the most recent visible crown class and crown ratio before it) and the visit (its covariates and recorded events). Nothing of the decoder's per-visit state: z cannot adjust an interval.
  - *level* = spread x a, a ~ N(0, 1) one latent per tree for life, spread from the conditions (capped at 1.5).
  - *the departure before* u: the log of (the measured rate of the previous interval, floored at 0.02 in / yr, over its population rate), where both of its readings are visible. *share* in (0, 1) from a network of the conditions, the start state and u. No measured interval before: no share term.
- **A reading** of the diameter is Student-t around the path, in inches: scale^2 = noise^2 + (departure x the inches grown)^2, noise and departure from the conditions, the degrees of freedom one learned number above 2. The form's own error replaces the model's Gaussian error on log DIA (FIA's tolerance and the learned discrepancy) for this form only.
- **Height** follows the diameter along the species' curve with a tree offset (a second latent), as in D98.
- It nests the scalar forms above (share 0: the level alone).

**Options considered.**
- *A departure latent per interval* (a state-space model with sampled departures): the posterior of a departure is as sharp as a reading, the proposal has to find it for every interval, and D96's interval latent collapsed. Starting at the reading sums the departures out exactly when readings are exact, and item 1 says they are, near enough.
- *The reading error filtered inside the form*: measured, worse (item 1).
- *The tree's earlier rates as plain inputs and no level*: forecasts as well in the open (0.0406), but a slot before the first visible record has no rate before it, so a back-cast (the sapling sizes, the age) would know nothing of the tree. The level is inferred from every interval and serves both directions.
- *Chosen*: the level with the share around it.

**Bars (D102's, unchanged; written before the run).**
- **T1** carries the tree forward: the 95th percentile of the paired F - B2 below 0. **T2** forecasts as the open reference: F at most 5 % above B3 (95th percentile).
- **Expected, from the open measurement:** T1 met by 8 to 10 %. T2 is met only if the conditions add at least 2 to 4 % to what the scalar form does; a T2 that is not met at +7 % is the open result reproduced, not a failure of the build.
- **Adopted as the base in place of `d92_cft`** if T1 is met, F is below `d92_cr`'s (95th percentile of the paired difference below 0), the run is a clean reading (D101 G1) and E1, E2, E3 and G1 are within the D91 bars against `d92_cft`. Size is reported, not a bar (D102).
- **Before the GPU:** PyTorch = JAX on `trm`; the forecasts do not change when the hidden record's own values are replaced (D102 C1); the path after a visible reading is that reading plus the growth, exactly; resumed = straight. The first epochs are read on the watcher (D101).

**D103 built (2026-11-18; nothing trained on the real frame yet).**
- **The form** `trm` (`TreeRate` in `nimiwae/growth.py` and its twin in `nimiwae/jax/growth.py`), as registered. Two latents per tree (the level, the height offset), sampled as D98's effects are. The population reads the conditions, the start of the interval (its diameter; the most recent visible crown class and crown ratio before the slot), the slot's covariates and its recorded events; the share reads the conditions, the start and the measured departure before (and that interval's measured rate). Starts: spread 0.45, noise 0.14 in, departure 0.2, 3 degrees of freedom, share 0.16 (the open fit's numbers); caps: spread 1.5, noise 0.01 to 1.01 in, departure 1.
- **A form may score its own readings** (`own_reading`): it returns the reading's scale with the paths, and the model's likelihood (PyTorch and JAX) takes `reading_log_density` in place of the Gaussian error on log DIA. For every other form nothing changes (the equivalence check covers them). `log_sd_dia` is not trained under `trm`. *Left as it is, and owed if `trm` is adopted:* the 10 / 90 % band of a reading in the completed product (`posterior.py`) still draws the old Gaussian error.
- **Frame rule:** `hier` (the recorded events, the crown class), set by the form as for `hir`.
- **Readings** (`tree_rate_readings`, with the rescoring): the spread, the noise, the departure and the degrees of freedom; how far the readings pin a tree's level down, by its number of measured intervals; the share over the intervals that follow a measured one.
- **Verdict** (`--compare103`, `out/d103_compare.json`): T1, T2 and F against `d92_cr` from the forecasting test, E1, E2, E3 and G1 against the base, the clean reading (`out/d103_turn.json`), `adopt` with the reasons when it is the base. `--compare102` takes `--ref102` (the run the others are paired against).
- **Checks, all on the small frame `stub98` (30,063 trees) or on made-up trees:**

| check | result |
|---|---|
| PyTorch = JAX on `trm` (the model and the predictive score) | log weight 5e-7, gradient 1e-6 relative; score 2e-6, gradient 9e-6 |
| PyTorch = JAX, every configuration (the bundle's gate) | 46 of 47 on this frame; the one miss (the predictive score with `cfd`, gradient to `log_sd_dia` 0.0155) is the same number on the code of before D103 (44 of 45), and that configuration passes on the real frame (D99) |
| `tests/nimiwae_d103.py` R1: an interval starts at the last visible reading | after a reading the path is identical for another z (0.0), the growth is not negative, the scale is its formula (4e-7) |
| R2, R3: the level multiplies the rate by exp(spread), by less after a measured interval; with the share at 1 it no longer moves those intervals | 1.7e-5; 9.5e-6 |
| R4: a reading's log density integrates to 1 | 0.9995 to 1.0000 |
| R5 and D102's C1 on a trained `trm`: a hidden reading tells nothing | 0.0 in both |
| resumed = straight (`tests/nimiwae_resume.py`) | 187 of 187 tensors |
| two epochs on the small frame, then every step of `POST=d103` | runs to `d103_compare.json` |
| the bundle's `PROBE=d103` and `POST=d103`, dry | the commands are as written; an unfinished run is refused |

- **What two epochs on the small frame show** (30,063 trees, not a result): loss 10.8 then 3.5 (`hir` there: 175 then 10.9); F one visit ahead 0.0476 on that frame's 2,844 forecasts (B2 0.0481, B3 0.0399), where `d92_cft` and `d98_hir` trained as long are at 0.0819 and 0.0715. With three visible records 0.0424 (B2 0.0461, B3 0.0375), with four and more 0.0279 (B2 0.0345, B3 0.0259), with two 0.0640 (B2 0.0580). On the D91 ruler against `d92_cft` trained as long: size -19 %, E1 -0.015, E2 -0.067, E3 -0.119, G1 -0.11 yr.
- **Bundle modes:** `PROBE=d103` (the form's checks, then `out/d103_trm`, 60 epochs on the rules of `d92_cft`), `POST=d103` (the D91 ruler on the base and the run, the checkpoints read, the forecasting test on every finished run, the verdict).
- **On the real frame before packing:** `tests/nimiwae_d103.py` 5 of 5 (2,099 trees of 40 plots); PyTorch = JAX on `trm`: log weight 3e-7, gradient 2e-6, the predictive score 2e-6 and 3e-5.
- **Bundle:** `nimiwae_r8/nimiwae70_gpu_d103.tar` (md5 1f6e1030..., commit 0520a46, frame `d92`, with the reference lines of D102, md5 66fe1dbd...). To run in the folder that holds `out/`: `PROBE=d103 bash run.sh cuda`, then `POST=d103 bash run.sh cuda`. The first epochs are read on the watcher before the run is left alone.

**D103, the first run on the server, read on the watcher at epoch 38 of 60 (2026-11-18; user: "it's not doing very well").**
- **The D91 ruler at the scored checkpoints (12 / 24 / 36)**, against `d92_cft` and `d101b_hir` at epoch 36: size 0.197 / 0.202 / 0.202 (0.131; 0.211), E1 0.0575 / 0.0560 / 0.0556 (0.0448; 0.0562), E2 0.0873 / 0.0865 / 0.0864 (0.0821; 0.0852), E3 0.0230 (0.0219; 0.0222), G1 8.42 (8.43). `trm` scores as `hir` does. E1 and E2 are bars of the adoption rule: as built it would not be adopted.
- **The curve turns:** the monitor bound is 0.989 at epoch 20 and 0.900 at epoch 38 (the loss -0.732, then -0.605 at epoch 34, -0.630 at 38); effective draws 7.0 at epoch 20, 3.7 to 5.5 after.
- **F is not measured yet** (`POST=d103` after epoch 60). The forecast uses only the part of the path after the first reading.
- **A reading of why, from the code and from `hir`'s checkpoints (to be confirmed by this run's):** E1, E2 and size are read at slots before a tree's first visible reading. There `trm` is `hir`: a free first size from z, then the tree's growth, and the first reading ties the two. The first size (z) and the level (its own latent) are drawn apart. In `d101b_hir` at epoch 60 the diameter readings score -21.7 on the plain draws and +3.2 on the weighted ones (`cft`: -3.8 and +4.3), and the rate effect and the first log diameter are correlated beyond 0.5 in 54 % of the trees (median -0.54): a ridge the proposal cannot draw from. After the first reading the restart removes it; before, nothing does.
- **A gap in the build:** the population does not read the subplot level. Under `nohand` the hand-built neighbour inputs are zero because the subplot level replaces them, so `trm` knows nothing of the other trees of the subplot but their recorded events. The open test's population had them (`nb_inc_sub`, `nb_n_sub`).

**D103 am. 1 (2026-11-18, registered before its code): the path before the first reading runs backward from that reading; the population reads the subplot level. A new form, `tra`; `trm` stays as measured.**
- **Before the first visible reading** the diameter at a slot is the diameter at the next slot less the growth of the interval between, down from the first reading itself. The rate of such an interval reads the diameter at its end (the start is what is being worked out), with an input that says so; no share (no measured interval comes before). A diameter does not go below 0.01 in; a tree whose path is below the existence limit does not exist there, as for every form.
- **The first reading** is scored against the decoder's first size with the reading's noise, so z still says how large a tree is when first seen, and the path never starts from that size. A tree without any visible diameter keeps the path forward from the first size.
- **Nothing changes after the first reading:** F of `trm` is F of this part.
- **The population reads the subplot level** (the decoder's reading of the other trees' records at the visit; it holds no z and nothing of the tree itself), beside what it read.
- **Options considered for the ridge.** (a) the level's proposal reads z: the proposal has to learn the ridge, tree by tree; (b) the level read from z instead of a latent of its own (as `cft` does everything): the flow has to learn it, and the level loses its prior; (c) *chosen*: no free size on the path, so there is no ridge to learn. It is the registered form applied in both directions of time.
- **The bound of `tra` is not the bound of the other forms** in what it scores at the first reading (the same term) but the path before it no longer answers to z; bounds are not compared across forms (D102).
- **Bars: D103's, unchanged.** Expected: E1, E2 and size move toward `cft`'s; F as `trm`'s. Whether the turn at epoch 20 is the ridge or D98's latent scale is read from `out/d103_turn.json` of the first run before the second is started; D101's switch is added only if it is the latent scale.
- **Run:** `out/d103_tra` (a new folder; `out/d103_trm` is the first run and is not resumed).
- **Before the GPU:** the checks of D103 on `tra`, and: before the first reading the path is the same for another z, and a faster tree was smaller.

**D103 am. 1 revised (2026-11-18, before any run of `tra` on the server; what changed against the text above and why).**
- **The backward step is the forward step inverted**, not a rate of its own. The first form of am. 1 gave the population an input "the diameter is the interval's end"; a rate read that way is taught by no reading (only intervals before a first reading use it), so the sapling rates the readings teach would not have reached the back-cast. Now the diameter at a slot before the first reading is the one that the forward step grows into the diameter at the next slot (three fixed-point steps; checked: made visible, it grows into the first reading within 1e-7 in).
- **An interval before the first reading has a departure of its own, carried by z** (bounded by 1 in log rate; its gain starts at 0, so training starts from the level alone). No reading measures such a departure, so it has to be drawn, or every back-cast of a tree is one curve per level and an existence near the limit is said too surely. It cannot connect measurements: there are none before the first reading. After the first reading nothing changes.
- **The first reading's scale has FIA's tolerance in it** (2 % of the diameter and 0.06 in, as `model.dia_log_sd`). z is free to set the first size, so with the noise alone (floor 0.01 in) nothing keeps the scale from closing on the reading; the Gaussian error of the other forms has that tolerance as its floor and I had dropped it with `trm`. *A reading of the first run's fall (monitor bound 0.989 at epoch 20, 0.403 at 48, -0.22 at 54; size 0.225 at epoch 48), to be confirmed by its noise readings (`POST=d103`):* the scale at the first reading closes, the proposal cannot follow, the weights degenerate. The readings after a restart are not floored: no latent can copy them.
- **On the small frame, two epochs (not a result):** the first form of am. 1 against `trm`: E1 +0.155, size +14 %, F 0.0467 against 0.0476; its E1 answers sat in the middle (31 % of instances with a loss between 0.25 and 0.81; `trm` 5 %).

**D103 am. 1 built (2026-11-18; not trained on the real frame).**
- **The form `tra`** (`TreeRate(anchored=True)`, both frameworks), as am. 1 revised: the backward path before the first reading (the forward step inverted, the tree's level, a bounded departure of the interval's own from z whose gain starts at 0); the first reading scored against the decoder's first size with FIA's tolerance in the scale; the population reads the subplot level. `trm` is untouched (its PyTorch = JAX numbers are the same to the last digit) and stays loadable: the first run can still be read.
- **Checks** (small frame `stub98` unless said):

| check | result |
|---|---|
| PyTorch = JAX on `tra` (model, predictive score); small frame and real frame | log weight 4e-7, gradients 2e-4 and 3e-5 relative (bar 5e-3); score 2e-7 / 2e-6 |
| `tests/nimiwae_d103.py tra`, R1 to R5 as for `trm`; small frame and real frame (2,099 trees) | 6 of 6 on both |
| R6: before the first reading the path is at or below it and smaller for a faster tree; with the free departure off it does not depend on z and is the forward step inverted | the slot before, made visible, grows into the first reading within 1e-7 in (905 trees of the real frame) |
| D102's C1 on a trained `tra`: a hidden reading tells nothing | 0.0 |
| resumed = straight | 187 of 187 tensors |
| two epochs, then every step of `POST=d103` | runs to `d103_tra_compare.json` |
| the bundle's modes, dry: `PROBE=d103` (also with `D103_D101=1`), `POST=d103` for either form, the forecasting test at another checkpoint | the commands are as written; an unfinished run is refused |

- **Two epochs on the small frame (not a result, and it does not settle E1):** F 0.0470 (`trm` 0.0476). On the D91 ruler against `trm` trained as long: E1 +0.175 (0.235 against 0.060), size +18 %, E2 and E3 the same. At two epochs the level's posterior is still its prior and the sapling rates are not learned, so a back-cast over two or three intervals crosses the 1 in limit in many draws and the answers sit in the middle. Whether that goes away with training cannot be read here; the server run decides. It is the open risk of this amendment.
- **New in the bundle:** `D103_ARM` (tra, the default; trm reads the first run), `D103_D101=1` (D101's switch, off), `D102_EPOCH` and `D102_REF` for `POST=d102` (the forecasting test at another checkpoint, into `out/d102_e<epoch>_compare.json`). Results of `tra`: `out/d103_tra_compare.json`, `out/d103_tra_turn.json`.
- **Bundle:** `nimiwae_r8/nimiwae70_gpu_d103b.tar` (md5 1fdf2e5e..., commit ed77c78, frame `d92`, with D102's reference lines). The watcher did not answer from here after the interruption (2026-11-18, 22:30 UTC on): the first run's end and any `POST=d103` are unread.
- **Disk (user, 2026-11-18: "please be mindful of the diskspace"; 25 GB free of 1.6 T).** A bundle carried the frame every time (247 MB; thirteen of them are 3.0 GB of this folder's 8.2 GB). `package_gpu.sh` now takes `CODE_ONLY=1`: the data stay out, the bundle is unpacked over the folder of a full bundle, and `run.sh` stops unless `data/seq.parquet` is the frame the bundle was packed for (`data.md5`; checked: no data, the right frame, another frame). The same code as the bundle above without the data: `nimiwae_r8/nimiwae70_gpu_d103b_code.tar` (6.8 MB, md5 cab969cd...); its frame is the one in the D102 bundle that ran on the server (seq.parquet md5 15692ecf...). No older bundle is deleted without the user's word.
- **To read first, before `tra` is trained** (no training, the checkpoints of the first run are on the server): `D103_ARM=trm POST=d103` (the fall's cause: the noise readings and the checkpoint readings of `d103_trm`) and `POST=d102` at epoch 24 for `d92_cr`, `d92_cft` and `d103_trm` (F of the forward part before the fall; it is the part `tra` shares).

**D103 measured (2026-11-19; `d103_trm` and `d103_tra`, 60 epochs each, read through the watcher; `nimiwae_r8/out_d103/`). `tra` is the first model that carries a tree forward; its path before the first reading is wrong; neither run is adopted.**
- **The forecasting test, one visit ahead** (87,151 forecasts; B2 0.0447, B3 0.0376; paired plot bootstrap, 5th to 95th percentile):

| run | F | against B2 | against B3 | T1 | T2 | against `d92_cr` |
|---|---|---|---|---|---|---|
| `d92_cr` | 0.0443 | -0.8 % | +17.8 % | met | no | |
| `d92_cft` | 0.0447 | -0.1 % | +18.7 % | no | no | +0.8 % |
| `d103_trm`, epoch 24 | 0.0418 | -6.5 % (-7.2 to -5.8) | +11.0 % | met | no | -9.1 % (against `cr` at epoch 24, 0.0460) |
| `d103_trm` | 0.0420 | -6.1 % (-6.9 to -5.3) | +11.5 % (+10.7 to +12.3) | met | no | -5.3 % |
| **`d103_tra`** | **0.0397** | **-11.2 %** (-11.8 to -10.4) | **+5.5 %** (+4.8 to +6.3) | met | no, by 0.5 to 1.3 points | -10.4 % (-10.9 to -10.0) |

  By visible records (2 / 3 / 4 and more): `tra` 0.0484 / 0.0378 / 0.0270; B2 0.0534 / 0.0427 / 0.0322; B3 0.0465 / 0.0354 / 0.0252. By the last diameter (below 5 / 5 to 9 / 9 in and more): `tra` 0.0770 / 0.0379 / 0.0278; B3 0.0721 / 0.0360 / 0.0267.
- **Two visits ahead** (50,588; B2 0.0738, B3 0.0616): `tra` 0.0622, -15.8 % against B2 and +0.9 % (+0.1 to +1.7) against B3; `trm` 0.0703; `cr` 0.0675.
- **Against the expectation written before the run:** T1 met by 11 % (expected 8 to 10); T2 not met at +5.5 % where the scalar form in the open stood at +7.3 to +8.9 %: the conditions added about 2 points, a little less than T2 needs.
- **`tra` is a clean reading:** the bound at 32 draws rises to +2.18 at epoch 60 (`cft` +2.39), the gap to many draws is 0.06 at epochs 24 and 60, no flowed draw outside the box (0.1 %), 11 to 14 effective draws of 32.
- **The D91 ruler against `d92_cft`:**

| | E1 | E2 | E3 | G1 | size |
|---|---|---|---|---|---|
| `d103_trm` | +0.0214 | +0.0068 | +0.0010 | -0.001 yr | +98 % (0.252) |
| `d103_tra` | **+0.266** (0.311) | +0.0018 (95th percentile +0.00205: over the bar by 0.00005) | +0.0001 | -0.001 yr | **+220 %** (0.398 against 0.124) |

  `tra`'s size error one visit back from the first reading is 0.324 where `cft`'s is 0.087.
- **Why `tra`'s path before the first reading is wrong (read from its readings): the free departure.** Its gain went from 0 to 1.14. It applies only to intervals no reading ever checks and it costs nothing (the decoder's head sets it; it is not a draw with a prior), so it is not a departure around the tree's rate but a free knob, and the evidence at the slots before a first record (a FALSE label one visit before a first sapling record; an unrecorded slot is a little likelier for a tree that is not there yet) turned it up: trees shrink too fast backward. That is my error in am. 1 revised: "it has to be drawn" is right, and what I built is not drawn. The two epochs on the small frame had shown it (E1 0.235) and I could not tell it from an untrained model.
- **The first run's fall, read from its checkpoints: two of my three readings were wrong.** The flowed draws outside the box are 20 % at epoch 12, 31 % at 24, 36 % at 36, 66 % at 48, 78 % at 60, and the gap between 32 and many draws goes from 0.12 to 1.29: D98's latent scale. The noise did not close (median 0.27 in, tenth percentile 0.18; `tra`: 0.12 and 0.08), and there is no ridge between the level and the first diameter (median correlation -0.07; `hir` -0.54). `tra` has none of it without D101's switch; which of its changes did that is not separated.
- **Verdicts by the rule:** `trm`: not adopted (not a clean reading; E1 and E2). `tra`: not adopted (E1 and E2). The base stays `d92_cft`.

**D103 am. 2 (2026-11-19, registered before its code): the free departure before the first reading is removed (form `trb`); first, the trained `tra` is scored with it switched off.**
- **`trb`** is `tra` without the free departure: before the first reading the path is the forward step inverted with the tree's level, nothing else. What answers for a FALSE label one visit before a first record is then the tree's level (a draw with a prior), the population's rate at small sizes (taught by sapling readings through the forward step) and the age (not yet at breast height), as for every form.
- **Read first, without training:** `out/d103_tra` copied to `out/d103_tra0` with the gain at 0 in every checkpoint, and scored as a run (`D103_FREE_OFF=1 POST=d103`). Its forecasts must be `tra`'s to the last digit (the part after the first reading does not read the gain). If its size error and E1 come back toward `cft`'s, the reading above stands and `trb` is trained; if they do not, the backward path itself is at fault and `trb` is not trained before that is understood. `d103_tra0` is a reading, not a candidate: it was not trained as it is scored.
- **Bars: D103's, unchanged.** E2 is over its bar by 0.00005 in `tra`; nothing is done about it and it is read again on `trb`.

**D103 am. 2, measured in the open before any training (2026-11-19; `nimiwae103_back.py`, with a selftest; `nimiwae_r8/out_d103/back.json`): working back from the first reading by inverting the growth cannot reach `cft`. `trb` is not trained.**
- **The size benchmark's own instances** (5,827 hidden records of 3,662 lineages on the held plots; 2,769 lineages have a visible interval), mean |log DIA error|, in all and by years back (under 6 / 6 to 11 / 11 to 16 / 16 and more):

| | in all | by years back |
|---|---|---|
| no growth (the first reading itself) | 0.357 | 0.233 / 0.335 / 0.542 / 0.605 |
| the forward step inverted, the population's rate | 0.218 (mean signed +0.184) | 0.169 / 0.212 / 0.292 / 0.287 |
| the same with the tree's level | 0.212 (+0.176) | 0.162 / 0.207 / 0.285 / 0.286 |
| K2: a regression on the first reading, the years, the conditions, the visit | 0.183 | 0.144 / 0.176 / 0.241 / 0.262 |
| K3: K2 and the other trees of the subplot at the hidden visit (how many, their mean diameter) | 0.149 | 0.107 / 0.144 / 0.207 / 0.240 |
| `d92_cft` (the model) | 0.124 | 0.087 / 0.117 / 0.178 / 0.232 |
| `d103_trm` at epoch 36, `d101b_hir` | 0.202, 0.211 | |
| `d103_tra` | 0.398 | 0.324 / 0.387 / 0.513 / 0.569 |

- **What it says.**
  1. **The forward step inverted is the wrong estimate**, by 18 % too large, with or without the tree's level. A tree that has just reached the limit is one that grew faster than its like, and there are many more small trees than large ones to come from; the inverse of the expected growth knows neither. A plain regression of the hidden size (K2) is already 13 % better.
  2. **The other trees of the subplot at the hidden visit carry 18 %** (K2 to K3, with two numbers of them). `cft` reads them slot by slot through the decoder's state, and is 17 % better still. `hir` and `trm`, whose paths before the first reading read no slot, sit at 0.20 to 0.21: where a back-cast without the neighbours lands.
  3. The tree's level adds 3 % to a back-cast (0.218 to 0.212; 4 % on the lineages that have a visible interval): what a tree does later says little about its size before.
- **Consequence, by am. 2's own rule:** `trb` (the level alone on the inverted step) would land near 0.21, not near `cft`'s 0.124, and is not trained. The form is built and checked (below) and stays in the code.
- **A correction to am. 2:** "its forecasts must be `tra`'s to the last digit" was wrong. The weight of a draw includes the evidence before the first reading, so switching the departure off moves the level's posterior and with it the forecast a little (small frame, two epochs: F 0.0472 against 0.0470).
- **Built with am. 2 (all checks pass):** the form `trb`; `nimiwae103_variant.py` and `D103_FREE_OFF=1 POST=d103` (the trained `tra` copied to `out/d103_tra0` with the departure off and scored; a copy has no age rows of its own, so G1 is not read for it); PyTorch = JAX on `trm`, `tra`, `trb`; `tests/nimiwae_d103.py` 6 of 6 on `trb`; C1; resumed = straight; the bundle's modes. Small frame, two epochs: with the departure off E1 goes from 0.235 to 0.082 and the size error falls by 27 %, so the departure is what broke `tra`'s E1; what remains is item 1 and 2.
- **Where D103 stands.** After the first reading the form is right: `tra` carries a tree forward (T1 by 11 %, T2 missed by 0.5 to 1.3 points, the open reference reached two visits ahead) and trains cleanly. Before the first reading no form of D103 is right, and the open lines say what a right one needs: every hidden slot read with its neighbours, and an estimate that is taught by hidden sizes (a regression, or `cft`'s free early path), not derived from the growth.
- **Bundle (code only, 6.8 MB):** `nimiwae_r8/nimiwae70_gpu_d103c_code.tar` (md5 f3d74f90..., commit 2cb9444). The one reading it offers without training: `D103_FREE_OFF=1 POST=d103 bash run.sh cuda` (`out/d103_tra0_compare.json`; expected from the open lines: a size error near 0.21 and E1 far below 0.31, still short of `cft`).
- **Open, for the user:** (a) two models, each for what it measures best: `d92_cft` completes the past, `d103_tra` projects forward; nothing more to train. (b) one model: `tra` after the first reading, and before it a path that reads each hidden slot's state and is taught on practice copies (D93's predictive term); first an open line with the neighbours' full records, then a build and a run. My recommendation: (a) as the working state now, (b) only if one model is required.

**D103, the covariates audited in the open (2026-11-19; user: "think this thoroughly. Maybe there are covariates that we didn't include or expose well enough"; `nimiwae103_covariates.py`, with a selftest; `nimiwae_r8/out_d103/covariates.json`). Missing covariates are worth little going forward; what is exposed badly is the tree's own measured history. Going backward the neighbours were there and went through the wrong function.**
- **Forecast, the D102 instances (87,151; B3 0.0376 refitted). What each group of inputs is worth** (boosted regression refitted without, or with, the group; paired plot bootstrap against B3), and whether `tra`'s rate reads it:

| inputs | worth | in `tra`'s rate |
|---|---|---|
| the tree's two measured rates before | 18.7 % (without them: B2, 0.0447) | only through the level (its posterior is 0.58 to 0.77 of the prior's width with one to three intervals) and a share of the last departure (median 0.23) |
| the neighbours' increments (plot, subplot) | 3.4 % | the plot's as a covariate; the subplot's through the subplot level (`tra`; `trm` had neither of the subplot) |
| crown ratio and crown class at the start | 1.0 % | yes |
| the rate before the last | 0.6 % | through the level only |
| the height at the start | 0.5 % | no |
| the canopy; the climate anomalies; the recorded events | 0.1 %; 0.0; 0.0 | yes |
| *not in B3:* where the tree stands among the others (basal area of larger trees, its diameter over theirs) | 0.8 % | no: the pooled records cannot say who is larger than this tree |
| *not in B3:* more of its past (the last interval's length, a third rate back, height growth, crown change) | 0.7 % | no |
| *not in B3:* the other trees at the hidden visit, the neighbours' fates | 0.6 % | mostly (the subplot level, the event features) |
| *not in B3:* tree class, broken top, damage; aspect, forest type, soil, normals, the species | 0.1 %; 0.1 % | no; yes (the statics) |
| *all that B3 does not read, together (B4)* | 1.7 % (0.0370) | |

- **It is not the network.** A perceptron of the form's size (two layers of 64) on B3's inputs and target: 0.0376, B3's to the digit (-0.0 %, -0.3 to +0.3); three layers of 256: 0.0381.
- **It is how the tree's history is fed.** Fitted on every interval of the fit plots, as a form is (1,100,269), and read on the same instances: the population alone 0.0459; **with the tree's two measured rates before as plain inputs: the boosted regression 0.0382, the perceptron of the form's size 0.0378** (0.5 % above B3). `tra`, which passes the same history through a level and a share, is at 0.0397. The 5 % between them is the price of that passage; the covariates `tra` lacks (height, standing, more past) are 1 to 2 % on top.
- **Back-cast, the size benchmark's 5,827 hidden records (K3 0.151 here, with two numbers of the neighbours):** K2 (no neighbours) +21 %; added to K3: the tree's rate after its first reading -6.2 %, the other trees of its own species at the hidden visit -4.0 %, the first visible record's own height and crown -2.7 %, the others' basal area, the plot's others, the canopy, the forest type, planted -1.8 %; all together (K4) -11 %: 0.135 (`cft` 0.124).
  - The neighbours at the hidden visit were among `tra`'s inputs, but only inside a growth rate that is then inverted; what they tell is the size itself.
  - No form reads the neighbours of the tree's own species on the subplot: the pooled subplot records carry no "same species as this tree" (the plot level has it, under `plotpool`, which the base does not use). That is a gain open to `cft` too.
- **What follows, proposed and not registered until the user says so (am. 3):**
  1. *After the first reading:* the rate network reads the tree's measured history as plain inputs (the two measured rates before with their flags, the last interval's length) and the height at the start; the level stays for what is left and for a tree without a measured interval; the share goes. Expected from the open: about 0.038 (T2 would be met).
  2. *Before the first reading:* the size read from each hidden slot's state (the neighbours, with a same-species flag) and the tree's later rate, anchored at the first reading and taught by hidden sizes on practice copies (D93's predictive term, registered and built, never run). Expected from the open: between K4's 0.135 and `cft`'s 0.124.
  3. *Later, small:* the tree's standing among the others as a covariate (0.8 %): it needs new tensors.

**D103 am. 3 (2026-11-19, registered before its code; user, on the proposal that closes the covariate audit: "yes"): the tree's measured history as plain inputs of the rate; before the first reading a step that reads the hidden slot and is taught on hidden sizes. A new form, `trh`; `trm`, `tra`, `trb` stay as they are.**
- **After the first reading.** log rate = the rate network + the level. The network reads what `tra`'s read (the conditions, the start's diameter, crown class and crown ratio, the slot's covariates, events and subplot level) and, new:
  - *the tree's measured history:* of the two most recent measured intervals before this one (both readings visible), the log of the inches a year (floored at 0.02) and the yearly change of the log diameter, each with a flag; the length of the most recent one; how many measured intervals came before;
  - *the height* most recently visible before the slot, with a flag.
  The share of the departure before is gone: the history replaces it. The level stays, one draw per tree, for what the history does not say and for a tree without a measured interval. Nothing reads the interval's own end (the checks R5 and C1), and nothing of the decoder's state.
- **Before the first reading.** The path is still anchored at the first reading and worked back interval by interval. A step starts from `trb`'s (the forward step inverted, with the level) and is corrected: the diameter before = the diameter after x sigmoid(logit(the inverted step's share of it) + correction), the correction a network of the conditions, what is known at the interval's end, the subplot level at the earlier slot (the other trees there), the diameter after, the level and the decoder's state at the earlier slot. Its last layer starts at 0, so training starts at `trb`. A diameter never grows going back and never passes the first reading.
- **The correction is taught, which `tra`'s departure was not:** the form is trained with D93's predictive term (`--pred 1`: practice copies of the fit plots' microplot lineages, their records before the first one at the subplot level hidden; the score of the hidden sizes under the copy's posterior). The trainer refuses `trh` without it. D93's other items (the plot level, its ruler) are not part of this.
- **Not in this amendment, owed:** "the same species as this tree" on the subplot's pooled records (4 % of the back-cast in the open; it needs the species in the record tables of both frameworks); the tree's standing among the others (0.8 % of the forecast; new tensors).
- **Expected from the open lines:** F about 0.038 (the perceptron with the two rates as plain inputs: 0.0378), so T2 met; the size error between K4's 0.135 and `cft`'s 0.124 without the same-species inputs (K3 with the later rate, the first record and the stand: about 0.14), so the size bar (+1 %) is not expected to be met and E1 is open. The run decides.
- **Bars: D103's, unchanged** (T1; T2; adopted if T1, F below `d92_cr`, a clean reading, and E1, E2, E3, G1 within the D91 bars against `d92_cft`; size reported). The base is trained without the predictive term; that is part of what is compared, and said with the result.
- **Run:** `out/d103_trh`, on the rules of `d92_cft` with `--pred 1`.
- **Before the GPU:** PyTorch = JAX on `trh` (the model and the predictive score); the checks of `tests/nimiwae_d103.py` on `trh` (with the correction's last layer at 0 the path before the first reading is `trb`'s); C1; resumed = straight; every script tried on the small frame first.

**D103 am. 3 built (2026-11-19; not trained on the real frame).**
- **The form `trh`** (`TreeRate(anchored=True, free_departure=False, history=True)`, both frameworks), as registered. The rate network gains ten inputs per slot (`measured_history`: the two most recent measured intervals before the slot as log inches a year and yearly change of the log diameter with their flags, the length of the most recent, the number so far, the height most recently visible with its flag) and has no share. Before the first reading the inverted step is corrected through `back_step` (the conditions, what is known at the interval's end, the subplot level at the earlier slot, the diameter after, the level, the decoder's state at the earlier slot), its last layer at 0 at the start. The trainer and the command line refuse `trh` without `--pred 1`. `trm`, `tra`, `trb` are unchanged (PyTorch = JAX numbers the same to the last digit).
- **Checks** (small frame `stub98`, and the real frame where said):

| check | result |
|---|---|
| PyTorch = JAX on `trh`, model and predictive score; small frame and real frame | log weight 1e-6, gradient 1e-4 relative (bar 5e-3); score 3e-6, its gradient 6e-4 (real), 2e-3 (small) |
| `tests/nimiwae_d103.py trh`; small frame and real frame (2,099 trees) | 6 of 6 on both |
| R7: the measured history against a computation by hand; nothing of the slot itself; a lower first reading moves the growth after the second one | 1,680 slots, largest difference 2e-7 |
| R6: with the correction's last layer at 0 the path before the first reading is `trb`'s (the forward step inverted) | within 2e-7 in |
| D102's C1 on a trained `trh`: a hidden reading tells nothing | 0.0 |
| resumed = straight, with the predictive term | 187 of 187 tensors |
| two epochs with `--pred 1`, then every step of `POST=d103` | runs to `d103_trh_compare.json` |
| the bundle's modes, dry (code only, the frame checked) | `PROBE=d103` trains `out/d103_trh` with `--pred 1`; `POST=d103` reads it; an unfinished run is refused |

- **In the PyTorch = JAX check the correction is perturbed at a tenth of the other zero layers' noise:** at the full noise it throws the practice copies' diameters so far that their score (about -1,000) is compared in float32's noise (gradient 3e-3 on the real frame, against a bar of 5e-3).
- **Two epochs on the small frame (not a result):** the predictive score rises from -2.62 to -1.06; against the other forms trained as long: size error -33 % against `d92_cft`, -18 % against `trm`, -30 % against `tra`; E1 0.060 (`trm` 0.060, `tra` 0.235, `cft` 0.075); F 0.0473 (`tra` 0.0470). The red flag `tra` showed at this point (E1 0.235) is not there.
- **Bundle (code only, 6.8 MB):** `nimiwae_r8/nimiwae70_gpu_d103d_code.tar` (md5 9f1f0094..., commit 7cade43; unpacked over the folder that holds the frame); to run: `PROBE=d103 bash run.sh cuda`, then `POST=d103 bash run.sh cuda` (`out/d103_trh_compare.json`, `out/d103_trh_turn.json`, `out/d102_compare.json`). An epoch costs about a third more than `tra`'s (the practice copies, and three evaluations of the rate for a step before the first reading).

**D103 am. 3 measured (2026-11-20; `out/d103_trh`, epoch 60, three seeds; read from the watcher, copies in `nimiwae_r8/out_d103/`). `trh` meets both forecasting tests, the first form to do so, and is not adopted: the reading is not clean and E2 misses its bar. `d92_cft` stays.**

| bar | result | |
|---|---|---|
| T1: F below B2 (0.0447) | F 0.0390, 12.6 % below | met |
| T2: F at most 5 % above B3 (0.0376) | 3.7 % above [3.0, 4.5] (`tra`: 5.5 %, `trm`: 11.5 %) | met |
| F below `d92_cr` (0.0443) | 11.9 % below; two visits ahead 0.0621 against B3's 0.0616 | met |
| a clean reading | 9.4 % of the draws outside the flow's box (limit 5 %); the gap between the fit's and the monitor's bound 0.052 at epoch 24, 0.074 at 60 | missed |
| E1 against `d92_cft` | 0.0421 against 0.0452: 6.8 % better [0.7, 12.7] | within, better |
| E2 (bar +0.002) | 0.0848 against 0.0817: +0.0031 [0.0028, 0.0034] | missed |
| E3 (bar +0.002) | +0.0004 | within |
| G1 | 8.425 against 8.427 | within |
| size (reported) | 0.1545 against 0.1271: 21.6 % worse [18.0, 25.5] | |

- **Against what was expected:** F about 0.038 was expected and 0.0390 came; the size error was expected between 0.124 and 0.14 and came at 0.154.
- **Against the other tree-rate forms** (same ruler): the back-cast failure of `tra` is gone (E1 0.042 against `tra`'s 0.311; size 0.154 against 0.400), and `trh` is better than `trm` on every measure (size 39 % lower, E1 37 % lower).
- **The size error rises as training goes on.** The single-seed readings the trainer takes at its checkpoints (not the three-seed reading above, and not a registered reading):

| epoch | 12 | 24 | 36 | 48 | 60 |
|---|---|---|---|---|---|
| `trh` size | 0.123 | 0.134 | 0.144 | 0.150 | 0.152 |
| `trh` E1 | 0.034 | 0.036 | 0.038 | 0.038 | 0.040 |
| `trh` E2 | 0.0862 | 0.0849 | 0.0845 | 0.0843 | 0.0844 |
| `d92_cft` size | 0.139 | 0.133 | 0.131 | 0.129 | 0.129 |
| `d92_cft` E1 | 0.049 | 0.046 | 0.045 | 0.044 | 0.043 |
| `d92_cft` E2 | 0.0848 | 0.0827 | 0.0821 | 0.0816 | 0.0813 |

  At epoch 12 `trh`'s size error and E1 are below `d92_cft`'s final ones; from there they drift up while the loss still falls (-1.28 at epoch 12, -1.61 at 60) and the prior's widest latent scale grows from 2.0 to 4.5. That is the pattern D98 am. 3 named (the latent scale running away), now on a form whose first epochs are good.
- **E2 is above `d92_cft` at every epoch** (and for every tree-rate form: `tra` +0.0018, `trm` +0.0068), so stopping earlier would not bring it inside its bar; at epoch 12 it is further out.
- **The base was trained without the predictive term** (as registered); that is part of the comparison.
- **Reading:** the forward design is settled (history as plain inputs carries the tree as well as the open reference does). What keeps `trh` out is not the form's first epochs but what training does to it afterwards, and a cost on E2 that the tree-rate forms share. An earlier epoch cannot be taken from this run: epoch 60 was the registered reading, and the checkpoint readings above were seen before any rule for stopping was fixed.
- **Not decided.** Open ways on, none registered: (a) a stopping rule fixed in advance on quantities that do not read the held-aside records (the share of draws outside the box, the gap between the two bounds), then a fresh run read at the epoch the rule gives; (b) holding the latent scale (D101's switch fixed the proposal but cost `cft` 3.8 % of size; not tried on `trh`); (c) finding where the E2 cost of the tree-rate forms comes from before either.

**D103, where the E2 cost of the tree-rate forms comes from (2026-11-20; user, on the three ways on after am. 3 measured: "go ahead" with the third). Read in the code and measured in the open; no model was changed.**
- **Every form that carries the tree's growth outside the latent z pays on E2**, and no other form pays as much (epoch 60, three seeds, against `d92_cft`'s 0.0817): the nine `d92` forms -0.0002 to +0.0003; `d95` to `d97` +0.0004 to +0.0022; `tra` +0.0018, `d101b_hic` +0.0028, `d101b_hir` +0.0031, `trh` +0.0031, `d98_hir` +0.0058, `trm` +0.0068, `d98_hic` +0.0087. The smallest of them, `tra`, is the one that still read a departure from z.
- **In the code:** E2 is the squared error of P(exists) one visit on, for a tree with at least two visible records. The probabilities of surviving, dying and being cut come from the decoder's state alone (`model.py`, `end = head[..., 2:5]`): the covariates, the subplot level and z. The diameter path, the tree effects (the level) and the measured history that `trh` gives its rate do not reach them. In `cft` the tree's growth has to pass through z to fit its readings, so the end's probabilities get it for free; in a tree-rate form it does not have to.
- **In the open** (`nimiwae103_survival.py`: E2's own instances, 212,708 on 4,040 held plots, 22.8 % gone, the same count as the benchmark's; a boosted classification fitted on 742,562 instances of the fit plots, read by E2's measure):

| line | squared error | against S1 |
|---|---|---|
| S0 the share of the fit plots | 0.1762 | +0.0846 |
| S1 the conditions, the last visible record, the visit (nothing of the tree's growth) | 0.0916 | |
| S2 with the number of records seen | 0.0914 | -0.0001 [-0.0003, 0.0000] |
| S3 with the tree's last measured rate | 0.0889 | -0.0026 [-0.0029, -0.0024] |
| S4 with the rate before it too | 0.0890 | -0.0025 [-0.0028, -0.0023] |

  The gain is on the trees that are gone (0.283 to 0.270); on the trees that are there nothing changes (0.035). One measured rate carries it; the second adds nothing.
- **Reading:** a tree's last measured growth is worth 0.0026 on E2's measure, which is the size of what the tree-rate forms lose (0.0018 to 0.0031 for the ones whose training held). That fits the suspicion and does not prove it: the open lines sit above the models' E2 (0.089 against 0.082), so the models read things these lines do not, and the test of the cause is a form whose end probabilities read the measured history.
- **Proposed, not registered:** am. 4, the end's probabilities read the tree's measured history (the ten inputs `trh` already builds, none made from the interval's own end) through a small addition to the three logits, starting at 0. It would not touch the other thing that keeps `trh` out, the drift of its size error through training.

## D102 — A forecasting test as the yardstick for growth forms (user, 2026-11-18: "cft is not a good model, it's a loose one that just adjusts the rates to connect two measurements. it learns nothing about the tree. same for cr."; on the proposal to define a test a loose model cannot pass and register it as the yardstick before anything else is built: "yes"; recorded before any code and before any number)
**Why.** In `cr` the rate and the ceiling's excess, in `cft` the target and the speed, are read afresh from the decoder's state at every visit (`nimiwae/growth.py`: `ChapmanRichards`, `TimeCell`). Nothing in either is a property of the tree held across intervals. Every form that took freedom away scored worse on the size benchmark (one regime for life +21 %, D95; one ceiling per tree, D97; one rate per tree +55 %, D98 / D101), and the bar "no harm on size against `cft`" therefore made the loosest model the yardstick. No test so far asks what a model that only connects a tree's measurements cannot do.

**The test F (forecast).** A tree's last measured record is hidden, with everything the tree has from that visit on: its sizes, crown, damage, and its end. The model is told only that the tree is alive at that visit. What it must give is the diameter there, from the tree's earlier records.
- **Instances:** every lineage on the fold's held plots with at least 3 measured records (so at least 2 stay visible). Fold 0, all held plots, 3 scoring seeds, as the D91 ruler.
- **What stays known:** the visit itself, as in NIMIWAE's use (a visit that happened, a tree whose record is missing): the years elapsed, the climate anomalies, the events recorded for the subplot, the other trees' records on the subplot and their growth over the interval. None of these is made from the hidden record (the neighbours' increments are leave-one-out; the subplot level excludes a tree's own record).
- **F = mean |log DIA error| at the hidden record.** F2: the same with the last two records hidden, scored at the last (lineages with at least 4 records): a longer horizon, a reading.
- **Not built:** a blind variant in which the hidden visit's own information (neighbours, events) is withheld too. It needs a change to what the tensors read; it is added if F does not separate the models.

**Reference lines, made in the open on the same instances (no model; fitted on the fold's fit plots, read on its held plots).**
- B0: no growth (the last visible diameter).
- B1: the tree's own rate: its annual increment over its last visible interval, carried over the years ahead (never below 0).
- B2: the population, without the tree's history: a boosted regression (absolute error) of the annual log-DIA increment on what is known without the tree's earlier growth: species group, the last visible diameter, height, crown ratio and crown class, stand origin, site class, ecoregion, canopy cover, the years ahead, the neighbours' increments over the interval and the events recorded for it.
- B3: the same with the tree's history: the tree's own annual increment over its last visible interval and over the one before, and its number of visible records.
- B3 - B2 is what a tree's own history is worth in the open.

**What "knows the tree" means (before any number).**
- T1, it carries the tree forward: F below B2 (the 95th percentile of the paired difference F - B2 below 0). A model at or above B2 forecasts no better than its conditions alone.
- T2, as well as the open reference: F at most 5 % above B3 (95th percentile).
- Reported with them: F against B0 and B1; F by years ahead (below 4.5, 4.5 to 6.5, 6.5 to 9, 9 and more), by the last visible diameter (below 5 in, 5 to 9, 9 and more) and by visible records (2, 3, 4 and more).

**The yardstick from here on.** A growth form is judged on F: form A is better than form B when the 95th percentile of the paired difference F_A - F_B is below 0, and a form is adopted only if it meets T1. The D91 ruler (E1, E2, E3, size, G1) is still reported for every run; "no harm on size against `cft`" is no longer a bar for a growth form. Paired plot bootstrap, as before.

**Read first, no training:** the epoch-60 models already on the server: `d91_pool` (free increments), `d92_cr`, `d92_cft`, `d95_crp`, `d95_cfp` (one regime for life), `d97_cfa` (one ceiling per tree), `d98_hir`, `d98_hic` (not clean readings: D98 am. 3), `d101b_cft`, `d101b_hir`, `d101b_hic`. The user's statement is the prediction under test: `cr` and `cft` do not meet T1.

**Checks before any reading (B1 to B3 of the build).**
- C1, nothing of the hidden record reaches the model: with the hidden records' sizes, crown and damage replaced by other values, every prediction at a hidden record is identical (same seed).
- C2, the reference lines on a made-up frame with known growth: B0 and B1 exact; a tree growing at its own constant rate is forecast exactly by B1.
- C3, the instances the server scores are those the reference lines were made on: the same keys, or the comparison stops.

**D102 built (2026-11-18; no model has been read on the test yet).**
- **Checks** (`tests/nimiwae_forecast.py`, stub frame and stub models):
  - C1 PASS: with every hidden record's own values replaced (diameter, height, crown ratio and class, damage, actual height, tree class), all 995 forecasts are identical for `d92_cft` and for `d98_hir` (largest difference 0); with the last visible diameter changed by 20 % they move by 0.13 and 0.15 in log.
  - C2 PASS: on a made-up frame with known growth, B0 exact (4e-16) and B1 exact up to leap days (1.2e-04); the instances' own columns as made.
  - C3 PASS: the comparison reads a run whose instances are those of the lines and stops for one that lacks an instance or a scoring seed of one. (Found by the check: a run with a seed missing for some instances would have been read; it is now refused.)
- **The reference lines on the real frame** (`--lines102`: fold 0, fitted on 308,953 forecasts of the fit plots, read on the held plots; `nimiwae_r8/out_d102/d102_lines.parquet`, md5 66fe1dbd...), mean |log DIA error|:

| | one visit ahead (87,151 forecasts, 3,897 plots, median 5.9 yr) | two visits ahead (50,588, 3,065 plots, 11.8 yr) |
|---|---|---|
| B0 no growth | 0.0899 | 0.1616 |
| B1 the tree's own rate | 0.0501 | 0.0856 |
| B2 the conditions, without the tree's history | 0.0447 | 0.0738 |
| B3 the conditions and the tree's history | 0.0376 | 0.0616 |

  - A tree's own history is worth 16 % in the open (B3 against B2), at both horizons. By the last visible diameter (one visit ahead, B0 / B1 / B2 / B3): below 5 in 0.118 / 0.098 / 0.080 / 0.072; 5 to 9 in 0.089 / 0.048 / 0.043 / 0.036; 9 in and more 0.080 / 0.035 / 0.034 / 0.027. By visible records: two 0.113 / 0.068 / 0.053 / 0.047; three 0.081 / 0.043 / 0.043 / 0.035; four and more 0.063 / 0.029 / 0.032 / 0.025.
  - So T1 asks for F below 0.0447 and T2 for F at most 0.0395.
- **The bundle's mode on the stub** (a bundle on the stub frame carrying stub lines; stand-ins for the epoch-60 models): `POST=d102` passes its gates, rescores three runs (two hides, three seeds each), skips a run that is not there, finds the server's instances equal to the lines' (2,844 and 1,698), writes `d102_compare.json`, and the watcher serves it. Two epochs on 900 plots: mechanics only.
- **Bundle:** `FIA/nimiwae_r8/nimiwae70_gpu_d102.tar`, md5 972de4f4c351bb43ac018a6599d1e77a, commit 4b1fdde; its 57 code files equal the commit and it carries the lines made here. To run: `POST=d102 bash run.sh cuda` in the folder that holds `out/` (no training; `D102_RUNS` picks the runs).

**D102, first run on the server (2026-11-18; `POST=d102`, pasted by the user): seven runs scored, stopped at the eighth.**
- **Stopped at `d98_hic`:** at its second scoring seed a hidden record had a forecast that is not a number (the first seed was clean on all 87,151). `d98_hic` is the run whose latent scale ran to the hundreds (D98 am. 3), not a clean reading, and superseded by `d101b_hic`. The code took any such forecast as fatal for the whole command. It now keeps the row with a missing loss, the comparison reports the run as not scoreable and reads the others (check added to `tests/nimiwae_forecast.py`). The user reruns with `D102_RUNS` without `d98_hic`; the bundle on the server is not changed.
- **F from the log** (means over the three seeds, not yet the paired comparison), one visit ahead / two visits ahead; the lines are B1 0.0501 / 0.0856, B2 0.0447 / 0.0738, B3 0.0376 / 0.0616:

| run | one visit ahead | two visits ahead |
|---|---|---|
| `d91_pool` (free increments) | 0.0449 | 0.0695 |
| `d92_cr` | 0.0443 | 0.0675 |
| `d92_cft` | 0.0446 | 0.0684 |
| `d95_crp` | 0.0491 | 0.0744 |
| `d95_cfp` | 0.0467 | 0.0709 |
| `d97_cfa` | 0.0468 | 0.0698 |
| `d98_hir` (not a clean reading) | 0.0766 | 0.1042 |

- **Before the paired comparison:** `cr` and `cft` are at the line of the conditions without the tree's history (0.0443 and 0.0446 against 0.0447) and about 18 % above the line with it; two visits ahead they are about 8 % below B2 and 10 % above B3. `d98_hir` is above the tree's own rate carried forward (0.0766 against 0.0501).

**D102 measured (2026-11-18; `POST=d102` on the server, ten epoch-60 models, 3 scoring seeds, paired plot bootstrap; read through the watcher; `nimiwae_r8/out_d102/d102_compare.json`). No model reaches the open reference; the free forms forecast as the conditions alone do; the forms built on one rate per tree forecast worse than the tree's own rate carried forward.**
- **One visit ahead** (87,151 forecasts, 3,897 plots; the lines: B0 0.0899, B1 0.0501, B2 0.0447, B3 0.0376). F, and F against B2 and B3 with the 5th to 95th percentile:

| run | F | against B2 (conditions, no history) | against B3 (with history) | T1 | T2 |
|---|---|---|---|---|---|
| `d92_cr` | 0.0443 | -0.8 % (-1.4 to -0.2) | +17.8 % (+17.0 to +18.6) | met | no |
| `d92_cft` | 0.0447 | -0.1 % (-0.7 to +0.6) | +18.7 % (+17.9 to +19.5) | no | no |
| `d91_pool` (free increments) | 0.0449 | +0.4 % (-0.2 to +1.1) | +19.2 % | no | no |
| `d101b_cft` | 0.0457 | +2.4 % (+1.7 to +3.0) | +21.5 % | no | no |
| `d95_cfp` | 0.0467 | +4.6 % | +24.2 % | no | no |
| `d97_cfa` | 0.0468 | +4.8 % | +24.4 % | no | no |
| `d95_crp` (one regime for life) | 0.0491 | +10.0 % | +30.6 % | no | no |
| `d101b_hic` | 0.0633 | +41.8 % (+40.5 to +43.0) | +68.3 % | no | no |
| `d101b_hir` | 0.0654 | +46.5 % (+45.1 to +47.8) | +73.9 % | no | no |
| `d98_hir` (not a clean reading) | 0.0766 | +71.5 % | +103.6 % | no | no |

  `d98_hic` was not scored (D102, first run).
- **The user's prediction** ("`cr` and `cft` do not meet T1"): `cft` does not; `cr` meets T1 as it was written, by 0.8 % (the 95th percentile of the difference is -0.0001). In substance both are at the line of the conditions alone: of what a tree's history is worth in the open (B2 - B3 = 0.0070) `cr` closes 6 % and `cft` nothing, and both are 18 % above B3. T1 was registered without a margin; it is not changed afterwards.
- **The more of a tree is visible, the less the free forms use it** (one visit ahead; B1 / B2 / B3, then `cr` / `cft`): two visible records 0.0676 / 0.0534 / 0.0465, 0.0520 / 0.0523; three 0.0433 / 0.0427 / 0.0354, 0.0427 / 0.0430; four and more 0.0290 / 0.0322 / 0.0252, 0.0332 / 0.0336. With four or more visible records the tree's own last rate, carried forward with nothing else, is 13 to 14 % better than `cr` and `cft`.
- **Two visits ahead** (50,588 forecasts; B1 0.0856, B2 0.0738, B3 0.0616): `cr` 0.0675 (-8.6 % against B2, +9.5 % against B3), `cft` 0.0684 (-7.3 %, +11.0 %), `d91_pool` 0.0695, `d101b_cft` 0.0721, `d95_crp` 0.0744, `d101b_hic` 0.0899, `d101b_hir` 0.0922. At the longer horizon the free forms are below B2 and close about half of the gap to B3.
- **The forms with one rate per tree** are above every line but no growth: `d101b_hir` 0.0654 against the tree's own rate 0.0501 (+31 %); with two visible records 0.0777 against 0.0676, with four and more 0.0480 against 0.0290. They are clean readings (D101), so this is the form as built.
- **A reading of why, not established.** In `hir` / `hic` a tree's diameters are one curve from the first slot (the first diameter plus the integral of one rate), and every measurement is a noisy reading of it: the learned diameter noise is 0.048 in log (`cft`: 0.025), two to three times FIA's tolerance. A forecast then starts from the curve's value at the last record, not from the record. The open form of D98 (0.0712 against 0.0798) was something else: the tree's rate applied from the adjacent measured diameter. What the lines say a tree-level model needs is both: a rate that is the tree's, and each interval free to depart from it by a little, so that the path passes through the measurements and the forecast starts at the last one.
- **`d101b_cft` against `d92_cft` on F:** +2.4 % (+2.1 to +2.7): the switch costs the control here too.

## D101 — The proposal in the prior's coordinates; variance limits that pass a gradient (user, 2026-11-17, on D98 am. 3 and the question whether the remedies add assumptions: "yep go with the first two then"; recorded before any code)
**Why.** D98 am. 3: in the two dimensions of z that carry the first diameter the prior's log variance sat at its hard limit (no gradient), the prior's mean grew to hundreds, the proposal followed it out of the flow's box of +-5, and there the flow is the identity: the proposal for the first diameter was a plain Gaussian that widened. D98's arms were read through that. The control shows a slow start of the same.

**Decision (two changes, one switch `--d101 1`; a model without it is the model of before, and every saved model loads and scores as before).**
1. **The proposal is built in the prior's coordinates.** It draws a standardised latent u (the encoder's Gaussian, then the flow on [-5, 5]) and sets z = prior mean + prior sd x u, with the prior's mean and sd held fixed inside the proposal; log q(z) = the density of u less the sum of the log prior sds. The age latent is untouched (its prior is N(0, 1) exactly). So the flow's box is 5 prior sds around the prior's mean whatever the latent's scale does.
   - It changes the proposal only. The model's statements about trees, its likelihood and its prior are those of before; the bound and the weighted estimates hold for any proposal with full support, and this one has it.
   - Held fixed means: no gradient reaches the prior through the proposal. The prior is trained by the model's side of the bound alone, as before.
   - What it rests on: a tree's posterior within 5 prior sds of its prior mean. Measured on D98's checkpoints the two means differ by about 0.2 prior sds in the runaway dimensions. Where it fails, the flow is the identity there, as today.
2. **Every log variance is squeezed into its range smoothly**: low + (high - low) x sigmoid(raw / ((high - low) p (1 - p)) + logit p), p = -low / (high - low): equal to raw at 0 with slope 1, and with a gradient everywhere. The ranges are those of before: the prior (-6, 3), the proposal (-8, 4), the tree effects' and the disturbance latent's proposals (-8, 2).

**Not claimed.** What pushes the prior's mean outward once its variance is stuck is not established (D98 am. 3). Change 1 keeps the proposal aligned whatever the scale does; it does not stop the scale from drifting. Change 2 removes the dead gradient; it is not shown to stop the drift. Both are read on the GPU with the bars below.

| Option | Verdict |
|---|---|
| The flow in the prior's coordinates + smooth limits | **chosen** (user): the same model, another proposal and another way to hold a parameter in its range |
| A fixed scale for the prior over z | rejected: removes the statement that the spread around what the conditions predict can differ by condition; another model, and every earlier comparison is against the learned prior |
| A wider box | rejected: the mean reached 994; no box follows that |

**Bars before code (none is loosened afterwards).**
- B1. Without the switch nothing changes: the package against the code of before D99 on the 35 models (`tests/nimiwae_port_model.py`), the posterior and the scoring (`tests/nimiwae_port_posterior.py`, `tests/nimiwae_port_scoring.py`) pass as before, and D98's checkpoints give the numbers of D98 am. 3 (`nimiwae98_turn.py --only-scale`, one checkpoint per run, identical).
- B2. PyTorch = JAX with the switch on (flow and Gaussian proposal with `cft`; `hir`; `hic`; the predictive term), within the bars of before; and every configuration of before still passes.
- B3. The proposal's density is right (`tests/nimiwae_d101.py`): log q of the draws as returned equals log q recomputed from z (flow and Gaussian, 1e-4); for the Gaussian family it equals the closed form N(prior mean + prior sd x m, (prior sd x s)^2); the importance-weighted estimate of a known normalising constant is 1 within 3 standard errors. With the prior's mean moved by 500 in one dimension, the share of standardised draws outside the box does not change (before: all of that dimension's draws leave it). The smooth limit: equal to raw at 0, slope 1 there, inside its range for raw from -1e4 to 1e4, and a gradient above 0 where the hard limit gives 0.
- B4. A stopped and resumed training with the switch equals a straight one in one process; a short run through the command with the switch writes its files and `nimiwae98_turn.py` reads its checkpoints.

**GPU runs (fold 0, JAX, 60 epochs, the rules of `d92_cft`, K 32), all with the switch:** `d101_cft` (the control rebuilt), `d101_hir`, `d101_hic`. `PROBE=d101` (`D101_ARMS`, default `cft hir hic`), `POST=d101` (rescoring, the comparison `out/d101_compare.json`, and `nimiwae98_turn.py` on every checkpoint into `out/d101_turn.json`).
- G1 (the change does what it should; per run, read from `d101_turn.json`): flowed draws outside the box at most 5 % at every checkpoint; the gap between the bound with 512 and with 32 draws at epoch 60 at most its value at epoch 24 + 0.10; the training loss at epoch 60 at most that at epoch 30. A run that misses G1 is not a clean reading and is reported as such.
- G2 (the change does not cost the control): `d101_cft` against `d92_cft` on the D91 ruler: no harm (95th percentile of the difference at most +0.002 Brier on E1, E2, E3, +1 % size, +0.05 yr G1). If it is harmed, the user decides before anything is read from the arms.
- G3 (D98's question again, on equal terms): `d101_hir` and `d101_hic` against `d101_cft`, D98's bars and D98's rule for the winner (an arm without harm goes on; both: `hir` unless `hic` is clearly lower on size; an arm that misses only the size bar is the user's decision with its cost).
- D94's base: D101's winner; else `d101_cft` if it passes G2 and is not worse than `d92_cft`; else `d92_cft`.

**D101 am. 1 (2026-11-17; one sub-bar of B3 was ill-posed and is replaced; found on the first run of the test, before any result was read).** B3 asked for "the importance-weighted estimate of a known normalising constant is 1 within 3 standard errors". It gave 0.76 (flow) and 0.82 (Gaussian). The unchanged proposal, without the switch, gives the same: 0.80 and 0.83, with 41 to 42 % of the sum in the top 0.1 % of the draws and single weights up to 24,754. In 16 dimensions with proposal sds between 0.45 and 1.9 prior sds that estimate has no usable variance, and its standard error means nothing: it cannot tell a right density from a wrong one. It is replaced by an exact identity that pins the same thing: with the same weights, log q(z) under D101 = log q of the proposal of before at u = (z - prior mean) / prior sd, less the sum of the log prior sds (largest difference 7.6e-06 Gaussian, 1.9e-05 flow, bar 1e-4). The other parts of B3 stand as registered.

**D101 built, bars B1 to B4 (2026-11-17; CPU, stub frame and real frame; nothing trained beyond stubs).**
| Bar | Result |
|---|---|
| B1 nothing changes without the switch | PASS: the 35 models' outputs identical, gradients within 1e-5 (`nimiwae_port_model.py`); posterior and scoring identical; D98's epoch-60 checkpoints of `d92_cft`, `d98_hir`, `d98_hic` give the scale readings of D98 am. 3 exactly |
| B2 PyTorch = JAX | PASS on the real frame: 45 of 45 configurations (the 39 of before and six with the switch: `hir`, `hic`, `cft` with the Gaussian and the flow proposal, `cfd`, the predictive term) |
| B3 the proposal's density, the box, the smooth limit | PASS (as amended above): round trip 7.6e-06 / 1.9e-05; the Gaussian closed form 1.1e-05; with the prior's mean moved by 500 in one dimension the proposal of before has 100 % of that dimension's draws outside the box, D101's 0.0 % before and after, and z follows the prior (+0.36 -> +500.36); the smooth limit is 0 at 0 with slope 1.000000, stays in its range for inputs to +-1e4, and passes a gradient of 0.05 to 0.21 two units beyond a limit where the hard one passes 0; JAX = PyTorch within 3.3e-06 |
| B4 resume, the command | PASS: resumed = straight with the switch (`cft` 175 of 175 tensors, `hir` 180 of 180); a run through the command with `--d101 1` writes its files and `nimiwae98_turn.py` reads its checkpoint |

- **Also unchanged:** the D100 step check (the trainer is not touched).
- **The bundle's mode on the stub** (a bundle built from this code on the stub frame with its validation plots; stand-ins for the epoch-60 files): the dry `PROBE=d101` issues the three commands with `--d101 1` on the base's rules; three two-epoch trainings (`cft`, `hir`, `hic`) finish; the bundle's own `POST=d101` passes its gates (verifier 169 of 169, tensors identical, the 35 models), rescores the base and the three runs, reads the checkpoints (flowed draws outside the box 0.02 % in all three; G1 "not readable" as it must be without epochs 24, 30 and 60), writes `d101_compare.json` and `d101_turn.json`, and the watcher serves both. The base it hands to D94 follows `adopt`, and a D101 run's options carry `--d101 1`. Two epochs on 900 plots: mechanics only, no reading.
- **Found on the way.** `nimiwae98_turn.py` assumed the first requested checkpoint exists: it now reads the checkpoints that are saved. Two faults were in the test's set-up, not the code (a stub folder without validation plots; missing epoch-60 stand-ins).
- **A reading, not a bar:** one configuration of before (the plot level) prints a gradient difference that changes in the fourth digit between processes (2.830e-05 against 2.828e-05; two cold runs differ the same way, so it is not the cache). All 45 pass in every run.
- **Files.** `nimiwae/model.py` and `nimiwae/jax/model.py` (`soft_limit`, the proposal's frame), `nimiwae/jax/weights.py`, `nimiwae/jax/train.py` and `nimiwae/cli.py` (`--d101`), `nimiwae/compare.py` (`compare101`), `nimiwae98_turn.py` (`--clean`: G1), `nimiwae_watch.py` (every comparison, the checkpoint readings), `package_gpu.sh` (`PROBE=d101`, `POST=d101`); `tests/nimiwae_d101.py`, `tests/nimiwae_resume.py`, `nimiwae/jax/equivalence.py`.

**D101 bundle (2026-11-17):** `FIA/nimiwae_r8/nimiwae70_gpu_d101.tar`, md5 91b084e902ea52e30edb75fb15c470be, commit 98e3454; NOT yet run on the GPU. Its 55 code files equal the commit; the data are those of the D98 bundle (`seq.parquet` 234,392,826 bytes). It is also the first bundle with D100 (the compile cache in `out/.jax_cache`, the step compiled once, the first step's seconds in the log), which has run on the CPU only. To run: `PROBE=d101 bash run.sh cuda && POST=d101 bash run.sh cuda` in the folder that holds `out/d92_cft`; the watcher of this bundle serves `d101_compare.json` and `d101_turn.json`.

**D101 am. 2 (2026-11-17; the first GPU run failed; the fault is in item 1 as built; recorded before the corrected code is tested).**
- **What happened.** `PROBE=d101` on the server: `d101_cft` (the control's own form with the switch) blew up. Training loss 4.07 / 3.41 at epochs 2 / 3, then 7.4 / 27.8 / 46.7 at epochs 4 / 6 / 8 (`d92_cft`: 0.16 / -0.61 / -0.91), falling slowly afterwards (8.7 at 40); held-aside bound -3.0 at epoch 2, -16.6 at 8, -50.1 at 32; effective draws 1 to 2 for the first twelve epochs; size error 0.310 / 0.39 / 0.42 at epochs 12 / 24 / 36 (control 0.139 / 0.133 / 0.131). The turn is at epoch 4, where the warm-up of the learning rate ends (5 % of the steps = 3 epochs). The user was told to stop the run; nothing of it is used.
- **The fault (found by reading, user: "just take a good look at the code").** Item 1 held the prior's mean and sd fixed inside the proposal (a stop-gradient in the JAX `joint`, a detach in the PyTorch `encode`). The prior's parameters were then trained by the density term log N(z; mean, sd) alone, with z treated as a fixed sample. But z = mean + sd x u moves with the prior. The gradient on the mean is E_w[u] / sd and on the log sd E_w[u^2] - 1: neither depends on where the prior is. A prior that moves takes every z with it, the decoder refits to the moved z, and the same push acts again: the prior chases itself at the optimiser's speed. In the frame of before the same term is harmless because z does not move with the prior.
- **Item 1 as corrected.** z = prior mean + prior sd x u keeps its gradient to the prior's parameters. Then log p(z) - log q(z) = log N(u; 0, 1) - log q_u(u): the prior's parameters drop out of the density terms exactly, and they are trained only through what z does in the model. This is the model with a standard-normal latent that the model shifts and scales by the conditions: the same family of distributions over records as before, which is what the user was told and agreed to. The registered sentence "held fixed means: no gradient reaches the prior through the proposal" was wrong and is withdrawn: that path is the model's own gradient, not the proposal's. The proposal's parameters keep their gradient (DReG) as before.
- **Why the bars missed it.** B1 to B4 are about densities, equality of the two backends and mechanics; the longest training with the switch was two epochs of 59 steps on the stub. Nothing asked whether training stays stable at the full learning rate.
- **New bar B5 (before any code is run).** A long small training on the stub frame, three arms on the same trees and seed (`cft`, 1,024 trees, batch 64, K 8, 400 epochs = 6,400 steps, warm-up 320 steps): (a) the model of before, (b) the switch as corrected, (c) the switch as shipped (reported, not a bar). Bar: from epoch 100 on, the loss of (b) is at no reported epoch more than 1.5 above that of (a), and at epoch 400 it is at most that of (a) + 0.5; its loss at epoch 400 is below its loss at epoch 100. If (b) misses it, the corrected form is not shipped and the user decides. B2 (PyTorch = JAX) and B3 are run again on the corrected code.
- **The bundle of before** (`nimiwae70_gpu_d101.tar`, md5 91b084e9...) carries the fault and must not be run again.

**D101 am. 3 (2026-11-17): B5 measured; the user decides to run the corrected switch on the GPU.**
- **B5** (`tests/nimiwae_d101_stability.py`, seed 0; logs in `nimiwae_r8/out_d101/stability/`), loss at epochs 50 / 100 / 200 / 300 / 400: the model of before 9.34 / 4.19 / 0.91 / -1.48 / -4.08; the switch corrected 10.36 / 5.19 / 1.22 / -1.01 / -3.45; the switch as shipped 11.11 / 6.54 / 3.91 / 4.50 / 4.85. The shipped form reproduces the failure (it stalls near +4 from epoch 200 and rises; largest excess +8.93). The corrected form: never more than 1.5 above the model of before from epoch 100 on (largest +1.00): PASS; its loss still falling (5.19 -> -3.45): PASS; at epoch 400 at most the model of before + 0.5: **FAIL** (0.63 behind). One seed; whether 0.63 is inside the spread between seeds is not measured (two more seeds were started and stopped at the user's word).
- **On the corrected code:** the density checks pass (`tests/nimiwae_d101.py`); PyTorch = JAX on 45 of 45 configurations (real frame).
- **Decision (user, on the missed part of B5 and the time the local runs take: "bundle it and I'll run it on the GPU"; earlier: "you may ignore pytorch now").** The corrected switch goes to the GPU as it is. What the local bar could not settle is read there: G1 (a clean reading) and G2 (the rebuilt control without harm against `d92_cft`) stand as registered, and G2 is the test of the 0.63.
- **Runs:** `out/d101b_cft`, `d101b_hir`, `d101b_hic` (the failed first run was `out/d101_cft`; a new name so that its saved state cannot be resumed). The control first: `D101_ARMS=cft PROBE=d101`, read on the watcher against `d92_cft` over its first epochs (the shipped form went wrong at epochs 4 to 8), then the two forms.
- **PyTorch** stays as the scorer; nothing waits on its training side any more.

**D101 bundle, corrected (2026-11-17):** `FIA/nimiwae_r8/nimiwae70_gpu_d101b.tar`, md5 25757d1b394db6d18a1b35db57fe49d0, commit d4dc889; its 55 code files equal the commit; not yet run on the GPU. The bundle of before (md5 91b084e9...) carried the fault and is removed here. Checked before packing: a short training of the committed code runs; the dry `PROBE=d101` issues the three commands into `out/d101b_<arm>` (`D101_ARMS=cft`: the control alone). The `POST=d101` path with the new names has not been run end to end (it was, with the old names, on the stub).

**D101 measured, the control alone (2026-11-18; the corrected bundle; `D101_ARMS=cft PROBE=d101`, then `D101_ARMS=cft POST=d101`: fold 0, epoch 60, all held plots, 3 scoring seeds, 273,970 instances, paired plot bootstrap; read through the watcher; `nimiwae_r8/out_d101/d101_compare_cft_only.json`, `d101_turn_cft_only.json`).**
- **Training holds.** `d101b_cft` against `d92_cft`, training loss at epochs 4 / 8 / 12 / 24 / 36 / 48 / 60: 0.36 / -0.83 / -1.17 / -1.55 / -1.72 / -1.82 / -1.90 against 0.16 / -0.91 / -1.20 / -1.58 / -1.74 / -1.85 / -1.92; held-aside bound +2.07 against +2.09 at 60. No turn at the end of the warm-up, where the first build blew up.
- **G1, a clean reading: PASS.** Flowed draws outside the box 0.00 % at every checkpoint (`d92_cft`: 1.8 % at epoch 12, 8.6 % at 60); the gap between the bound with 512 and with 32 draws 0.12 at epoch 24 and 0.12 at 60; the loss -1.64 at epoch 30, -1.90 at 60. The latent's scale stays put: the largest prior mean of any dimension is 0.5 to 0.6 at every checkpoint (`d92_cft`: 3.1 at epoch 12, 12.5 at 60).
- **G2, no harm to the control: FAIL on size.** Difference `d101b_cft` - `d92_cft` with the 5th to 95th percentile: size error 0.1321 against 0.1272, +3.8 % (+2.4 to +5.3; bar +1 %); E1 +0.0009 (-0.0002 to +0.0020); E2 +0.0002 (0.0000 to +0.0003); E3 +0.0003 (0.0000 to +0.0005); G1 -0.001 yr (-0.003 to 0.000). By years back to the first visible record the size error goes 0.088 -> 0.089 below 6 yr, 0.119 -> 0.123 at 6 to 11, 0.180 -> 0.190 at 11 to 16, 0.233 -> 0.247 beyond: the cost grows with the distance from the records. The bound on the fixed sample at epoch 60: +2.328 against +2.386 with 32 draws, +2.444 against +2.481 with 512.
- **A reading, cause not established:** in `d101b_cft` four of the 15 flowed dimensions have a prior sd below 0.1 at epoch 60 (0.07, 0.09, 0.06, 0.09; none at epoch 12; none in `d92_cft`): the model has all but switched them off. Whether that is where the 3.8 % goes is not shown.
- **As registered, G2's failure is the user's decision before the arms are read.** The user started `PROBE=d101 && POST=d101` (the two forms `hir`, `hic` with the switch, then the comparison). What that run can and cannot say: the arms against `d101b_cft` answer D98's question on equal terms; nothing with the switch becomes the base unless it also holds against `d92_cft`, which the comparison reports per arm (`against`). The file's `adopt` follows the winner among the arms and does not look at G2: it is not to be used for D94's base without that check.

**D101 measured, the two forms (2026-11-18; `PROBE=d101 && POST=d101` with the corrected bundle; fold 0, epoch 60, all held plots, 3 scoring seeds, paired plot bootstrap; read through the watcher; `nimiwae_r8/out_d101/d101_compare.json`, `d101_turn.json`). No winner. The switch is not adopted. `d92_cft` stays; D94's base is unchanged.**
- **G1: all three runs are clean readings.** Flowed draws outside the box 0.0 % at every checkpoint; the gap between the bound with 512 and with 32 draws at epochs 24 / 60: `d101b_cft` 0.12 / 0.12, `d101b_hir` 0.15 / 0.17, `d101b_hic` 0.17 / 0.17; every loss still falling at 60. The largest prior mean of any dimension stays at or below 1.0.
- **The training failure of D98 is gone.** `hir` / `hic` with the switch: training loss -0.32 / -0.34 at epoch 60, falling throughout (D98: lowest at epoch 23 / 29, +0.37 / +0.09 at 60); held-aside bound +0.40 / +0.43, rising throughout (D98: -0.11 / -1.16); effective draws 8.2 / 8.0 of 32 at epoch 60 on the fixed sample (D98: 3.7 / 3.9); the measurement sd of the diameter falls from 0.0515 / 0.0500 at epoch 12 to 0.0476 / 0.0451 (D98: it rose to 0.063 / 0.055).
- **G3: both forms miss E1, E2 and size, as in D98.** Arm - `d101b_cft`, with the 5th to 95th percentile:

| | `d101b_hir` | `d101b_hic` | bar |
|---|---|---|---|
| size error (control 0.1321) | 0.2064, +56 % (+52 to +61) | 0.2021, +53 % (+49 to +58) | +1 % |
| E1 Brier (0.0461) | +0.0159 (+0.0134 to +0.0184) | +0.0157 (+0.0132 to +0.0181) | +0.002 |
| E2 Brier (0.0818) | +0.0029 (+0.0026 to +0.0032) | +0.0027 (+0.0024 to +0.0030) | +0.002 |
| E3 Brier (0.0232) | -0.0002 (-0.0005 to 0.0000) | -0.0001 (-0.0003 to +0.0002) | +0.002 |
| G1 yr (8.426) | +0.004 (+0.001 to +0.009) | +0.001 (-0.001 to +0.004) | +0.05 |

  - Against `d92_cft`: size +62 % / +59 %, E1 +0.0168 / +0.0166. Against D98's own runs of the same form: size -0.6 % (`hir`), +3.0 % (`hic`); E1 -0.002 / +0.003.
  - Size by years back to the first visible record (control -> `hir` / `hic`): below 6 yr 0.089 -> 0.160 / 0.158; 6 to 11 yr 0.123 -> 0.201 / 0.196; 11 to 16 yr 0.190 -> 0.273 / 0.266; beyond 0.247 -> 0.289 / 0.286.
  - The bound on the fixed sample at epoch 60: `hir` +0.62 (32 draws) / +0.78 (512), `hic` +0.62 / +0.79, the control +2.33 / +2.44.
- **What D101 settles about D98.** D98's verdict stands, now on a clean reading. The collapse of the proposal (D98 am. 3) was real and is cured by the switch, but it was not what cost the size: with a healthy proposal the two forms end where D98's runs were at epoch 12, before their bound turned (0.208 / 0.206 then; 0.206 / 0.202 now). The loss sits in the forms as built.
- **What it leaves open.** In the open the same form predicted an earlier diameter better than a tree's own later rate (0.0712 against 0.0798 at 5.2 years back, D98); in the model it is at 0.160 below 6 years against the control's 0.089. Why the form does in the model about half as well as in the open is not established. Unchanged at every checkpoint: the rate effect and the first diameter tied under the weights (correlation -0.54) while the proposal draws them independently; the proposal's sd for the rate effect 0.75 against 0.65 under the weights; the response-strength spread at its cap for 99.8 % / 99.6 % of trees.
- **The switch (G2).** It keeps the proposal aligned and trains stably, and it costs the control 3.8 % on size (+2.4 to +5.3). Which of its two parts costs it is not measured. As registered: not adopted. `--d101` stays in the code, off by default.
- **`adopt` in the file is `d92_cft`** (no arm passes, the control is harmed).

## D100 — Less waiting on JAX compilation (user, 2026-11-17: "make use of all of these so that the wait time is reduced next time"; recorded before any code)
**Why.** Every start of a JAX run compiles: the PyTorch = JAX check (one program per configuration, about 40) and the training step, which is compiled twice per run because the last batch of an epoch is shorter. Nothing is kept between processes, so a resume or a second arm of the same form pays again. Measured on the CPU stub before this decision: about 20 to 25 s per training process (epoch 0 against epoch 1). No GPU figure exists.

**Decision.** For the next bundle; the D98 bundle (md5 b0427740...) is not touched and D98 is finished with it.
1. **Compiled programs are kept on disk.** JAX's persistent cache, in `out/.jax_cache` for a bundle (`JAX_COMPILATION_CACHE_DIR` names another folder) and in the user's cache folder otherwise. It serves a resume, a repeat of an arm, and the start-up check of every later bundle start. Its key covers the program, the shapes, the JAX version and the device, so it cannot serve a stale program; arms of different forms and CPU against GPU share nothing.
2. **The training step is compiled once per run.** The last batch of an epoch is brought to the batch size with copies of its first tree and that tree's noise; a weight per tree (1 in a full batch, 0 for a copy) takes the copies out of the loss and of both gradients. The noise is drawn outside the step at the real number of trees, with the same key and shape as before, so every tree gets the draw it had.
3. **The log says what the first step cost** (compiling, or loading from the cache), so the GPU figure exists after the next run.

**Not done, with the reason.** The loops over a lineage's 8 slots stay Python loops. `jax.lax.scan` would make the program smaller, but a loop of 8 becomes 8 trips through a loop construct on the GPU in place of one fused program: it risks a slower step for 60 epochs to save seconds once, and it cannot be measured here. The option stays open once item 3 has given a GPU compile time.

| Option for the last batch | Verdict |
|---|---|
| Fill it and weigh the copies out; same draws | **chosen**: one program, the numbers of every step unchanged up to round-off in the last step of an epoch |
| Drop it | rejected: up to a batch of trees unused per epoch, another step count |
| Leave two programs and rely on the cache | rejected: the first run of every arm still compiles twice |

**Bars (before code; none is loosened afterwards).**
- B1. Full batches only (384 trees, batch 64, one epoch, `cft` and `hir`, and `cft` with the D93 term): the trainer of commit d85bcc9 and the new one, in one process, give identical trained tensors and losses.
- B2. With a short last batch (400 trees, batch 64): the same number of steps, relative loss difference below 1e-5, largest relative weight difference below 1e-3 (attention key biases: absolute, below 1e-3): the tolerance of D99 am. 7's trainer comparison.
- B3. A stopped and resumed training equals a straight one inside one process (`tests/nimiwae_resume.py`), with a short last batch among its setups.
- B4. PyTorch = JAX on every configuration, as before.
- B5. One program for the step in a run with a short last batch (two before); a second process on the same cache does not compile it.
- Readings, not bars: seconds of the first step cold and from the cache, the start-up check cold and from the cache, the cache's size on disk, and whether two processes (cold, cached) give identical tensors (two processes were not bit-reproducible before: D91 am. 6).
- If B1 fails, the change to the step is not adopted as it is: the user decides.

**D100 am. 1 (2026-11-17; B1 failed on the first build; the design of item 2 changed, no bar changed).**
- **What failed.** With the noise drawn outside the step and handed in, `cft` kept every tensor but `hir` with full batches did not: the epoch's loss identical, 155 of 180 trained tensors different in the last digits (largest relative difference 3.9e-05).
- **Cause, measured** (one process, `hir`, 384 trees, each variant against the trainer of d85bcc9): the weight per tree alone, 180 of 180 tensors identical; the noise handed in at every step, 27 of 180; the noise drawn in the step as before and replaced by an input only where a flag says so, 180 of 180. Handing the noise in changes how the step's arithmetic is compiled, and with it the last digits. The weight is exact (a full batch multiplies by 1).
- **Item 2 as built.** The step draws its noise from the key as before. Only in a short batch a draw handed in takes its place: the draw made for the real trees alone, with the same key and shape as before, and the first tree's draw in the copies' places. A full batch therefore runs the arithmetic of before; every tree still gets the draw it had.
- **Kept in the cache: every program, the small ones too** (JAX's default keeps only programs that took a second to compile). The start-up check runs its gradients operation by operation, about 4,000 small programs (70 s of a 284 s profiled run on a filled cache); keeping them took the check from 245 s to 131 s on its cache (stub frame, one measurement), with the same numbers.
- **Tried and not kept: the check's gradients as one compiled program per configuration.** On the real frame 560 s cold and 247 s on its cache (350 s and 208 s before), a cache of 128 MB (28 MB), and numbers that differ between two processes. Reverted.

**D100 results (2026-11-17; CPU, this machine; no GPU figure yet: the log line of item 3 gives it at the next run).**
| Bar | Result |
|---|---|
| B1 full batches, identical | PASS: `cft` 175 of 175 tensors, `hir` 180 of 180, `cft` with the D93 term 175 of 175; the epoch records identical |
| B2 a short last batch | PASS: 7 steps in each; loss identical to the printed digits; largest relative weight difference 5.2e-07 / 9.7e-07 / 5.6e-07; key biases at most 4.4e-05; the real trees of the filled step against the same trees alone at most 3.9e-08 (a copy reaches no other tree) |
| B3 resumed = straight, one process, short last batch | PASS: `cft` 175 of 175, `hir` 180 of 180 |
| B4 PyTorch = JAX | PASS on the real frame: 39 of 39 configurations, the same numbers cold and on the cache |
| B5 one program for the step | PASS: two before, one now; none compiled on the cache |

- **Seconds, the step's programs (compile, or load from the cache):** `cft` 15.6 before, 9.9 now, 2.8 on the cache; `hir` 23.1, 9.6, 3.6. **A whole short training process** (400 trees, one epoch): `cft` 29.8, 21.4, 14.3; `hir` 37.9, 22.8, 16.2, and 9.4 once the small programs are kept too.
- **Through the command** (`hir`, the 900-plot stub, one epoch, two processes on one cache folder): both finish; the first step 12.2 s compiling, 7.3 s from the cache; one arm adds 3 to 5 MB to the cache.
- **The start-up check** (about 40 configurations): real frame 350 s cold, 208 s on its cache (before the small programs were kept; the 131 s above is the stub frame). Its remaining time is PyTorch, reading the frame and Python tracing, which no cache removes.
- **Two processes still differ in the last digits now and then, as before D100** (D91 am. 6). Six short trainings each: the trainer of before gave two different sets of tensors (4 and 2) and two losses; the new one two sets cold (3 and 3) and on the cache (5 and 1), one loss. Cold and cached runs fall in the same two sets, so the cache does not change the numbers. Through the command the two new runs logged an epoch loss of 147.96 and 146.51; the old code logged 146.51 twice.
- **Found, not changed:** on the stub frame the start-up check fails one configuration (the D93 score's gradient with the disturbance latent: `log_sd_dia` 1.55e-2 against the bar 5e-3), in the code of before D100 with the same number. It passes on the real frame, where the bundle runs it. A bundle's JAX training therefore cannot be started on the stub frame through `run.sh`; the command itself runs there.
- **Files.** `nimiwae/jax/train.py` (`filled`, the step, the log line), `nimiwae/jax/__init__.py` (the cache), `package_gpu.sh` (the cache folder in `out/`); `tests/nimiwae_d100_step.py` (B1, B2), `tests/nimiwae_resume.py` (B3, now with a short last batch), `tests/nimiwae_compile_time.py` (B4, B5 and the readings). No bundle is built from this: the next bundle carries it. The D98 bundle is untouched.

## D99 — The NIMIWAE code restructured, nothing removed (user, 2026-11-15: "I would first ask you to simplify the code base"; asked how far: "Restructure, remove nothing"; recorded before any code)
- **Why.** The code grew decision by decision: 21 growth forms as `growth in (...)` branches spread over the model, its JAX port, the readings, the comparisons and the bundle; four near-identical comparison functions; a 580-line bundle script with one copied block per decision; lines of several hundred characters.
- **Options (asked):** (a) remove what the decisions closed; (b) **restructure and remove nothing** (chosen by the user); (c) both; (d) only the D98 changes.
- **Scope.** The files the bundle ships (`nimiwae56.py`, `nimiwae70*.py`, `nimiwae_jax/`, `package_gpu.sh`). Every form, mode, reading and comparison stays runnable under the same command line, the same file names and the same output keys. The earlier generations (`nimiwae53 / 54 / 55` and their verifiers) and the one-off diagnostics are not touched: not removed, not restructured.
- **The rule: identical numbers.** A reference is taken from the code as it stands (commit 0e8f3ae) by one committed script, `nimiwae_golden.py`, on a small frame, and every step is compared with it:
  1. every growth form's PyTorch model under its frame rules: parameter names, shapes and initial values; the log weights, the DReG log weights, the draws, the sizes and the gradients of one batch; the age grid's log weights. **Bit for bit** (one thread).
  2. every form's saved model through the command line: the rescoring rows and readings (`--rescore91`, `--rescore93`), then every comparison (`--compare92 / 95 / 96 / 97 / 98`). Bit for bit.
  3. a short training of every form with the PyTorch trainer: bit for bit. With the JAX trainer: within 1e-3, because JAX training is not reproducible bit for bit between processes (D96 am. 3); the JAX model itself is held to the PyTorch one by the equivalence test.
  4. the bundle: the file list, and what `run.sh` would run in every mode (a dry run), character for character.
  Saved models must keep loading: no parameter is renamed and none is created in another order (the initial values are part of 1).
  Anything that cannot be kept identical is a stop: the step is not committed until the difference is explained and recorded here.
- **Also at every step:** PyTorch = JAX (40 configurations), the verifier (170 real frame, 169 stub frame), the self-test.
- **Steps, one commit each:** (1) the reference script and the reference; (2) the growth forms behind one table and one interface, PyTorch then JAX; (3) the comparisons on one core; (4) the readings; (5) `nimiwae56.py` split by concern behind the same module name; (6) the bundle script's modes from one table; (7) the long lines, by a formatter, checked by comparing the syntax trees. Then a new bundle.
- **Not in scope:** any change of behaviour, of a bar or of a default. A bug found on the way is recorded and fixed in its own commit, not folded into a restructuring step.
- **Reversal:** the commits revert one by one; the D98 bundle (md5 b0427740...) is built from the code before this decision and stays valid.
**Am. 1 (2026-11-15; user, while the reference was being built: "make the codebase readable, have the identifier be meaningful"; recorded before any model code changed).**
- **Added to the scope:** names that say what a thing is (variables, functions, classes, module attributes; `self`, not `s`), one statement per line, functions that do one thing, a docstring on each. Step 7 (a formatter over the old lines) is therefore replaced: the code is rewritten module by module, restructuring and renaming together, each module held to the reference before the next.
- **Where it goes (decided):** a package `nimiwae/` with modules named for what they hold (the frame and its rules, the model, the growth forms, the likelihood, the scoring, the readings, the comparisons, the command line). The files of today (`nimiwae56.py`, `nimiwae70.py`, `nimiwae70_cv.py`, `nimiwae70_score.py`, `nimiwae70_verify.py`, `nimiwae_jax/`) stay as entry points that import from it, so every command in this log, in the bundle and in the watcher keeps working. Option rejected: renaming the entry files too (it would break the recorded commands for a cosmetic gain).
- **What keeps its name, because it is an interface and not an identifier of the code:** command-line flags, environment variables of the bundle, run folder names, output file names, the keys of every JSON and the columns of every table the code writes, the frame's columns, the growth forms' names (`cr`, `cft`, `hir`, ...).
- **Saved models.** Parameters are renamed like everything else, with one table old name -> new name applied when a model is loaded (PyTorch checkpoints and the PyTorch <-> JAX weight transfer). The table must be one to one and cover every old name; the reference compares initial values through it, and every reference checkpoint must load and rescore to identical numbers. A JAX training state of a run still in flight is not translated: such a run is finished with the bundle it was started with (the D98 bundle); the new code refuses to resume it and says so.
- **A few symbols stay** where the decisions write the formula with them (K draws, z latent, DIA, HT), listed once in the package's glossary.
**Am. 2 (2026-11-15, state at a session restart; nothing of the model code is changed yet).**
- **Done:** D99 and am. 1 registered; `nimiwae_golden.py` committed (self-test PASS); the small frame cut (`FIA/nimiwae_r8/golden/data`: 240 TRAIN + 80 VAL plots from the stub frame); the 35 reference models written (`golden/ref/models`, `golden/ref/runs/*/f0_age1/model_e60.pt`); 6 of the 30 rescorings finished before the run was stopped for the restart (about 10 s each with 6 jobs: the whole reference takes minutes).
- **To resume, in this order:**
  1. finish the reference WITHOUT remaking the models (a remade checkpoint is newer than its rows): `python -I nimiwae_golden.py make ../nimiwae_r8/golden/data ../nimiwae_r8/golden/ref --only score,compare --g1 ../nimiwae_r8/stub98/out/{d92_cft,d98_hir,d98_hic}/f0_age1/g1_e2.parquet`, then `--only train` and `--only jax`;
  2. take it a second time into `golden/ref2` (all parts) and `diff ref ref2`: the reference must reproduce itself bit for bit (PyTorch) before anything is compared with it; what does not is recorded with its tolerance;
  3. the bundle's dry run of every mode as the fourth part of the reference (not written yet), from `package_gpu.sh` as of commit 0e8f3ae;
  4. then the package, module by module (am. 1).
- **Read so far for the design:** `nimiwae56.py` whole model class (init, decode, joint), `nimiwae70.py` model and age grid, the comparisons in `nimiwae70_cv.py`. Planned shape: growth forms as modules of their own (one per family: increments, Chapman-Richards, cells, ceiling, tree prior) created at the same point and in the same order as today, so the initial values stay identical; the four D95-D98 comparisons on one core that keeps the order of the bootstrap draws.
- **Open with the user (asked before D99, not answered):** whether the 29 unestablished FALSE truths leave the E1 ruler (D98 am. 2). The D98 bundle (md5 b0427740da634083e445f3766823d641) is ready to run and is not affected by D99.
**Am. 3 (2026-11-16; user after the restart: "make the codebase as concise as possible (ie, straight to the point), easier to read, also make a diagram showing the code pathways to follow the execution"; recorded before any model code changed).**
- **Concise, as decided here:** one implementation of each thing (what five functions repeat is written once and called five times); a function reads top to bottom as the steps it takes; a comment says what the line is for and names its decision (`D74`), and the history of how it came to be stays in this log, not in the code; no option that nothing calls. "Remove nothing" (D99) still holds for what the code can DO: every form, mode, reading and comparison. It does not hold for repeated text.
- **The diagram:** one page, `docs/nimiwae_code_map.html`, kept with the code and published as a private artifact: the pathways of a training run, a rescoring, a comparison and a bundle mode, each as the chain of functions it goes through (module and function names, so a path can be followed in the editor). It is redrawn at each step of the restructuring; the first version comes with the first module set.
**Am. 4 (2026-11-16; decisions taken while building, and where the build stands).**
- **The reference reproduces itself:** two takes of `nimiwae_golden.py` (35 models with their gradients, 30 rescorings, 4 ruler rescorings, 7 comparisons; 246 files) are identical bit for bit. The comparisons are run on copies of the run folders cut to the instances every run scored (untrained models leave some trees without a size, and a comparison refuses an arm under 99.5 % of the reference's instances).
- **How the package replaces the old files (decided; supersedes "entry points that import from it" of am. 1 for the two library files).** `nimiwae56.py` and `nimiwae70.py` are libraries, not commands. The package is written fresh beside them and checked against them; when it is complete they move, unchanged, to `legacy70/` together with the old scorer, where the one-off diagnostic scripts of past decisions keep importing them (two lines of path set-up each). The commands (`nimiwae70_cv.py`, `nimiwae70_verify.py`, `nimiwae_jax/equivalence.py`, the bundle's other scripts) keep their names and call the package. Options rejected: the two libraries as translating shims over the package (every old tensor and parameter name would need a live alias, which is the opposite of concise); porting every one-off script (they exist to reproduce past decisions, on the code of their time).
- **Therefore not in the package** (they stay runnable in `legacy70/nimiwae56.py`, their only user): process noise (D56), the context prior (D57) and the `struct` growth form. No command of the bundle or of the cross-validation can reach them.
- **Two things that are NOT kept bit for bit, with the reason (the rule of D99 asks for it):**
  1. *Initial values.* The old constructor builds the statics modules twice (the D56 class builds them, the D70 class replaces them) and so draws random numbers it then discards. The package builds each module once: the same distributions, other seeded values. Reproducing the old values would need throw-away modules in the new constructor. The reference therefore compares models with the SAME parameters (the reference's, loaded through the rename table), not from the same seed.
  2. *Gradients.* With the same parameters and the same noise, every output of the joint is identical bit for bit in all 35 reference models, and the gradients agree to 5e-7 relative (float32 round-off): the package computes shared terms once (the breast-height gate was computed three times), so autograd sums a parameter's contributions in another order. Consequence: a training run from identical parameters separates from the old code's at round-off level and then drifts, as two JAX runs of the old code already do (D96 am. 3). Trainings are compared within tolerance, never bit for bit.
- **Built and checked so far** (checks kept as `tests/nimiwae_port_tensors.py`, `tests/nimiwae_port_model.py`):
  - `nimiwae/constants.py`, `rules.py`, `records.py`, `tensors.py`, `calibration.py`: frame rows -> tensors. Identical to the old build, tensor by tensor, on 11 rule sets x (frame rows, size benchmark, end benchmark) x (with, without constants); vocabularies and row indices too.
  - `nimiwae/growth.py` (the 21 forms as modules behind one method), `nimiwae/model.py` (encoder, prior, decoder, likelihood): identical joint outputs on all 35 reference models.
  - `nimiwae/legacy.py`: the old names of tensors, joint outputs and parameters -> the package's.
- **Next:** the age grid and the products (imputation, lineage draws, stand totals), the benchmarks, scoring and readings, the comparisons on one core, the trainer, the command line, the JAX port, the verifier, the bundle script; then the switch (`legacy70/`), the code map, a new bundle.
**Am. 5 (2026-11-16; where the package ends, decided while reading the command-line script).**
- **The package covers the adopted setup and everything decided on it: D91 onward.** That is: training with the JAX trainer, the benchmarks and scoring, the rescorings (`--rescore91`, `--rescore93`), the comparisons D91 to D98, every growth form, the products. **What was decided before D91 runs on the code it was decided with:** the comparisons of D74, D76, D82, D86, D90 (`--compare`, `--d76-base`, `--compare82 / 86 / 90`, `--compare-e1`), the rescorings of those runs (`--rescore`, `--rescore-g1`, `--rescore-grid`, `--rescore-e1`), `--summary`, and training with the PyTorch trainer (`--backend torch`, which those decisions used and which alone has `--layers / --width`, `--censor mar` and `--extend`). The command (`nimiwae70_cv.py`) hands such a call to `legacy70/nimiwae70_cv.py` unchanged, and the bundle ships `legacy70/`. Every mode stays runnable under the same command line; none is rewritten without a reference to hold it to (the reference covers D91 onward). Option rejected: porting the closed comparisons too (about 350 dense lines that read old run folders I cannot regenerate here to check them).
- **The verifier.** Its 170 checks are written against the old internals. For now the gate is: the old verifier on the old code, plus the package held identical to the old code on the machine's own frame (the port checks under `tests/`). Together they carry every check over to the package. Rewriting the verifier against the package's names is a step of its own, after the switch, a group of checks at a time; until then the package must not change behaviour without the legacy code changing with it. Recorded as owed.
- **Built and checked since am. 4:** `posterior.py` (age grid, imputation, lineage draws, the one-draw-set products, stand totals, predictions), `benchmarks.py`: identical on six models (`tests/nimiwae_port_posterior.py`). `scoring.py`, `readings.py`, `age_scoring.py`, `folds.py`: the port check on 16 runs is in progress (`tests/nimiwae_port_scoring.py`; no difference so far). `compare.py`: the seven comparisons on one core give the reference's seven files, identical.
- **Next:** the command line (run, rescore, compare, hand-over to legacy), the JAX port (model, trainer, weight transfer, equivalence), the practice copies (D93), the bundle script; then the switch, the code map, a new bundle; then the verifier.
**Am. 6 (2026-11-16; the switch).**
- **The command now runs the package.** `nimiwae70_cv.py` is seven lines that call `nimiwae/cli.py`. The command of before is `nimiwae70_cv_legacy.py` (the same file, renamed; the four diagnostic scripts and the old scorer that imported it import it under that name). A call with an option decided before D91, or `--backend torch`, is handed to it unchanged (checked: `--summary` reaches it).
- **Interim layout (supersedes the `legacy70/` folder of am. 4 until the trainer and the verifier are in the package):** `nimiwae56.py`, `nimiwae70.py`, `nimiwae70_score.py` and `nimiwae_jax/` stay where they are, because training still runs on them: `cli.run` calls the JAX trainer of before D99, which builds its own tensors with the old code, and scores what it hands back with the package (the trained model goes through the rename table). Checkpoints are saved under the old parameter names, as before; `scoring.load_model` reads both.
- **Checks at the switch:** the scoring port check, 95 parts on 16 runs, identical; the package's models against the reference, 35 files, outputs identical, gradients within 1e-5; the seven comparisons, identical files. The reference retaken through the new command (30 rescorings, 4 ruler rescorings, 7 comparisons): 246 files, identical. The two gate checks on the real frame: tensors identical (80 plots, 11 rule sets); the 35 models' outputs identical, largest gradient difference 8e-7 relative.
- **A run through the new command** (one short epoch, JAX, on the 900-plot stub; `cft`, `cfd`, `hir`): the 21 files it writes (curve, scores, age rows, end rows, checkpoints, coupling, miss rate) are identical bit for bit to the old command's. One slip found by it and fixed: rebuilding the trained model for scoring drew initial values from PyTorch's random stream and so shifted the curve's draws; the stream is now restored (`cli.package_model`).
- **The bundle** ships `nimiwae/`, the old command and the port checks, and each bundle run is gated on two of them after the verifier (tensors on 80 plots of the machine's frame, the 35 models). Its modes are not yet restructured (step 6 of D99).
- **The code map:** `docs/nimiwae_code_map.html`, three paths (a run; what a score goes through; rescoring and comparing) as chains of `module.function`, and the module table; published as a private artifact.
**Am. 7 (2026-11-16; training moves into the package).**
- **`nimiwae/jax/`** holds the Flax model (`model.py`, `growth.py`, `layers.py`, `flow.py`), the trainer (`train.py`), the weight transfer (`weights.py`) and the equivalence test (`equivalence.py`); `nimiwae/training.py` holds the practice copies (D93) and the resume rules. The Flax model mirrors the PyTorch model module for module and name for name, so the weight transfer is one generic walk over the names (it was a hand-kept table of about 60 lines per growth form family), and which parameters take the DReG gradient is decided by their path (`jax.model.is_proposal`), not by two hand-built subtrees.
- **`cli.run` trains with it.** The trained model is the package's own, checkpoints are saved under the package's parameter names (`scoring.load_model` reads both), and a training state carries `format: d99`; a state without it is refused with the instruction of am. 1 (finish that run with the bundle it was started with).
- **Checks.**
  - PyTorch = JAX (`tests/nimiwae_equivalence.py`, real frame): 39 configurations pass (37 model configurations, the predictive score with the disturbance latent and with the plot level). Log weights agree to 3e-7, gradients to 2e-5 relative (bar 5e-3).
  - New trainer = old trainer (`tests/nimiwae_port_training.py`; one process, the same rows, seed and starting weights, one short epoch of 6 steps; `cft`, `cfd`, `hir`, `flex`): the loss agrees to 1e-7 or exactly, every trained weight within 4e-4 relative. The attention key biases are held to an absolute difference (7e-5 at most): they do not affect the output, so their gradient is round-off, which Adam turns into steps of the learning rate.
  - Resumed = straight in one process (`tests/nimiwae_resume.py`; `cft`, `hir`): every trained tensor identical (175 of 175, 180 of 180), straight = straight too.
  - Through the command on the stub (`cft`, `hir`): train, score, save, then `--rescore91` of the saved model: exit 0, no traceback.
  - Not comparable any more: a run from a seed against the old code's run from that seed (other initial values, am. 4).
- **The optimizer check** of the old equivalence test compared optax with the PyTorch optimizer; the package has no PyTorch trainer, so that check stays in `nimiwae_jax/equivalence.py` with the code it tests.
- **The bundle** runs the package's equivalence test before a JAX run.
- **A bundle from this code** (`FIA/nimiwae_r8/nimiwae70_gpu_d99.tar`, md5 975b3dda03d184cf9fb9a3c26ce89c0f, commit 947e0a9; NOT yet run on the GPU): its 52 code files equal the repository; its own `POST=d98` on the stub runs passes the gates (old verifier 169 of 169 on the stub frame, tensors identical, the 35 models' outputs identical, self-test) and writes rows, readings and `d98_compare.json` identical to what the code of before D99 wrote for the same three runs; `PROBE=d98` (dry run) issues the same two commands as the D98 bundle. The D98 bundle (md5 b0427740...) stays the one registered for the D98 run: a run from this bundle starts from other initial values (am. 4).
- **Still on the code of before D99:** the verifier (owed, am. 5), the modes decided before D91 (by decision, am. 5), and the bundle's small scripts (`nimiwae70_layer.py`, `nimiwae70_gatepull.py`, `nimiwae70_d85test.py`, `nimiwae70_flowcheck.py`, `nimiwae90_check.py`), which read the old model; `nimiwae56.py`, `nimiwae70.py`, `nimiwae70_score.py` and `nimiwae_jax/` stay for them. **Owed:** the verifier against the package; the bundle script's modes from one table (with a dry-run reference); the products script (`nimiwae70_layer.py`) on `posterior.grid_products`; then the old libraries move to `legacy70/`.

## D98 — A prior over trees: population rate, constrained tree effect, population-level disturbance response; and the same for the cell (user, 2026-11-15: "The issue for A is that it is still loose, since the two rates can just be adjusted to reach the next measurement size. The proper way of doing it is fitting a prior over the trees (conditioned on species, species group, EPA L3). The influence of a disturbance is characterized as a change on the tree's rates (multplicative), not conditioned on the tree itself, but on the same coarse conditions (plus CCLCD). The remaining is a tree-speicific random-effect (addative, constrained)."; on five weaknesses found in it: "ok address all. also extend the design to cft"; recorded before any code; not built until the user says so)
**Why.** D97 am. 7: a ceiling is not identified by these records; what carries is one rate per tree, and a free rate per tree is still loose. Measured before registering, outside the model (`nimiwae98_prior.py` with a selftest; `nimiwae_r8/out_d98/prior.json`; training rows; every predictor fitted on one half of the plots and read on the other):
- **A prior over trees helps.** An earlier diameter (5.2 years back) from the later records, 202,120 trees, mean |log error|: the tree's own later rate 0.0798; a prior from the conditions alone 0.0881; prior and tree effect (three quarters of the weight on the tree's own rate) 0.0743; with a population-level step and factor for what the subplot recorded, by crown class, 0.0712 (trees first recorded below 5 in: 0.1829, 0.1905, 0.1681, 0.1623). The form in the open is 11 % better than the free rate.
- **Where the variation of rates sits:** between species x L3 cells 26.5 %, between trees within a cell 58.8 %, within a tree 14.6 %. A tree's mean rate is 0.18 to 1.94 times its cell's (10th to 90th percentile), sd 0.107 in / yr at a mean of 0.150; 10.5 % of trees grow below 0.02 in / yr.
- **What the conditions explain (boosted, other plots; DIA / HT):** species, group, L3: 26 / 19 %; with crown class 35 / 21 %; with the stand inputs the model already has (origin, site index and class, physiography, slope, canopy cover) 37 / 23 %; with the subplot's basal area and density 44 / 26 %. The last step does not help the prediction of an earlier size (0.0712 with and without), so basal area and density stay out.
- **Without any recorded event rates fall:** by 0.029 in / yr from one interval to the next on average (20 % over 5.7 years).
- **A release is a step and a factor:** the extra rate after neighbours were cut is 0.029, 0.036, 0.049, 0.087 in / yr in the quartiles of the tree's earlier rate (factors 2.63, 1.44, 1.30, 1.24): about +0.023 in / yr and x 1.17. It shows mostly in the interval after the event.
- **Crown class** is recorded at every tree's first measured record and equals the previous visit's in 71 % of visits (19 % worse, 10 % better).
- **Height:** 15 % of trees get shorter between records. An earlier height: no growth 0.190, the tree's own height rate 0.168, the species' height-diameter curve through the tree's later height 0.146 (0.121 at the true earlier diameter). The species curves explain 83 % of the variance of log height on other plots.
**The form `hir` (a rate per tree from a prior).** Nothing of the growth path comes from the decoder's per-visit state any more, only the size at the first slot.
- **Conditions c** (what the prior reads; nothing of the tree's own records but its crown class): the prior token (species, species group, EPA L3, forest type, stand origin, site index and class, physiography, slope and aspect, climate normals, soil), the stand's mean canopy cover, and the tree's crown class at its first visible record.
- **Diameter rate before any event:** population rate b(c) > 0 plus the tree effect s(c) u, u standard normal a priori (a latent with a posterior from the tree's records), floored at 0. The spread s(c) is learned and capped at 0.7 b(c) (the data's sd over mean, 0.107 / 0.150).
- **Slowdown:** the rate is multiplied by exp(-lambda(c) x years since the lineage's first slot), lambda between 0 and 0.1 per year.
- **A recorded event** (the D96 event features of the interval, as exposure; no latent trigger: D96 showed it collapses to the records) acts from the visit that records it: it adds a step a and multiplies by a factor m, both linear in the exposure and given by the conditions and the tree's most recent visible crown class before that visit, not by the tree: |a| at most 0.3 in / yr, m between 1/3 and 3. The response fades at a rate phi(c) between 0 and 0.3 per year; responses to several events add after fading, they do not compound.
- **Trees differ in how strongly they respond, by a population amount:** each tree's responses are scaled by exp(sigma(c) v), v standard normal a priori, sigma at most 0.3. Inducing a disturbance on a tree is setting its exposure; the outcome then varies between trees as the population does.
- **Height has no rate:** log HT = alpha(c) + beta(species) log DIA + s_h w, beta positive, w a standard normal tree effect, s_h at most 0.35. Height follows the diameter path.
- So a tree has, beyond its starting size, three constrained numbers: its rate effect, its response strength, its height offset. The size is the integral of the rate (Simpson's rule per interval, as in the cell forms).
**The form `hic` (the cell with the same prior: the extension to `cft`).** A hidden state of 8 numbers starts at x0(c), relaxes toward a target h(c) at rates f(c), all from the conditions; the population rate is a positive read-out of the state; the tree's rate is that plus the same capped tree effect. A recorded event shifts the target by an amount given by the conditions, the crown class and the exposure, scaled by the tree's response strength and fading as above; the relaxation supplies the delay the data show. There is no separate slowdown: the path from x0(c) to h(c) is the population's curve. Height as in `hir`.
**Runs.** Fold 0, JAX, 60 epochs, the rules of `d92_cft`, K 32.
**Bars.** No harm against `d92_cft` on the D91 ruler for both arms (95th percentile of arm - control at most +0.002 Brier on E1, E2, E3, +1 % size, +0.05 yr G1). An arm that meets them is the form D94 and D93 go on with; both: the lower size error (paired; `hir`, the simpler, if the interval includes 0). An arm that misses only the size bar is the user's decision with its cost stated.
**Reported:** against `d92_cr`, `d95_crp`, `d96_crd` and the D97 arms that exist; size error by years back; the population rate, the slowdown, the fade, the step and factor by event kind and crown class against the measurements above; the share of trees whose tree-effect spread, response spread or height spread sits at its cap (a cap that binds for most trees is working against the model); the tree effects' posterior spread against their prior; for `hic` the relaxation rates.
**Before the build:** the bare `hir` path is run on real trees (`nimiwae98_prior.py`, section `form`: done, above); what cannot be tested in the open (the latents, the cell) is checked on stubs as before.
**Am. 1 (2026-11-15, built on the user's "build it"; no bar changed).**
- **As built.** Frame rule `hier` (set by the CV for `--growth hir | hic`) builds the event features. The conditions are a layer on the prior token, the stand's mean canopy cover (and whether there is one) and the crown class at the first visible record; the crown class used for an event is the most recent visible one before the visit that records it, else the first visible. Three tree effects per tree (rate, response strength, height offset) are latents with a standard normal prior and a Gaussian posterior from the encoder's tree state; the age grid draws them once. `hir`: rate = exp(-lambda x years) x max(0, rho x max(0, 1 + sum of faded (factor - 1)) + sum of faded steps), rho = b (1 + share x u) floored at 0; the event a visit records enters the sums after that visit's interval. `hic`: 8 states, relaxation at most 2 per year; within an interval the target is the conditions' target plus the faded shifts at the interval's middle; rate = max(0, read-out of the state + tree effect). Height = exp(alpha + beta log DIA + spread x w). The size is integrated by Simpson's rule per interval. Inducing a disturbance on a tree is changing its row of the event features.
- **Two bounds added in the build** (the registration said "beta positive" and gave no range for the curve): the height curve's intercept is kept within 0.5 to 4.5 (1.6 to 90 ft at 1 in) and its slope within 0 to 1.5, because with free values the height overflowed under extreme weights; and the summed response factor is floored at 0, because several strong negative factors could otherwise make a larger tree effect lower the rate.
- **Checks.** PyTorch = JAX in 40 configurations (both forms). Verifier 170 of 170: every cap holds with the weights pushed far away and nothing responds where nothing is recorded; the growth path changes with the decoder's state at the first slot only; the event a visit records moves only the later slots; the population's parts are identical when the tree's sizes, crown ratio, damage and record summaries are changed, and change with its crown class and species; the height equals the curve at the diameter; a larger rate effect never lowers the path; with the decoder held fixed the log mean weight does not depend on the posterior of the tree effects (within 0.02 nats); the `hir` path of one tree and draw equals the same computation in plain arithmetic (1e-4); the rule adds only the event features to the tensors; the age grid keeps one draw set. The comparison rule on constructed rows, 6 cases.
- **Stub (900 plots, 2 epochs, CPU; mechanics only, no reading of the bars):** both arms and the control train, rescore (with the prior readings) and compare end to end; resumed equals straight inside one process (179 of 179 and 181 of 181 tensors). No spread is at its cap. After two epochs `hir` gives a population rate of 0.19 in / yr slowing by 2.8 % a year, a factor of 1.1 to 1.3 for cutting and neighbours cut, and a lower rate after fire; `hic` goes from 0.22 to 0.15 in / yr along its relaxation. On the stub both are below the stub control on size (-17 % and -10 %): two epochs on 900 plots, not a finding.
- **Bundle:** `PROBE=d98` (`D98_ARMS`, default `hir hic`; `D98_BASE`), `POST=d98` (the control and the arms trained so far rescored, `out/d98_compare.json`). D94's base: D98's `winner`, else D97's, D96's, D95's.
**Am. 2 (2026-11-15; found while checking the bundle; no bar changed, nothing in the model changed).**
- **A verifier check was too narrow.** The bundle's verifier failed 1 check of 169 on the stub frame: "D93 practice copies ... hidden existence 0 at dropped FALSE labels" expected as many hidden FALSE labels as the size benchmark has FALSE truths. The frame never gives a FALSE label before a microplot move to a tree first recorded at or after it (D65 item 2, `e1_mask`), so the copies cannot hide one there; the stub's 120 plots hold 3 such slots (Georgia, 1997 / 1999), the real frame's 120 (Alabama) none, which is why it passed there. The check now counts the labels the originals carry and prints how many benchmark FALSE truths lie before a move. The practice copies were right; only the expectation changed. Stub frame 169 of 169, real frame 170 of 170.
- **What this shows about E1 (reported, not changed).** `bench_sizes` gives the truth "does not exist" at every clean pre-debut slot, before a move too. On fold 0's held plots that is 353 of the 1,041 FALSE truths (6,868 E1 instances in all). For 324 of them the same lineage also has a FALSE truth at or after the move, so the tree was below 1 in after the move and therefore before it: the truth holds. For 29 (21 debuts at the move visit, 8 later without a clean slot in between) nothing establishes it: 0.4 % of E1's instances, the same instances for every arm. An arm that grows a tree back differently can differ on them; with losses of at most 1 each they can move a difference of means by at most 29 / 6,868 = 0.004, and in practice far less. E1 is left as registered; whether to drop those 29 from the ruler is the user's call (it would apply to every arm and to the D95 / D96 comparisons as well).

**D98 measured (2026-11-17; `PROBE=d98`, `POST=d98` with the D98 bundle: fold 0, epoch 60, all held plots, 3 scoring seeds, 273,970 instances, paired plot bootstrap against `d92_cft`; `nimiwae_r8/out_d98/d98_compare.json`, read through the watcher). No winner: both arms miss the bars on E1, E2 and size. `d92_cft` stays; D94's base is unchanged.**
| Arm - control (5th to 95th percentile) | `hir` | `hic` | bar |
|---|---|---|---|
| E1 Brier (control 0.0452) | +0.0191 (+0.0167 to +0.0218) | +0.0134 (+0.0112 to +0.0156) | +0.002 |
| E2 Brier (0.0817) | +0.0058 (+0.0055 to +0.0061) | +0.0087 (+0.0084 to +0.0091) | +0.002 |
| E3 Brier (0.0230) | +0.0006 (+0.0004 to +0.0009) | +0.0007 (+0.0005 to +0.0010) | +0.002 |
| size error (0.1272) | 0.2077, +63 % (+59 to +68) | 0.1962, +54 % (+50 to +59) | +1 % |
| G1 yr (8.427) | +0.002 (0.000 to +0.005) | 0.000 (-0.001 to +0.002) | +0.05 |

- **Size by years back to the first visible record** (control -> `hir` / `hic`): below 6 yr 0.088 -> 0.162 / 0.155; 6 to 11 yr 0.119 -> 0.203 / 0.192; 11 to 16 yr 0.180 -> 0.272 / 0.252; 16 yr and more 0.233 -> 0.283 / 0.273. The loss is largest where the tree's own records are nearest.
- **The 29 unestablished FALSE truths (am. 2) cannot change this:** they can move an E1 difference by at most 0.004, and the lower ends are +0.0167 and +0.0112.
- **The arms' training did not hold.** The control's loss falls at every epoch (-1.92 at 60) and its bound on the held-aside plots rises to +2.09. `hir`: loss lowest at epoch 23 (-0.01), then up to +0.37; held-aside bound highest at epoch 26 (+0.20), -0.11 at 60; effective sample size 6.0 at epoch 12, 2.3 at 60. `hic`: loss lowest at epoch 29 (-0.09), +0.09 at 60; bound highest at epoch 30 (+0.27), -1.16 at 60. The size error does not move after the first checkpoint (`hir` 0.208 at epoch 12, 0.215 at 60; `hic` 0.206, 0.199), while the control's goes from 0.139 to 0.129. Both arms end about 2 nats per tree below the control.
- **What the priors learned** (20,000 trees, 100 draws): `hir` a rate of 0.137 in / yr (0.049 to 0.321, 10th to 90th percentile), slowing by 0.3 % a year; `hic` 0.121 at the start and 0.118 at its target. The spread of a tree's response strength is at its cap (0.3) for 99.9 % and 99.5 % of trees; the rate's spread at its cap for 14 % and 17 %. A tree's records narrow its rate effect to a posterior sd of 0.56 (`hir`) and 0.55 (`hic`) of the prior's 1. Cutting on the subplot: `hir` a factor of 0.95 to 1.31 by crown class, `hic` 1.25 to 1.41.
- **Reading.** The bars are missed by a wide margin and the verdict stands. It is not a clean reading of the form: in the open the same form predicted an earlier diameter 11 % better than the tree's own rate (0.0712 against 0.0798), and in the model it is 54 to 63 % worse than `cft` with a bound that gets worse from epoch 24 to 30 on. Why the fit degrades is not established. What is on the table: the response-strength spread pinned at its cap; the proposal not following the three tree effects (the effective sample size falls as training goes on); and the path being fixed by the tree effects alone, so that the measurement noise has to carry every misfit.

**D98 am. 3 (2026-11-17; user: "find out why the bound turns at epoch 24"; nothing trained, nothing changed in the model).** Read from the runs' own checkpoints (epochs 12 to 60 of `d98_hir`, `d98_hic` and `d92_cft`, copied to `nimiwae_r8/out_d98/`) with `nimiwae98_turn.py` (selftest; tried on the stub checkpoints first): one fixed sample of trees (the first 40 plots of the run's held-aside curve sample, 1,805 trees; the fit sample, 1,878 trees, reads the same), the bound with 32 and with 512 draws, its parts, and the scale of the latent. Logs and numbers: `out_d98/turn_*.log`, `turn.json`, `turn_scale.json`.
- **The proposal falls behind; the model changes far less.** `hir`, held-aside, epochs 24 / 36 / 48 / 60: bound with 32 draws +0.41 / +0.16 / -0.15 / +0.06; with 512 draws +0.60 / +0.51 / +0.37 / +0.52; the gap 0.18 / 0.35 / 0.52 / 0.46; effective draws of 32: 6.9 / 3.9 / 3.8 / 3.7. `hic`: 32 draws +0.40 / +0.44 / +0.02 / -0.50; 512 draws +0.59 / +0.64 / +0.43 / +0.16; gap 0.18 / 0.20 / 0.41 / 0.66. The control's gap is 0.09 to 0.12 at every checkpoint and its effective draws rise from 8.6 to 10.2.
- **What the draws do.** The fit to the records of the average draw: `hir` -17.6 / -47.9 / -105.1 / -44.5, of the draws the weights keep +5.30 / +5.15 / +4.90 / +4.91. Draws the records all but rule out: 3.4 % / 8.0 % / 12.5 % / 5.8 % (control 1.0 %). The log diameter at the first slot: sd over the draws 0.19 / 0.35 / 0.51 / 0.35 (`hic` 0.17 / 0.21 / 0.35 / 0.46), under the weights 0.055 to 0.061; control 0.10 to 0.09 over the draws, 0.037 to 0.034 under the weights.
- **Not the tree effects.** Their proposal does not move: rate sd 0.75 against 0.67 under the weights at every checkpoint, the term log p(u) - log q(u) between -0.98 and -1.13. The response-strength spread is at its cap for 99 to 100 % of trees from epoch 12 on, so it is not what turns. Under the weights the rate effect and the first diameter are tied (median correlation -0.57 to -0.46; beyond 0.5 for about half the trees) at every checkpoint, the first as the last: a standing cost, not the turn.
- **The cause: the latent's scale runs away in the dimensions that carry the first diameter.** In both arms two of z's 16 dimensions carry the first diameter's drawn spread (dimension 4: 42 to 50 % in `hir`, 36 to 39 % in `hic`; dimension 6: 6 to 16 %). In those dimensions:
  - the prior's log variance is at its hard limit (3, an sd of 4.48), where the clamp passes no gradient: dimension 4 for 52 % of trees at epoch 12, 74 % at 24, 100 % from 36 on; dimension 6 for 0 % at 24 and 98 % at 36 (`hic`: 79 % of both at 36, 100 % at 48);
  - the prior's mean then grows without bound: `hir` dimension 4 12.7 / 52.6 / 214 / 558 / 994 at epochs 12 to 60, dimension 6 4.2 / 28.9 / 160 / 444 / 756; `hic` 11.3 / 34.7 / 88.9 / 242 / 532 and 5.6 / 25.4 / 82.3 / 246 / 535. The proposal's mean follows within 1;
  - the flow acts on [-5, 5] and is the identity outside: dimension 4 is outside for 96 % of the draws at epoch 12 and 100 % from 24 on, dimension 6 for 100 % from 24 on; by epoch 60 half of all of `hir`'s flowed draws are outside (control: 9 %). There the proposal is a plain Gaussian, and its sd grows: dimension 4 1.35 / 1.46 / 2.17 / 3.95 / 7.39 (7.39 is the proposal's own hard limit), dimension 6 1.40 / 2.55 / 3.91 / 4.45 / 7.39.
- **Why at epoch 24 to 30.** The first of the two dimensions is at the limit and outside the box from epoch 12; between 24 and 36 the second reaches the limit and the proposal's sd in both starts to grow. From there the first diameter's draws spread, the effective draws halve, the bound with 32 draws falls, and the model answers by widening its diameter noise (`hir` 0.051 at epoch 20 to 0.063 at 60; `hic` 0.0485 at 24 to 0.055; control 0.048 falling to 0.024). In time these coincide; that the second dimension's limit is the trigger is not separately shown.
- **The control shows the start of the same thing, slower:** one dimension's mean drifts out of the box (3.1 / 6.2 / 8.4 / 10.1 / 12.5; 97 % outside at epoch 60) and a dimension that carries 28 % of the first diameter has its prior at the limit for 15 % of trees. In `cft` the later sizes also come from the decoder's per-visit state; in `hir` / `hic` everything after the first slot hangs on the first diameter and the tree effects, so the same drift costs them more.
- **What this means for D98's reading.** The verdict stands as measured. But the arms ran with a proposal that had lost the flow in the first diameter's main dimension from epoch 12 at the latest, so no checkpoint of theirs is a clean reading of the form. What makes the mean run once the variance is stuck is not established. Whether D95 to D97's arms ran into the same is not known: their checkpoints are not here.
- **Not decided.** What to change (limits that pass a gradient; the flow in the prior's own coordinates; a fixed scale for the prior over z) is a new decision with its own bars.

## D97 — Chapman-Richards with one ceiling per tree; a disturbance changes the rate only (user, 2026-11-15: "I am thinking this is still too loose if the ceiling change not just the rate. I think a better design, at least for cr, is to have one ceiling per tree (prior on species, random effect for tree), and only the rate changes due to disturbance. otherwise there it would be too loose of a model if both rate an ceiling change."; recorded before any code; not built until the user says so)
**Why.** In `crp` / `cre` / `crd` the "ceiling" is the size where the regime began plus an excess. It is re-anchored at the tree's current size at every change, so each event gives the model two fresh numbers per dimension (rate and excess), and no tree's ceiling is tied to its species. D95 measured: one regime for life +21 % on size, a change at recorded events +4.4 %; `crd` at its checkpoint +2.5 % against `d92_cr`.
**The form.** Per tree, for DIA and for HT, one absolute ceiling for life: log A = m + s r, where m (the mean) and s (the spread, positive) come from the tree's static inputs and r is a tree effect, standard normal a priori, one per dimension: a latent of the importance-weighted model with its own Gaussian posterior from the encoder's tree state. The shape stays per species. The rate (log k per dimension) comes from the decoder's state at the tree's first slot. Every interval is a Chapman-Richards step toward A; where the tree is at or above A the step is toward its size plus 0.001 as now, and the share of such steps is reported.
**What may change, and when.** Only the rate. Two arms:
- **`cra`**: nothing changes: one ceiling and one rate for life. The cost of the form.
- **`crk`**: the D96 trigger: in an interval with severity g above 0 the log rate moves by the share g toward that visit's proposal, after the predicted split of the interval; the ceiling never moves. g, its prior (recorded event features, background -2.14 fixed), its posterior and its effect on the die, cut, damage and broken-top logits are D96's, unchanged. With g = 0 everywhere `crk` is `cra`.
**Choices where the user's sentence left room (the user's to overrule).** (1) The tree effect is a proper random effect (a latent with a prior and a learned spread), not a free number from the decoder: over the 15 to 40 years a tree is observed growth is close to linear and a tree's own ceiling is weakly identified, so the prior has to carry it. (2) The mean m reads the species and the site inputs the prior token already holds (site index, site class, physiography, soil, ecoregion, forest type), nothing from the tree's records; the spread s reads the species alone. Height potential is what site index measures; with species only, site would have to go into the tree effect. (3) The cell forms are not part of this: the cell has no ceiling.
**Am. 1 (user, 2026-11-15, before any code: "prior on non- individual tree specific (eg, species, climate, soil, crown cover, ..etc)").** Choice (2) is replaced by the user's rule: the ceiling's prior, mean and spread alike, reads everything that is not specific to the individual tree and nothing that is. That is the prior token the model already has (species, species group, ecoregion, forest type, stand origin, site index and class, physiography, slope and aspect, the climate normals, soil) plus the stand's crown cover, which is recorded per visit: its mean over the lineage's visits with a canopy record (and whether any has one). Not read: the tree's sizes, crown, damage, fates or anything else from its own records; those reach the ceiling only through the tree effect's posterior.
**Am. 2 (user, 2026-11-15, before any code: "the curvature itself could be chaotic that cft can help shape it better than cr. so is there a way to make cft work in a ceiling way?"; on the two ways offered: "both, register them and build").** Two more forms with the same ceiling (one per tree for life, am. 1's prior, the tree effect) and the same rule that a disturbance never moves it:
- **The cell with a ceiling: `cfa` (nothing changes) and `cfk` (D96's trigger).** The time-true cell as in `cfp` / `cfd` (a starting state, a target and a relaxation rate from the first slot; in `cfk` target and relaxation move by the share g after the split). Its integrated growth R over an interval is scaled by the room left to the ceiling: size_next = A - (A - size) exp(-R / A). Far below the ceiling this is the cell unchanged; the size never passes A; two half intervals give what one gives. The curvature below the ceiling is the cell's and free per tree.
- **A learned curve per species: `csa` (nothing changes) and `csk` (D96's trigger).** Chapman-Richards in state form is: relative size u = size / A, a clock position v = u^(1/p), the clock advances v_next = 1 - (1 - v) exp(-k dt), size = A v^p. The power v^p is replaced by a monotone curve S from [0, 1] onto [0, 1] learned per species and dimension (a rational-quadratic spline with 8 bins, a common shape plus a species offset, starting at the identity; unit slope at both ends): u = S(v). The tree has its ceiling, its position on the curve and its clock rate k (from the first slot's decoder state); in `csk` the log rate moves by the share g after the split. The curvature is the species', not the tree's.
- **Controls and bars:** `csa` / `csk` and `cra` / `crk` against `d92_cr`, `cfa` / `cfk` against `d92_cft`; the accuracy bars and (for the three arms with the trigger) the handle bar as above.
- **Order on the GPU:** the three arms with the trigger first (`csk`, `crk`, `cfk`), then the three without. **What follows:** among the arms that meet their bars, an arm with the trigger before one without; among those the lowest size error on the ruler (their paired differences reported); against a D96 arm that also meets its bars, the lower size error, the D97 arm if the paired interval includes 0.
**Am. 3 (2026-11-15, built; no bar changed).**
- **The ceiling as built.** log A = m + s r per dimension, clipped to [-2, 7]; m and s from a linear layer on the prior token and two crown-cover inputs (the mean of the stand's canopy cover over the lineage's visits that have one, and whether any has), s through a softplus; start: 30 in and 100 ft with spread 0.31. The tree effect r has its own noise (two numbers per tree) and a Gaussian posterior from the encoder's tree state, starting at the prior; the exact age grid draws it once. `decode(z, B, g=..., r=...)`: without r the ceilings are the prior's means.
- **The forms as built.** `cra` / `crk`: a Chapman-Richards step toward A with the species shape; the log rate from the first slot (start 0.01 per year). `csa` / `csk`: the same step with the power replaced by a rational-quadratic spline of [0, 1] onto itself, 8 bins, a common shape plus a species offset, both starting at the identity (where the form is Chapman-Richards with shape 1). `cfa` / `cfk`: the cell of `cfp` / `cfd`; size_next = size + (A - size)(1 - exp(-R / A)), applied to each part of a split interval. In the three forms with the trigger the split and g work as in D96, and g moves the log rate (`crk`, `csk`) or the target and relaxation (`cfk`) only. A tree at or above its ceiling steps toward its size + 0.001.
- **Checks.** PyTorch = JAX in 38 configurations (the six forms). Verifier (fixtures 143 of 143): a path that starts below its ceiling never passes it, with or without disturbance; with g = 0 the form with the trigger is the one without, bit for bit; the decoder's state moves the path only through the first slot or where g > 0; the ceiling is unchanged when the tree's sizes, crown, damage and record summaries change, and changes with the species and with the crown cover; E_q[p(r) / q(r)] = 1 with the decoder held fixed (within 0.04 nats at 20,000 draws); the species curve at the identity equals Chapman-Richards with shape 1 (3e-6); the cell under a ceiling of 1,000 is `cfp` to 0.2 %; two half intervals give one interval for the species curve and the saturating cell; the age grid keeps one draw set. The comparison rule on constructed rows, 7 cases.
- **Readings added:** the prior ceilings and spreads; the tree effect's posterior sd (prior 1) and the sd across trees of its posterior mean; the share of slots at the ceiling; for the most frequent species the prior and posterior median ceilings against the 99th percentile of the recorded sizes.
- **Bundle:** `PROBE=d97` (`D97_ARMS`, default `csk crk cfk csa cra cfa`: the three with the trigger first; `D97_BASE`), `POST=d97` (rescoring and comparison of the arms trained so far; controls `d92_cr` and `d92_cft`; `out/d97_compare.json`). D94's base: D97's `winner` (which is D96's winner when that is clearly better on size), else D96's, else D95's.
- **Stub (900 plots, 2 epochs, CPU; mechanics only):** the six arms train, rescore (ceiling and handle readings) and compare end to end; resumed equals straight inside one process for `csk` and `cfk` (187 of 187 and 191 of 191 tensors); the full verifier on the real frame passes 166 of 166.
**Am. 4 (2026-11-15, review on the user's "double check the code"; no code changed, the bundle stands; a design weakness found that needs the user's decision before the arms run).** The changed code (PyTorch and JAX: the ceiling, the tree effect's sampling, densities and DReG density, the three steps, the age grid) was read line by line against the registration and is what was registered; the two backends agree (38 configurations). What the registration itself does not secure:
- **Nothing anchors the ceiling.** Its mean is a learned function of the non-tree inputs, and the only evidence about it is how growth slows near it. The cell has its own free growth rate, so for `cfa` / `cfk` any finite ceiling only costs fit, and the likelihood pushes it away. The stub shows it after two epochs: the prior ceiling's median went from 100 ft to 358 ft (`cfk`) and 463 ft (`cfa`), and from 30 in to 41 and 47 in, while the Chapman-Richards and species-curve arms stayed at 31 to 33 in and 91 to 94 ft. A cell under a far ceiling is `cfp` / `cfd` again (verified: 0.2 % apart under a ceiling of 1,000). For Chapman-Richards and the species curve a larger ceiling with a slower clock gives nearly the same early curve, so a slower drift is possible there too.
- **The spread of the tree effect is free as well** (stub after two epochs: 0.31 to 0.42 for DIA in the Chapman-Richards arms, 0.55 to 0.64 in the cell arms). A large spread makes the ceiling a free number per tree at little prior cost. This is the door D96's prior weights went through.
- **A tree at or above its ceiling sends no gradient to the ceiling** (the step is toward its size + 0.001 by a hard maximum); the ceiling then moves only through the draws of the tree effect that put it above the tree. Noted; `at_ceiling_share` reports how many slots are in that state.
- **Proposed, not built:** anchor the ceiling in the data and bound what is learned: per species and dimension a reference size from the training rows (the 99th percentile of the recorded sizes; species with few trees pooled by species group); log A = log reference + a learned adjustment from the non-tree inputs bounded to a fixed range + the tree effect with a bounded spread. The reference rule and the two bounds are the user's to set.
**Am. 5 (user, 2026-11-15, on am. 4's proposal: "yes, register it and build it"; recorded before the code).** The ceiling is anchored in the data and what is learned about it is bounded. It replaces am. 3's ceiling; the forms, the trigger and the bars are unchanged.
- **Reference size.** Per species and dimension, the 99th percentile of the sizes recorded for the species in the fitting rows (DIA in, HT ft; records with a measured size). A species with fewer than 200 such records takes its species group's, a group with fewer than 200 the value over all species. Computed once when a run's vocabulary is made, from the fitting rows only, and stored in it (frame rule `ceil`, on for the D97 forms).
- **Ceiling.** log A = log reference + adjustment + spread x tree effect. The adjustment is learned from the non-tree inputs (am. 1) and bounded: the ceiling's mean lies between 0.75 and 2 times the reference; it starts at the reference. The spread is learned from the same inputs and bounded at 0.3 in log (it starts at 0.15), so at two standard deviations a tree's ceiling is within a factor 1.8 of its species-and-site level. The tree effect is standard normal a priori as before; a tree whose records need a ceiling further out pays for it in the prior.
- **Why these numbers.** The 99th percentile of what was recorded is below the potential of the largest trees and above nearly every tree, so the potential should sit at or somewhat above it: hence a range that reaches down a quarter and up to double. 0.3 is the spread the form started with (0.31). They are judgment calls (the user left them to the proposal).
- **Reported in addition:** per species the reference, the adjustment and the posterior ceiling; the share of trees whose adjustment sits within 2 % of either bound and whose spread sits within 0.01 of its bound (a bound that binds for most trees is working against the model and should be looked at); `at_ceiling_share` as before.
**Am. 6 (2026-11-15, am. 5 built; no bar changed).**
- **As built.** `nimiwae56.ceil_reference` (the 99th percentile of the measured sizes per species from the fitting rows; under 200 records: the species group's; under 200 there: all species) runs once when a vocabulary is made with the frame rule `ceil` (set by the CV whenever the growth form has a ceiling) and is stored in it; every tree carries its log reference (`B['cref']`). A vocabulary with the rule but without the sizes is refused. log A = cref + log 0.75 + (log 2 - log 0.75) sigmoid(.) + 0.3 sigmoid(.) x tree effect; the first starts at the reference (a ratio of 1), the spread at 0.15. The clip on log A is gone (the bounds replace it).
- **Checks.** PyTorch = JAX in 38 configurations. Verifier: with the weights pushed far away the ceiling's mean stays within 0.75 to 2 times the reference and the spread within 0.3; it starts at the reference; a doubled reference doubles the ceiling; the reference rule on a constructed table (own, group, all; separately for DIA and HT); on the real frame the rule adds only the reference tensor, and the references are sizes a tree can have. The earlier D97 checks hold with the anchor (the far-ceiling nesting now through a far reference).
- **Stub (900 plots, 2 epochs; mechanics only):** 45 of 173 species have their own reference in the fitting rows (94 % of trees); references around 20 in and 106 ft. The cell arms, whose ceilings ran to 358 and 463 ft before, sit at 1.4 to 1.5 times the height reference and 1.15 to 1.23 times the diameter reference (about 145 ft, 25 in); the Chapman-Richards and species-curve arms at 0.97 to 1.06. No tree is at a bound after two epochs. All six arms train, rescore (with the anchor readings) and compare end to end; resumed equals straight inside one process (`csk`, 187 of 187 tensors).
- **What to read on the real runs:** `at_upper_bound` of the adjustment. The cell arms are heading for it; if most trees end at 2 times the reference, the cell is still asking for no ceiling and the bound is what holds it.
**Am. 7 (2026-11-15, on the user's "csa is not doing well at all", "cra seems even worse", "I am wondering if there is a design flaw"): there is one, and it is am. 5's anchor. Found outside the model (`nimiwae97_formfit.py`, with a selftest; `nimiwae_r8/out_d97/formfit.json`).**
- **On the GPU (checkpoints, one seed):** `csa` ended at size 0.1641 and E1 0.0501 (the control `d92_cr`: 0.1298, 0.0433; `d95_crp`: 0.1571, 0.0400), and its size error did not move from epoch 12 on (0.1618 to 0.1641) while its loss fell. `cra` at epoch 12: size 0.2047, E1 0.0534.
- **The test.** 3,000 training trees with at least 4 measured diameters that never shrink (of 218,341). Each form, with one rate per tree, is fitted by least squares on log DIA to the records after the first and then asked for the first (a median of 4.8 years back). Mean |log error| of that prediction:
| Form | all | last DIA at least 60 % of the species' reference (32 % of trees) | far below it |
|---|---|---|---|
| no growth | 0.128 | 0.123 | 0.130 |
| a constant rate (linear), no ceiling | 0.067 | 0.051 | 0.074 |
| growth ~ size^0.5, no ceiling | 0.070 | 0.057 | 0.077 |
| exponential, no ceiling | 0.076 | 0.065 | 0.081 |
| Chapman-Richards, ceiling at 1 x the reference | 0.227 | 0.564 | 0.072 |
| ceiling at 1.5 x | 0.072 | 0.070 | 0.073 |
| ceiling at 2 x | 0.066 | 0.050 | 0.074 |
| ceiling at 3 x, 5 x | 0.067, 0.068 | 0.051, 0.052 | 0.074, 0.075 |
  Every form fits the records it is given to about 0.011 to 0.013 rms: they cannot be told apart in the fit, only in what they say about the unrecorded past.
- **The flaw.** The reference (the 99th percentile of the sizes recorded for a species) is not a ceiling. A third of the trees end within reach of it, and they are growing steadily, not levelling off. A ceiling there puts them on the bend of the curve, which says they grew much faster before: their past is predicted four times worse than by assuming no growth at all. `cra`'s size error at epoch 12 (0.205) is this number (0.227). In this region trees are cut or die long before they approach what the species can reach, so the largest recorded sizes say nothing about the limit.
- **What the data say about a ceiling.** From 2 times the reference on, the ceiling makes no difference and the form is linear growth: a ceiling is not identified by these records at all. Among the forms without one, a constant rate is the best and exponential growth the worst. So the constraint that carries is one rate per tree; the ceiling adds nothing that can be measured here. (For trees first recorded below 5 in every form is at 0.17 to 0.19: one curve per tree does not get saplings; the model's 0.13 there comes from what it knows beyond the tree's own records.)
- **Limits of the test:** per-tree least squares, not the model; diameters only; trees that lived through at least 4 visits (median first DIA 6.9 in), not the benchmark's saplings; 4.8 years back.
- **Consequence.** Am. 5's range (0.75 to 2 times the reference, starting at 1) starts every tree where the form is worst and lets it reach, at its upper bound, where the form merely equals linear growth. The D97 arms as bundled are not worth their GPU time. What replaces the anchor is the user's decision (a constant rate per tree with no ceiling, or the ceiling kept but placed at 2 to 5 times the reference).
**Runs.** Fold 0, JAX, 60 epochs, the rules of `d92_cft`, K 32.
**Bars (as D96).** Accuracy: no harm against `d92_cr` on the D91 ruler (95th percentile of arm - control at most +0.002 Brier on E1, E2, E3, +1 % size, +0.05 yr G1). Handle (for `crk`): on held intervals with no recorded event the posterior share with g above 0 at most 5 %. An arm that meets its bars is the form D94 and D93 go on with (`crk` before `cra`; against a D96 arm that also meets its bars: the lower size error, paired). An arm that meets the handle bar but not the accuracy bars is the user's decision.
**Reported:** each arm against `d92_cr`, `d92_cft`, `d95_crp`, `d95_cre`, `d96_crd`; size error by years back; the ceilings by species (median and spread, DIA and HT) against the largest recorded sizes of the species; the tree effect's posterior spread against its prior (is the ceiling learned from the tree or from the species); the share of steps at or above the ceiling; the rate and, for `crk`, how far it moves where g is above 0; D96's handle readings.

## D96 — A tree-level disturbance trigger: inferred in completion, settable to induce (user, 2026-11-14: "I want to have a handle on disturbance. ie, I want to be able to induce disturbance on the tree level (and on the subplot level, but we'll leave that to stage B). Therefore, the change must be induced by some input (inferred during completion). Ie, I want to surface the disturbance trigger."; "yes, register it as D96 with cr and cft as base"; recorded before any code)
**Why.** In `cre` / `cfe` (D95) the trigger is the event flag: recorded, never inferred; the same for every tree of the subplot; and it only permits a change, whose content comes from the decoder's general state. There is no input that says "this tree was hit", so nothing can be set to induce a disturbance on one tree. D95 so far (checkpoints, one seed): one regime for life costs 14 to 22 % on size and gains on E1; a change at recorded events recovers about three quarters of the size loss.
**The variable.** For every tree and every interval (the slots after the first) a severity g in [0, 1]: g = a clipped to [0, 1], with a latent a that has a Gaussian prior of standard deviation 1. g = 0 exactly: nothing happened to this tree in this interval. g = 1: fully affected. It is one more latent of the importance-weighted model (reparameterised; its posterior is Gaussian per interval, from the encoder's state of that slot and the tree's latent, as the process-noise encoder of the base class).
**Prior (the trigger's inputs; subplot records only, the tree itself left out, no year).** Mean of a = m0 + w . e, where e are the recorded event features of the interval: the subplot's area shares of the treatment codes (10 to 50) and of the disturbance codes other than 60 (13 shares), and the shares of the subplot's other trees recorded dead or cut by cause, below and at the tally level (the D90 neighbour fates, 10 shares). All are 0 when nothing is recorded. The weights w are non-negative and come from the tree's static token (species, region, ...): a recorded event can only raise a tree's chance of being affected, by an amount that may differ by species. **Background m0 = -2.14, fixed, not learned** (P(g > 0) = 1.61 %): measured on the training rows before any code as the share of intervals with no recorded event at all (no code but 60, no neighbour lost; 38.8 % of intervals) in which a tree with a damage record at both ends newly records damage of an abrupt agent group (insect, fire, animal, abiotic, human: 1,966 of 122,098; with any recorded event 3.3 %, with the D95 flag 5.0 %). A learned background would let the model make change cheap everywhere, which is how `crx` escaped (D92); at 1.61 % switching an unflagged interval on costs about 4 nats.
**Evidence (the tree's own records, masked like any measurement).** (i) Growth: see the effect. (ii) The damage records and the broken top the model already emits: their logits rise with g (non-negative weights), so a newly recorded damage is evidence for g and none recorded is evidence against. FIADB v9.4 3.1.120: damage agents are recorded on live tally trees (core at 5.0 in and above, core optional from 1.0 in), up to three per tree and above an agent-specific threshold; in the frame they exist from 2013 on (17.7 % of slots; 8.9 % of intervals at both ends). So this evidence is thin and never present for a dead tree. (iii) The fate of the interval: the die and cut logits rise with g (non-negative weights).
**Effect (the handle).** The growth regime moves from the one in force toward the one that visit's decoder state proposes, by the share g, after the predicted split of the interval (as `cre` / `cfe`): g = 0 keeps the regime exactly, g = 1 replaces it. Two arms, on the two forms the user named: **`crd`** (Chapman-Richards regimes: log rate and log excess of the ceiling over the size at the change) and **`cfd`** (the time-true cell: target and relaxation rate; the state carries on). By construction `crd` with g = 0 everywhere is `crp` and with g = the D95 flag is `cre` on the growth path; `cfd` likewise `cfp` and `cfe`. To induce a disturbance on a tree: set g for an interval; the fate and damage probabilities and the later path follow. The subplot level (inducing an event for every tree of a subplot) is stage B and not part of D96.
**Runs.** Fold 0, JAX, 60 epochs, the rules of `d92_cft` (subplot level, no hand-built subplot inputs), K 32.
**Accuracy bars** (the D91 ruler as D95: the fold's held plots, 3 scoring seeds, paired plot bootstrap): no harm against the free control of the same form, **`crd` against `d92_cr`, `cfd` against `d92_cft`**: 95th percentile of arm - control at most +0.002 Brier on E1, E2, E3, +1 % size, +0.05 yr G1. Reported also: both against `d92_cft`, and against `d95_cre` / `d95_cfe` and `d95_crp` / `d95_cfp`.
**Handle bar (the trigger stays a trigger).** On held-plot intervals with no recorded event at all, the posterior share with g > 0 is at most 5 % (three times the background). Above that the variable is being used as a free change and is not a disturbance handle, whatever the accuracy.
**Reported, no bar:** the posterior share with g > 0 and the mean g by event context (none; each code group; neighbours lost by cause); g on intervals where the tree newly records abrupt-agent damage against those where it does not, once with the damage records visible and once with them masked (does growth alone find it); the prior weights by species group; the split and the regime move against g; an intervention reading: for a sample of held trees, g set to 1 against 0 in the last recorded interval, the change in P(die), P(cut), P(damage) and in the next interval's DIA growth, by event context.
**What follows.** An arm that meets its accuracy bars and the handle bar becomes the form D94 and D93 go on with; if both do, the one with the lower size error on the ruler (paired; `cfd` if the interval includes 0). If an arm meets the handle bar but not the accuracy bars, the cost is the finding and whether the handle is worth it is the user's decision, not the script's. Order (my reading of the user's order, D96 being a matter of the model's form): D95 (running), D96, then D94 on the form that stands, then D93.
**Am. 1 (2026-11-14, built; no bar changed).**
- **As built.** Frame rule `trig` (`--trig 1`, required by and only read by `--growth crd | cfd`): the 23 event features per interval (`nimiwae56.evf_features`; 61 % of training intervals carry one, 39 % none). The latent a has its own noise per interval; g = clip(a, 0, 1) on every valid slot but the first. Prior mean `G_M0 + softplus(g_w(static token)) . e` with `G_M0 = -2.14` a constant of the code. Posterior: a small network on the encoder's slot state, the tree's latent without the age dimension, and e (so the exact age grid keeps one draw set). Effect on the growth path as registered (the split of the interval, then the regime moved by g); on the logits of die, cut, the nine damage groups and the broken top a non-negative weight times g. The decoder called without g means no tree is disturbed; passing g is how a disturbance is induced.
- **Checks.** PyTorch = JAX in 32 configurations (both arms, and the predictive score with the latent). Verifier 158 checks: g = 0 gives `crp` / `cfp` bit for bit and g = the D95 flag gives `cre` / `cfe`; the decoder's state at an interval moves the path only where that interval's g is above 0; g raises die, cut, damage and broken top at its slot and nothing elsewhere; paths never decrease for any g; the prior equals the background exactly where nothing is recorded and is never below it; no latent at a first slot or on padding; with the decoder's output held fixed the log mean weight does not depend on the posterior the draws come from (E_q[p(a) / q(a)] = 1: within 0.02 and 0.05 nats at 20,000 draws); the features on a constructed frame; on the real frame only the feature tensor is added and the age grid keeps one draw set. The comparison rule on constructed rows, 7 cases.
- **One test criterion changed, on measurement.** The predictive-score gradient check compared every parameter relatively. Scalar parameters whose contributions cancel have gradients near 0 (1e-4 where the largest entries are in the hundreds) and no stable relative error in float32: the check without the latent sat at 4.9e-3 against a 5e-3 bar on another seed. A parameter now also agrees when its absolute difference is below 1e-5 of the largest gradient entry. The log weights, the DReG weights and both training gradient sets were never affected and agree to 2e-5.
- **Stub (900 plots, 2 epochs, CPU; mechanics only):** both arms train, rescore with the handle readings and compare end to end. The posterior share with g > 0 follows the prior at this stage (1.6 % and 1.9 % where nothing is recorded; about 10 to 12 % under a treatment code or neighbours cut).
- **Bundle:** `PROBE=d96` (`D96_ARMS`, `D96_BASE`), `POST=d96` (controls `d92_cr` and `d92_cft`, `D96_CR` overrides the first; rescoring takes the handle readings on 20,000 held trees, `--handle-trees`), `out/d96_compare.json` with `winner` (none unless an arm meets its accuracy bars and the handle bar) and `undecided` (handle holds, accuracy bars not met: the user's call). D94's base is D96's winner if there is one, else D95's. Bundle `nimiwae70_gpu_d96.tar` (commit 3065c69; it carries the D95 modes too and replaces the D95 bundle), checked after the build: every code and data file equals the repository's; `PROBE=d96` prints the two training commands with the base's rules; the bundle's own `POST=d96` ran end to end on the stub runs; with a D96 arm as winner `PROBE=d94` and `PROBE=d93` carry `--trig 1 --growth cfd` on, with none they fall back to D95's; a D96 form trains with the D93 options (plot pooling, the predictive score) and passes the D93 ruler.
**Am. 2 (2026-11-14, review on the user's "double check the code"; no bar, no model code changed).** The changed model code (PyTorch and JAX: the latent's sampling and densities, the DReG density, the growth forms, the logit shifts, the age grid's single draw set) was read line by line against the registration and stands. Three corrections, all on the scoring side:
- **A rescoring that stops between the rows and the readings** used to count as done on the next start (only the rows file was checked), and the D96 comparison would then have had no handle readings. `--rescore91` is now done only when the readings file is there, newer than the rows and, for a D96 run, carries the handle readings; with the rows present it recomputes the readings alone. The readings file is written atomically. Runs rescored earlier are recognised as done (tested).
- **The "damage hidden" reading** hid the damage records and their mask but left the per-tree summaries of them (ever recorded, ever damaged by group) in the encoder's static inputs. They are zeroed too.
- **The regime-move reading** of `crd` now measures the rate the Chapman-Richards step uses (the clamped log rate).
- Noted, not changed: the handle readings use K = 100 draws from q with self-normalised weights and a drawn age latent (not the exact age grid); with few effective draws the posterior share leans toward q's own share. It is an average over about 100,000 intervals; if a real run lands near the 5 % bar, redo the reading with more draws before deciding.
**Am. 3 (2026-11-15, second review on the user's "double check the code once more": tests of what the first review only reasoned about; no code changed, the bundle stands).**
- **Run-to-run reproducibility: an earlier claim corrected.** Two fresh starts of the same D96 stub command differed from epoch 0 on (loss 341.229 against 341.358), which first looked like a resume fault. It is not the resume and not D96: across processes the built tensors, the initial weights and the record tables are identical (5 of 5), the first steps' log weights are identical, and then the weights after a step differ in the last digits in about one process in three to five, for `flex`, `cft` and `cfp` alike, with a single XLA thread too. Inside one process the same compiled gradient repeats exactly (40 of 40 calls, every parameter). So the difference is fixed when a process compiles or lays out its code, and training then amplifies it. D93 am. 3 recorded "two starts identical" and "resume across thread counts exact" on CPU: the inputs and constants are (that fix stands), but the trained weights are not reliably so; those comparisons were single pairs and happened to agree. On the GPU bit-identical runs were never claimed. A retrained or resumed run is the same model up to training noise, and D94's `d94_noise.json` (the same setup trained again, on the ruler) is the measure of that noise to set against any margin between arms.
- **Resume equals straight, tested where it can be: inside one process.** `crd` and `cfd`, 2 epochs straight against 1 epoch, stop, resume from the saved state: every tensor identical (182 of 182 and 185 of 185), and a second straight run identical too. The saved state carries the new parameters and the latent's noise key correctly.
- **The current code scores earlier runs exactly as the code of their time did.** `d92_cft`, `d92_cr`, `d95_cre`, `d95_cfe` (stubs): the stored rows against a fresh scoring, 7,229 of 7,229 losses identical in each. `POST=d95` therefore compares arms and base on the same scoring although the base's rows are older.
- **Continuity in g** (600 real stub trees, perturbed weights, half the intervals disturbed). `crd`: the path at g = 1e-6 differs from g = 0 by 1e-6 (relative) and at g = 1 - 1e-6 from g = 1 by 1e-6: continuous at both ends. `cfd`: continuous at g = 1, but at g just above 0 the DIA path steps by up to 3.4e-4 (HT 2.0e-4): with any g above 0 the interval is integrated in two parts at the split, with g = 0 in one, and Simpson's rule gives slightly different growth while the state is still relaxing (bounded by a sixth of the second part times the difference of the rates at the state and at the target). `cfe` has the same step against `cfp` at a flagged interval. It is far below the measurement noise of a diameter and cannot pay for the 4 nats a switched interval costs; noted, not changed (changing the quadrature would unnest `cfd` from the trained `cfp` / `cfe`). The gradient with respect to g is finite, nonzero on every disturbed interval and exactly 0 at first slots and padding.
**Measured (2026-11-15, `POST=d96`: all held plots, 3 scoring seeds; `nimiwae_r8/out_d96/d96_compare.json`). No winner: both arms meet the handle bar and miss the accuracy bars. And the handle bar did not catch what happened: g became a subplot flag, not a tree-level trigger.**
| Arm (control) | E1 | E2 | E3 | size | harmed |
|---|---|---|---|---|---|
| `crd` (`d92_cr`) | -0.0026 (-0.0044 to -0.0009) | +0.0004 (+0.0002 to +0.0006) | +0.0002 (-0.0001 to +0.0004) | +2.8 % (+1.0 to +4.8) | size |
| `cfd` (`d92_cft`) | +0.0032 (+0.0018 to +0.0046) | +0.0006 (+0.0004 to +0.0007) | +0.0005 (+0.0003 to +0.0008) | +10.5 % (+8.5 to +12.4) | E1, size |
- **`crd`:** the first constrained form with a gain that excludes 0 (E1 -0.0026 against its control); size +2.8 %, level with `cre` (+0.4 % against it) and `cfe` (-0.4 %). **`cfd`:** worse than `cfe` by 5.0 % on size and 0.0028 on E1, although it contains `cfe`; the cell with a carried state learns the trigger worse within 60 epochs (the user's doubt about its slow start was right about the outcome).
- **The handle bar is met** (posterior share with g > 0 where nothing is recorded: 1.67 % and 1.66 %; background 1.62 %).
- **What g became** (20,000 held trees, posterior shares; `crd`, `cfd` alike): where the subplot records anything at all, g is on almost surely and fully: 99.5 % under a treatment code, 98.2 % under a disturbance code, 94.7 to 99.1 % where any neighbour was lost, with mean g 0.92 to 0.99 and 94 % of the on-draws at g = 1. Over all intervals g is on in 59.6 %. **The posterior equals the prior in every context to the third digit** (0.9946 against 0.9947, 0.9818 against 0.9820, ...): the tree's own records do not move it. Newly recorded abrupt damage: g on in 85.5 % against 61.9 % elsewhere, and the same with the damage records hidden (86.2 % against 61.9 %), so that difference is the prior's too.
- **Reading.** The prior's weights were free to grow, and the model made "disturbed" the rule wherever any event feature is above 0 (61 % of intervals, more than D95's flag at 39 %). That is again change made cheap, through a door the bar did not guard: the bar only watched the intervals with no record. As trained, g does not say which trees of a subplot were affected, so it is not the tree-level handle D96 set out to get. Setting g for one tree still works mechanically (g = 1 against 0 in the last recorded interval: P(cut) 2.6 to 3.8 %, P(die) 8.5 to 8.8 %, the next interval's DIA growth +9 % in `crd`), but the fate effects are small.
- **Consequence for D97:** its three arms with the trigger use this mechanism unchanged and would be expected to do the same. The three arms without the trigger are not affected. A limit on how far a recorded event can raise the prior (so that the tree's records have to decide) would be a new rule and needs the user's decision before those arms run.
- The `growth` block of this comparison was read at N(0, 1) latents (D95 am. 2) and is redone by a rerun of `POST=d96` with the corrected code.

## D95 — Growth forms whose constraint cannot be escaped (user, 2026-11-14: "forget about D94 and D93 for now. We have to resolve this first. use cft as the base, lets run those constrained arms, then D94 on the winner, then D93 on the winner of D94"; recorded before any code)
**Why.** D92 did not test a rigid form: `crx` re-set its rate in every interval and no arm used its split (D92, measured; am. 12). The user's question stands: does a form that constrains a lineage between and before its records cost accuracy, or help?
**Base and control: `d92_cft`** (subplot level, no hand-built subplot inputs; growth = this visit's rate times the elapsed years). It is the reference of every bar. `cr`, `cft`, `cfc` and `pool` are controls, never candidates.
**An event** (the frame rule `evt`, from records only, no year): the interval ending at a visit is flagged when the subplot carries a treatment code or a disturbance code other than 60 there, or when at least 4 of its other trees alive at the previous visit have a recorded outcome and at least 25 % of them are recorded dead or cut. Measured on the training rows: a code on 31.0 % of intervals, the neighbour rule on 25.6 %, either on 38.8 %. A tree's first slot has no interval and no flag. (Any neighbour recorded dead or cut would flag 53.9 %, 61.2 % with codes: too wide to be a constraint.)
**Four candidate arms (fold 0, JAX, 60 epochs, the base's frame rules):**
- **`crp`: Chapman-Richards, one regime per tree.** Rate and ceiling (the initial size + exp(e)) from the decoder's state at the first slot, shape per species; every interval is a step of the same curve. Nothing changes during the tree's life.
- **`cfp`: the time-true cell, one regime per tree.** Initial state, target and relaxation rate from the decoder's state at the first slot; the growth rate moves from the initial state's to the target's along one relaxation, and the size is its integral. Nothing changes during the tree's life.
- **`cre` and `cfe`: the same, with a new regime only at an event.** At a flagged interval the parameters are taken afresh from that visit's decoder state (for `cre` the ceiling is the size at the change plus exp(e); for `cfe` the target and the rate; the cell's state carries on), after a split of the interval predicted from that state: the old regime before it, the new after it and until the next event. At an unflagged interval nothing can change, by construction: there is no parameter the model could move.
**Bars** (the D91 ruler: the fold's held plots, 3 scoring seeds, paired plot bootstrap, instance rows): **no harm against `d92_cft`**: 95th percentile of arm - base at most +0.002 Brier on E1, E2, E3, +1 % size, +0.05 yr G1. A gain is not required: the constraint is the aim, and the question is what it costs.
**The winner.** Walk `crp`, `cfp`, `cre`, `cfe` (strictly persistent first, Chapman-Richards before the cell); the first arm with no harm is the incumbent; a later arm with no harm replaces it only if it beats it (5th percentile of the gain above 0 on E1 or size). If no arm is without harm, the base `d92_cft` stays and the cost of each constraint is the finding.
**Reported:** each arm's differences on every measure with intervals; size error by years back; the share of flagged intervals; in `cre` / `cfe` the split's distribution at flagged intervals and, where a disturbance or treatment is dated in the data (never an input), the split against the recorded year's position; how far the regime moves at an event.
**Then:** D94 on the winner, D93 on what D94 accepts (the user's order).
**Am. 1 (2026-11-14, built; no bar changed).**
- **The flag** is the frame rule `evt` (`nimiwae56.evt_flags`, `--evt 1`), a per-slot 0 / 1 tensor that only `cre` / `cfe` read; it is not a model input. On the 900-plot stub frame 39.9 % of intervals are flagged (registered on all training rows: 38.8 %).
- **The forms as built** (`--growth crp | cfp | cre | cfe`, PyTorch and JAX). The regime's parameters are read from the decoder's state at the tree's first slot. `crp`: log rate and log excess of the ceiling over the size where the regime began, shape per species; each interval is one Chapman-Richards step. `cfp`: initial state, target and relaxation rate; growth is the Simpson integral of the rate along the relaxation. `cre` / `cfe`: at a flagged interval the old regime runs over the split share of the interval, then the parameters are replaced by that visit's (in `cre` the ceiling restarts from the size at the change; in `cfe` the cell's state carries on) and the new regime runs over the rest and every later interval until the next flag. The decoder is not causal, so the first slot's state reads the whole lineage: that is intended (a completion model), the constraint is on the path's form.
- **Guards.** `--growth cre / cfe` without `--evt 1`, and `--evt 1` with any other growth, stop at once (the JAX path would otherwise have filled the flag with zeros and trained `crp` / `cfp` under another name). The bundle refuses a base that is not a JAX flow run with the subplot level.
- **Checks.** PyTorch = JAX in 29 configurations (the four forms included). Verifier 152 of 152: perturbing the decoder state moves the path only through the first slot (`crp`, `cfp`) or through the first and the flagged slots (`cre`, `cfe`), never through an unflagged slot; with no flag `cre` = `crp` and `cfe` = `cfp` on the same weights; the flag on a constructed frame; paths never decrease and do not read z0. The winner rule on constructed rows, 8 cases (equal arms: the first of the walk; a harmed arm names its own bar; a later arm replaces only on a gain; all harmed: the base stays; a missing arm is skipped).
- **Stub (900 plots, 2 epochs, CPU; mechanics only, no reading of the bars):** the four arms train, rescore and compare end to end; an event-form run also passes the D93 ruler and trains with the D93 options (plot pooling and the predictive score read the flag on the practice copies).
- **Reported in addition** (cell forms): the relaxation rate per decade and the DIA growth rate at the initial state and at the target, so a `cfp` that has reduced itself to a constant rate (as `cft` did) is visible.
- **A stub observation to watch on the real runs, not a finding:** after 2 epochs both event forms put the split at 1.00 (the old regime covers the whole flagged interval; forcing the split to 1 reproduces the model exactly, forcing it to 0 changes the flagged intervals only, so the mechanism does what it says). With the split at 1, an event in a tree's last interval changes nothing, and `cre` / `cfe` differ from `crp` / `cfp` only in the intervals after an event. `split_at_events` and `regime_move_at_events` in the comparison show which it is at epoch 60.
- **Bundle:** `PROBE=d95` (arms one at a time; `D95_ARMS`, `D95_BASE`), `POST=d95` (the base and the arms on the D91 ruler, then `out/d95_compare.json`). D94's base is now `winner` of that file (else what D92's script adopted, else `d91_pool`), and D93 follows D94 as before. Bundle `nimiwae70_gpu_d95.tar` (commit 52b2e8c), checked after the build: every code and data file equals the repository's; `PROBE=d95` prints the four training commands with the base's rules; the bundle's own `POST=d95` ran end to end on the stub runs (pre-checks, five rescorings, the comparison); with an event form as winner, `PROBE=d94` and `PROBE=d93` carry `--evt 1 --growth cre` on.
**Measured (2026-11-15, `POST=d95`: all held plots, 3 scoring seeds, 273,970 instances; `nimiwae_r8/out_d95/d95_compare.json`). Winner: the base `d92_cft` stays; no arm is without harm, and none gains on E1.** Arm - base, with the 5th to 95th percentile:
| Arm | E1 | E2 | E3 | size | harmed |
|---|---|---|---|---|---|
| `crp` | -0.0008 (-0.0026 to +0.0011) | +0.0011 (+0.0009 to +0.0013) | +0.0002 (0.0000 to +0.0005) | +21.1 % (+18.1 to +24.2) | size |
| `cfp` | +0.0017 (+0.0003 to +0.0032) | +0.0005 (+0.0003 to +0.0007) | +0.0003 (+0.0001 to +0.0005) | +13.8 % (+11.2 to +16.6) | E1, size |
| `cre` | -0.0004 (-0.0020 to +0.0011) | +0.0007 (+0.0005 to +0.0009) | +0.0009 (+0.0007 to +0.0011) | +4.4 % (+2.6 to +6.3) | size |
| `cfe` | +0.0005 (-0.0010 to +0.0017) | +0.0004 (+0.0002 to +0.0006) | +0.0007 (+0.0005 to +0.0010) | +5.2 % (+3.3 to +7.2) | size |
- **The cost of the constraint:** one regime for life costs 14 to 21 % on size; a change at recorded events costs 4 to 5 %. G1 is unchanged everywhere (within +0.003 yr).
- **The E1 gains seen at the training checkpoints (one seed: -0.001 to -0.003) are not there** on all held plots and three seeds: every interval includes 0, and `cfp` is worse. I had read them as a trade (better existence, worse size); that reading is withdrawn.
- **Where the size loss sits (`crp`, error by years back to the first visible record, base then arm):** 0.088 / 0.125 within 6 years, 0.119 / 0.146 at 6 to 11, 0.180 / 0.197 at 11 to 16, 0.233 / 0.235 beyond 16. The loss is in the near back-predictions; far back the base is no better. `cre`: 0.088 / 0.096, 0.119 / 0.125, 0.180 / 0.181, 0.233 / 0.232.
- **The growth readings in this comparison are withdrawn** (am. 2): rates, ceilings, splits and regime moves were read at latents the model does not use.
**Am. 2 (2026-11-15): the growth readings were taken at the wrong latents; they are withdrawn and redone, the verdicts stand.** The D92 and D95 readings ("latents from the prior") drew z from N(0, 1). The model's prior is p(z | statics), learned, and far from that: on the trained D90 model the prior mean per dimension runs from -1.4 to +7.1 (one dimension: mean 7.0, sd 4.1; two more: means 2.3 and 3.6 with sd 0.6 to 0.7), and the posterior draws agree with that prior, not with N(0, 1). Standard normal draws are several standard deviations away from any latent a tree has, so the decoder was read where it is never used. What gave it away: the D95 comparison showed `crp` and `cre` with the DIA ceiling excess at exactly its lower clamp (0.0067 in) and the rate at its upper clamp for every quantile, a model without diameter growth, while its held-out bound is only 0.28 nats per tree below the base's and its size error 21 % above: not a flat path.
- **Withdrawn until recomputed** (all were interpretive readings, none a bar): D92: the splits collapsed to 0 and ignore the recorded year; `crx` moves its log rate by a median of 5.1 in every interval; `cft` relaxes about 75 per decade and so reduces to rate times elapsed years; trained `cfc` differs by 97 % between one step and two half steps. D95: the rates, ceilings, relaxation, splits at events and regime moves. D95's stub observation (the split at 1.00 after 2 epochs) was read the same way and is withdrawn too.
- **Not affected:** every bar and verdict (D91, D92, D95: instance losses under the posterior); the D96 handle readings (posterior draws through the joint; only its `growth` block used the old draws, redone likewise); the D93 ruler.
- **What rested on the withdrawn readings.** D92 am. 12 and this decision's "Why" cite "`crx` re-set its rate in every interval and no arm used its split" as measured; D96 gives "which is how `crx` escaped" as the reason for a fixed background. Those statements are unverified now. What stands without them: `cr`, `cft`, `cfc` take new parameters at every visit by construction (the user's objection is about the form, not a reading), `crx` could change its regime at any interval by construction, and a learned background would allow the same.
- **Fix:** `nimiwae70_score.prior_z` draws from p(z | statics); both reading functions use it; a rescoring file records what its readings were drawn from, a file without that mark counts as not done (its rows are kept, only the readings are redone), and the comparisons print `withdrawn` for readings without it. Rerunning `POST=d92`, `POST=d95` (and `POST=d96` for its controls) redoes the readings and rewrites the comparison files; the verdicts cannot change, the rows are not touched.

## D94 — More importance draws in training: K = 100 against 32 (user, 2026-11-14: "do you think we should increase IWAE's k from 32 to something like 100?"; "after POST of the current runs, we can have a k=100 run of the selected method, before using the accepted k for D93"; recorded before any code or run)
- **Measured first (the adopted PyTorch model on 1,778 held trees, a reading):** the bound is 0.92 nats per tree at K = 32, 0.99 at 100, 1.01 at 320, 1.03 at 1000; about a quarter of the draws are effective at every K. So K = 32 leaves about 0.06 nats against 100, of the order of what the D92 laws add; training time grows with K (about 3 times).
- **Run (fold 0, JAX, 60 epochs), after `POST=d92`:** the setup D92 adopts (else `d91_pool`), unchanged except K = 100, into `out/d94_k100`. Reference: the adopted run itself (K = 32).
- **Bars, on the D93 ruler** (the fold's held plots and the VAL plots, 3 scoring seeds, paired plot bootstrap): no harm as D91; gain: 5th percentile of the gain above 0 on E1 or size. **K = 100 is accepted if it passes;** otherwise K stays 32. The held-out bound and the sharpness are reported.
- **Then D93** runs at the accepted K, on the accepted run as its base and reference (`d94_k100` if K = 100 is accepted).
- Scoring (K = 100) and the products (K = 2000) do not change.

**D94 amendment 1 (2026-11-14; user: "how about 32*3 instead of 100, so that we can compare it apple to apple (number of draws) against a 180 epoch run with k=32"; before any code or run): two arms of equal compute.**
- **`k96`:** K = 96, 60 epochs. **`e180`:** K = 32, 180 epochs (checkpoints 60, 120, 180). Both trained from scratch on the adopted setup, so each uses three times the reference's draws (60 x 96 = 180 x 32). This replaces the K = 100 run. Reference: the adopted run (K = 32, 60 epochs).
- **Bars (the D93 ruler), each arm at its last epoch against the reference:** no harm as D91; gain: 5th percentile of the gain above 0 on E1 or size.
- **What D93 then uses:** the setting of the arm that passes. If both pass, `e180` unless `k96` beats it (5th percentile above 0 on E1 or size): on a tie more epochs are preferred, since they need no more memory and their checkpoints show where the gain comes. If neither passes: K = 32, 60 epochs. D93's base and reference is then that run.
- **Reported:** `e180` at epoch 60 against the reference: the same setup trained twice with the same backend (a retraining-noise reading, with the longer run's longer warm-up as the only difference); the held-out bound of both arms; sharpness.
- **Not built:** continuing the adopted run from epoch 60 to 180 would save a third of `e180`'s time, but the JAX trainer has no extension path and its exactness could not be tested here; `e180` starts from scratch, like `k96`.

## D93 — Train for the dominant completion task, pool at plot level, and a sharper ruler (user, 2026-11-14: "The modifications so far have been basically splitting hairs rather than noticeable improvements. Take a good look at the model so far and suggest improvements for data completion sake"; "yes, register 1, 2 and 3 and build them"; recorded before any code)
**What a look at the adopted PyTorch model (`d90_nbfate`, fold 0, epoch 60) showed.** Exploratory readings from scratch scripts on its saved instance rows and on 450 held plots; they motivate this decision and are not bar numbers.
- **What is completed.** Of all slots: 52 % recorded; 20.5 % after a recorded death or cut; **18.3 % before the debut of a tree first seen at the subplot level** (P(exists) between 0.1 and 0.9 on 31 % of them); 4.8 % before debut with a FALSE label; 2.5 % after an unknown end (unsure on 58 %). The work since D90 mostly served the 2.5 %.
- **Calibration and skill.** P(exists) is calibrated in every decile on E1 and E2. Brier skill over the base rate: E3 0.91, E1 0.63, E2 0.52 (0.24 where no neighbour is gone and no fire is coded: individual mortality). What is left is resolution, which a growth form cannot add (D92: `cr` against `pool`, 1.7 % on size).
- **Size error grows with the distance back:** 0.083 / 0.144 / 0.225 / 0.260 at under 6 / 6-11 / 11-16 / over 16 yr before the first visible record (the tree's own later growth extrapolated: 0.172 / 0.259 / 0.334 / 0.332).
- **A check from the sampling design.** Microplot trees are a random sample (1 / 12.46 of the area) of what subplot-level trees were as saplings; in the sample there are 11.94 subplot-level debuts per microplot lineage that reaches the subplot level (design: 11.46). The model's mean P(exists at 1 in) on subplot-level trees 0-6.5 / 6.5-12 / 12-18 / over 18 yr before their debut, 0.945 / 0.789 / 0.476 / 0.243, lies within what the microplot lineages show at the same distance before reaching 5 in (0.98 / 0.72-0.85 / 0.33-0.64 / 0.14-0.71; the ranges are slots whose existence is unknown).
- **Supervision is thin by design:** 500 microplot lineages reach the subplot level against 5,972 subplot-level debuts; E1 is scored on 6,868 instances.
- **Age:** MAE 8.4 yr, bias -20 yr above 80 yr. Other bored site trees of the same plot predict a tree's age worse than the model (12.6 yr): no lever found.

**1. A predictive term (`--pred 1`).** Microplot lineages of the fitting plots that the size benchmark would use (`bench_sizes`, the production evidence: no interval) become practice copies: their records before the first one at the subplot level are hidden, as for a tree first seen there. The objective gains the log predictive likelihood of what was hidden, log p(full evidence | visible evidence) = log p(full) - log p(visible), each an importance-weighted estimate on the same draws from the proposal given the visible evidence. The conditioning (prior, age prior, covariates, subplot level) is the copy's; only the evidence differs.
- **Weight:** each practice lineage stands for 11.46 unobserved sapling histories (the area of the subplot outside the microplot over the microplot's), so the term's weight per practice lineage is 11.46 times an ordinary tree's: with means over a batch of each kind, lambda = 11.46 Nc / N.
- **Gradients:** to the generative parameters only; the encoder keeps its DReG gradient from the ordinary batch. Copies add nothing to the ordinary bound (their trees are already in it). 64 practice lineages per step, drawn with the run's generator (resumable).
- **Held plots never supply practice copies** (they come from the fitting rows only), so the benchmarks stay out of sample.
**2. Plot-level pooling (`--plotpool 1`, needs `--pool 1`).** Beside its own subplot's records, each tree slot reads the records of the plot's OTHER subplots at that visit (up to 128; more: evenly spaced), embedded with a flag "same species as this tree", mean-pooled, and given to the subplot level's transformer with their count. A tree's own records are on its own subplot, so nothing of its own is read, for a benchmark copy either. Why: one subplot holds one microplot, so the sapling evidence a tree can read is a tree or two; the plot's four microplots sample the same stand.
**3. The ruler.**
- **Labelled benchmarks (size, E1, E2, E3) on the fold's held plots and on the VAL plots,** 3 scoring seeds, paired plot bootstrap. VAL plots were never fitted; they served earlier design choices (D55-D70), the same for every arm of a paired comparison. TEST stays untouched.
- **The design check, reported:** per distance before the debut, the model's mean P(exists) on subplot-level trees against the range the microplot lineages allow, and the count ratio.
- **Sharpness, reported:** the mean of p (1 - p) over the pre-debut slots of subplot-level trees (for a calibrated forecast this is its Brier score, on every such slot, with no label needed), and the width of the size interval there, with paired bootstraps against the reference.
- `--rescore93` applies the ruler to any finished run (D91 and D92 runs included).

**Runs (fold 0, JAX, 60 epochs), on the setup adopted when they start (the D92 verdict, else `d91_pool`), read from that run's own record:** arms `pp` (2), `pred` (1), `pp_pred` (both); reference: the adopted run.
**Bars** (the ruler above): no harm as D91 (95th percentile of arm - reference at most +0.002 Brier on E1, E2, E3, +1 % size, +0.05 yr G1 from the checkpoint's age rows); gain: 5th percentile of the gain above 0 on E1 or size. **Adoption:** walk `pp`, `pred`, `pp_pred`; the first that passes is the incumbent; a later passing arm replaces it only if it beats it (5th percentile above 0 on E1 or size). The design check and the sharpness are readings this time: an arm that passes while its P(exists) leaves the microplot range where the reference's does not is flagged for the user and not adopted by the script.

**D93 amendment 11 (2026-12-06; MEASURED in part: `d93_pd101`, the predictive score as built with D101's switch, held at seed 0. Read through the watcher at 00:31; its second seed is training, and `out/d107_d93_pd101_compare.json` decides).**
- **Rule 1 (am. 8):** `held`. The monitor bound rises to the end: 2.005 at epoch 60, its largest value (the base 2.089; `d93_pred` −2.45). `out/d93_remedy_apart_compare.json`: `d93_pd101` → `train_seed_1`; `d93_pnw` → `not_adopted` (not finite at epoch 7), as am. 10 said.
- **On the D93 ruler, one seed, against `d92_cft`** (`out/d93_remedy_compare.json`; a reading: D107 decides with two trainings a side):

| measure | base | `d93_pd101` | difference (5th to 95th percentile) |
|---|---|---|---|
| E1 | 0.0451 | 0.0359 | −0.0092 (−0.0106 to −0.0079), −20.4 % |
| size | 0.1273 | 0.1228 | −3.5 % (−4.6 to −2.4 %) |
| E2 | 0.0823 | 0.0829 | +0.0005 (+0.0004 to +0.0007) |
| E3 | 0.0240 | 0.0247 | +0.0007 (+0.0005 to +0.0009) |
| G1 | 8.427 | 8.427 | −0.0004 (−0.0029 to +0.0012) |

  No harm at the bars (0.002 Brier, 1 % size, 0.05 yr); gains on E1 and size; reported: sharpness −15.0 %, width −11.1 %. On held plots only: E1 −18.1 %, size −3.6 %. The bound at K 100 is 1.916 against the base's 2.004: the term buys the score with 0.09 nats of the bound. E1 by checkpoint (the run's own scores, 12 to 60): 0.0390, 0.0368, 0.0368, 0.0364, 0.0356; the base 0.0493, 0.0461, 0.0448, 0.0441, 0.0427. Against what two trainings differ by (am. 5: E1 0.0009, size about 6 %): the E1 difference is ten times the spread; the size difference is inside it.
- **The latent's place** (`out/d93_pd101_turn.json`, checkpoints 12 to 60): the largest |prior mean| over the 16 dimensions goes from 0.47 to 0.86 (`d93_pred`: 44.8 to 659; the base: 3.1 to 12.5), and no dimension has more than 0.006 % of its draws outside the flow's box (the base has one dimension with 97 % outside at 60). With D101 the place holds, also against the base's own slow drift.
- **The diagnosis on it** (`out/d93_remedy_diag_turn.json`): the bound's gradient stays at 5 to 8 (the base's size; `d93_pred` 45 to 218 from epoch 24). The score on the copies it trains on rises to 0.86 while the score on held copies stays near 0.5 (0.38 at 12, 0.50 at 60): part of what the term learns does not carry, and what carries is enough for the table above.
- **What it says.** Am. 8's reading stands: the training with the term came apart because the latent's place ran away, and with the place held the term does what it was built for. Am. 10 stays as it is: cutting the gradient through the draws' weights was not the remedy. D101's cost on size on the base (+3.8 %, D101, one seed) does not show beside the term.
- **Not decided here:** one training against one. `d93_pd101_s1` trains (epoch 13 at 00:31); then D107's rule on `d93_pd101` + `d93_pd101_s1` against `d92_cft` + `d93_s1`. D109's `d109_pred` (the term on the fixed prior) is read beside it.

**D93 amendment 10 (2026-12-05; MEASURED in part: `d93_pnw` came apart in its first epochs. Read from the run's own log and curve through the watcher at 21:31; the rule's file `out/d93_remedy_apart_compare.json` and `d93_pd101` are still to come).**
- **What the run shows** (seed 0, the full frame, 923,166 trees; beside the score as built, `d93_pred`, and the base):

| epoch | 1 | 2 | 3 | 4 | 5 | 6 | 7 on |
|---|---|---|---|---|---|---|---|
| loss, `d93_pnw` | 259.21 | 5.05 | 4.58 | 5.58 | 6.55 | 6.23 | not finite |
| loss, `d93_pred` | 259.17 | 3.83 | 1.79 | 0.61 | 0.07 | −0.25 | −0.46 and falling |
| effective draws, `d93_pnw` | 1.97 | 1.82 | 1.44 | 1.49 | 1.52 | 1.62 | not finite |
| effective draws, `d93_pred` | 1.92 | 2.65 | 3.84 | 3.58 | 4.12 | 5.36 | 5.39 |

  Monitor bound at epochs 2, 4, 6: `d93_pnw` −3.66, −3.86, −4.48, not finite from 8; `d93_pred` −2.34, −0.04, +0.60; `d92_cft` −1.96, +0.36, +0.92.
- **The switch acted on the machine:** the loss of the first epoch differs from `d93_pred`'s (259.2051 against 259.1657; same seed, same data), and the gate PyTorch = JAX passed at the arm's start (the training began).
- **How it ended:** the scoring at the first checkpoint (epoch 12) stopped on the model's values that are not finite (`RuntimeError: invalid multinomial distribution`, as `d93_pp_pred` at 48); the queue recorded the step as failed and went on to `d93_pd101`. No checkpoint with finite values is saved: the latent's place by checkpoint cannot be read for this arm.
- **By rule 1 of am. 8** (a loss not finite at any epoch): the training came apart at seed 0: **`not_adopted`, no second training.** The queue's later steps do this by themselves (`d93_pnw_s1`: nothing to train; `d107_pnw`: no comparison); the rule's own file says it when `d93_remedy` has run.
- **What it says of the diagnosis.** H1 in the form am. 8 tested (the gradient through the draws' weights moves the latent's place) is not the cause: with that path cut the training fails within 7 epochs, where the score as built held for about 40. The path through the predictions alone is what cannot be trained as it stands; the weights' part, the larger and noisier one at a step, was holding it back. Not shown: why (the two parts were seen to point against each other on the small frame, cosine about −0.9, am. 7; what the predictions' part does to the decoder's weights on the latent in the first epochs is not read: no checkpoint).
- **Said plainly on the build:** the trial on the small frame could not show this (two epochs of 59 steps; the full frame makes 1,803 steps an epoch, and the loss stops falling in the third epoch).
- **For the next bundle:** a first training that came apart leaves its queue step failed, and a later start of the queue would train it again for one epoch before the same stop. The step should ask the rule first, as the second-seed step does.

**D93 amendment 9 (2026-12-05; the remedy's two arms of am. 8 are built and checked; nothing has trained).**
- **The switch:** `--prednw 1` (needs `--pred 1`): the predictive score with no gradient through the draws' weights. `nimiwae/jax/train.py::predictive_score(..., weights_gradient=False)` holds the normalised weights fixed wherever they enter the score (the mean, both parts of the variance, the probability of existence); the value of the score is unchanged, its gradient is the part am. 7 called "through the predictions". The step takes the choice as a value that is not an array, so it is made when the step is compiled, as `practice is None` is, and the step of every other run is the same program as before. PyTorch form: `nimiwae/jax/equivalence.py::_predictive_torch(..., weights_gradient=False)`. A run's `q.json` says `prednw` and its saved training state `pred.fixed_weights` only when the switch is on, so older run folders and states still match; a base's switches are rebuilt from its record with it (`flags_of`).
- **The arms** (`PROBE=d93`): `D93_ARMS="pnw"` trains `out/d93_pnw` (`--pred 1 --prednw 1`), `D93_ARMS="pd101"` trains `out/d93_pd101` (`--pred 1 --d101 1`), on the setup of `d92_cft`; `pnw_s1` / `pd101_s1` the same with `--seed 1`, and only where the first training held.
- **Rule 1 as built** (`nimiwae/compare.py::training_state`, `came_apart`; `python -I nimiwae70_cv.py --out OUT --apart --arms ARM[,ARM..]` writes `out/d93_remedy_apart_compare.json`). Readings of the registration, said here: (1) the monitor bound is the run's own `curve.json` (every second epoch, on the fold's monitor plots); "at epoch 60" is its last point, which must be at 60, and "its own largest value" the largest finite one. (2) A monitor bound that is not finite counts as a loss that is not finite. (3) The loss by epoch is the epoch lines of `run.log`. (4) A fall of exactly 0.25 holds; more comes apart. (5) A run that is not trained to 60 with nothing not finite so far has no reading (`unfinished`): rule 1 is said at epoch 60. Per arm the file says what comes next: `not_adopted` (a training of it came apart: at seed 0 no second training, rule 1; at seed 1, rule 2), `train_seed_0` / `train_seed_1` (that training is not there or not finished), `compare107` (both held: D107's rule decides).
- **Its test** (`tests/nimiwae_d93_apart.py`, made-up run folders): a bound that rises (held); 0.30 under its largest value (came apart); 0.20 under and exactly at the bar (held); one loss not finite in a finished run (came apart); stopped at 30 with everything finite (no reading); a run that died at 48 with losses not finite, and a monitor bound not finite (came apart); what comes next in the six cases; the curves of the runs measured so far (the five that held at 0.000, `d93_pred` at 4.039); refusals. 9 of 9.
- **The steps** (`package_gpu.sh`):
  - `POST=d93r`, the first look, no training: the rule's test, then the rule on both arms; the D93 ruler on the base and on every arm trained to the end, and D93's one-seed table (`out/d93_remedy_compare.json`; its `adopt` is D93's one-seed walk and decides nothing: D107 decides); `nimiwae98_turn.py` on every arm with a reading, at its saved, finite checkpoints, beside the base (`out/d93_pnw_turn.json`, `out/d93_pd101_turn.json`: the place of the latent by dimension); `nimiwae93_diag.py` on the arms that held (`out/d93_remedy_diag_turn.json`, the lines in `out/d93_remedy_diag.log`; the base was read at `POST=d93diag` on the same samples and seeds). E1 by checkpoint is each run's own `scores.json`, which the watcher shows. An arm without a reading yet is named and the step fails after the others are read, so a later start of the queue does it again.
  - `PROBE=d93` with `D93_ARMS="pnw_s1"` or `"pd101_s1"` asks the rule first: it trains only on `train_seed_1`; on `not_adopted` it says so and ends without a training (exit 0); with the first training missing or unfinished it stops (exit 1).
  - `POST=d107` with `D107_APART="ARM,ARM"` asks the rule first: on `not_adopted` it says why and ends without a comparison (the verdict is in `out/d93_remedy_apart_compare.json`); on `compare107` it goes on as D107 am. 1.
- **The queue** (`queue.txt` from this bundle on), after `batch_c` and `batch_d`: `d93_pnw`, `d93_pd101`, `d93_remedy` (`POST=d93r`), `d93_pnw_s1`, `d93_pd101_s1`, `d107_pnw` (`out/d107_d93_pnw_compare.json`), `d107_pd101` (`out/d107_d93_pd101_compare.json`), then `batch_e | @unpack ../nimiwae70_gpu_next3.tar`. At most four trainings of about 1.5 hours each (84 s an epoch with the term on the machine).
- **Checks before the bundle** (a change of the trainer: the gates of D99; against commit `e3ec4a7` the package differs in `jax/train.py`, `jax/equivalence.py`, `compare.py` and the options of `cli.py`):

| check | result |
|---|---|
| self-tests (`nimiwae70_cv.py`, `nimiwae_golden.py`, `nimiwae98_turn.py`, `nimiwae93_diag.py`, `nimiwae105_frame.py`) | PASS |
| `tests/nimiwae_d107.py`; `tests/nimiwae_d93_apart.py` | 8 of 8; 9 of 9 |
| verifier, the real frame `d105`; the small frame with VAL plots | 170 of 170; 169 of 169 (the small frame without VAL plots cannot be verified: the verifier samples VAL plots; as at D105's gates) |
| port tests (tensors, model) on the three frames | identical; outputs identical, gradients within 1e-5 |
| PyTorch = JAX, every configuration, on `d105` and on the small frame | PASS (60 of 60 on `d105`); the new one, "with no gradient through the draws' weights (cft)": score 1.5e-6, gradient 2.9e-6 on `d105`, 2.5e-6 and 1.3e-5 on the small frame, at the first draw |
| the same check with PyTorch's reference made to keep the gradient through the weights | FAILS, as it must (gradient 0.38 at the first draw; judged over 12 draws: FAIL) |
| resumed = straight (`tests/nimiwae_resume.py`): `cft` with `pred + prednw`, `pred + d101`, `pred`, and without the term | the same on 175 of 175 tensors in each |
| the switch changes the training (two epochs, 400 trees): as built twice; as built against fixed weights | the same on 175 of 175; the same on 7 of 175 |
| with the switch off the trainer is the last commit's (both trainers in one process, two epochs): the term as built, with the plot level, with D101, no term | identical on 175 / 183 / 175 / 175 tensors (largest difference 0) |
| the D99 reference, made anew with this code (models, scores, comparisons, the JAX training) | 246 files compared, 0 differ |
| the bundle on the small frame through the queue (two-epoch trainings; the folder as the bundles of `70d6ac2` left it, set back to waiting at `batch_c`) | takes the bundle, trains `d93_pnw` and `d93_pd101`, runs the first look, trains both second seeds, writes both two-seed readings, waits at `batch_d`; 7 steps done, 0 failed, 0 tracebacks |

- **What the trial showed** (two-epoch models: the numbers mean nothing, the machinery is what is checked): the records say `pred` + `prednw` and `pred` + `d101`; the log of `d93_pnw` names the form; the loss of the first epoch is 203.04 (`d93_pred`, as built), 202.88 (`d93_pnw`), 202.79 (`d93_pd101`); both arms held (one point on the curve); the first look wrote the rule's file, the one-seed table on both, both checkpoint readings and the diagnosis on both; each two-seed reading is taken on 23,994 of 23,994 instances scored by all four runs.
- **The branches two epochs cannot reach, by hand in that folder:** `d93_pd101` made to have come apart (a loss line that is not finite, as the trainer writes it). Trained to the end: the first look puts it in the one-seed table and the checkpoint readings and leaves it out of the diagnosis. Died before the end (no model of the last epoch): it is named and not read, the table holds the other arm alone. In both: its second training is not made ("not_adopted, no second training", exit 0) and its two-seed step ends without a comparison (exit 0). `d93_pnw` not there: its second training and its two-seed step stop (exit 1); the first look reads the other arm, then fails naming it. `POST=d93diag` with the function now shared for the finite checkpoints: runs to the end as before.
- **Not shown here, shown on the machine at the arm's start:** PyTorch = JAX of the new configuration on the GPU (the gate of every training lists it; `out/equivalence.log`).
- **The bundle:** `nimiwae_r8/nimiwae70_gpu_next.tar`, code only, built again from this commit under the same name (the build of 13:14 held the code of `70d6ac2`, which the machine already runs: nothing is lost with it). It also holds the watcher's page fix (`0b8f734`; it shows after the watcher is started again). **Handing over: the one file beside the `nimiwae70` folder under both names, `nimiwae70_gpu_next.tar` and `nimiwae70_gpu_next2.tar`.** Reason: it is not known whether the 13:14 build was copied to the machine. If it was not, or the new file arrives before the queue reaches `batch_c`, the queue takes the new code at `batch_c` and the same code once more at `batch_d`; if the queue took the old build at `batch_c` first, it takes the new code at `batch_d`. In every case it then runs the seven steps and waits at `batch_e`: the bundle after this one is `nimiwae70_gpu_next3.tar`.
- **The bundle checked against commit `07b5b05`** (2026-12-05 15:35; 6,901,760 bytes, md5 `5019aca8…`): 73 members; its 61 code files equal the commit's (the 60 of before and `tests/nimiwae_d93_apart.py`); the reference lines of the forecasting test are the ones the D105 bundle carries (`d102_lines.parquet`, md5 `66fe1dbd…`); `data.md5` is the frame's on the machine (`1ef51a1f…`), no data in it; the last member is `bundle.end`; `bash -n` passes on `run.sh` and `queue.sh`; `run.sh`, `queue.sh` and `queue.txt` are byte for byte the ones the trial ran; the queue's last nine steps are `batch_d`, `d93_pnw`, `d93_pd101`, `d93_remedy`, `d93_pnw_s1`, `d93_pd101_s1`, `d107_pnw`, `d107_pd101`, `batch_e`.
- **Read whole once more before the handover** (user, 2026-12-05 evening: "double check the code before I send it there"): everything that differs from the code the machine runs (`70d6ac2`): the trainer, the PyTorch reference, the rule, the options, the run script's new modes, the queue's list and script, the watcher; read in the files unpacked from the tar that is sent (md5 `5019aca8…`). Nothing changed by it. One more test, on the shipped trainer with a stand-in model whose draws' weights, sizes and existence each hang on one parameter of their own: with the switch the score's value is the same (difference 0), nothing reaches the weights' parameter (exactly 0; as built −0.22), and the two other gradients equal the predictions' part written out by hand (within 1e-12).
  - *Said before the reading:* `nimiwae93_diag.py` takes the score as built on every run. On `d93_pnw` its row "through the predictions" is what that trainer applied; "through the weights" and "both" say what the score as built would do at that arm's checkpoints.
  - *Known, not changed:* a first training that dies on a loss that is not finite leaves its queue step failed, and a later start of the queue tries it once more (it resumes and dies again at the next checkpoint: minutes); the rule reads it as came apart either way. The watcher's page reads a loss that is not finite only once the watcher is started again with this bundle's file.

**D93 amendment 8 (2026-12-05; the diagnosis of am. 6 READ on the GPU machine's checkpoints: `out/d93_diag_turn.json`, `out/d93_pred_turn.json`, `out/d93_pp_pred_turn.json`, under 25 minutes on its CPU; then the remedy's arms, registered before their code).**
- **What it read.** 430 fitting and 406 held practice copies, 2,048 fitting and 512 held trees, 8 noise seeds, K 32; the term's weight 0.1638; `d92_cft` (control), `d93_pred` at 12 to 60, `d93_pp_pred` at 12 to 36 (48 is not finite). The script's own checks held at every checkpoint (the score is the trainer's; the parts add up within 1e-6; at a step of 1e-5 the measured odd part is the first-order change).
- **Not H4 (learned by heart).** In `d93_pred` the score of a fitting copy and of a held copy rise together and fall together: fit +0.358, +0.362, +0.539, +0.190, -0.132 at 12, 24, 36, 48, 60; held +0.350, +0.312, +0.392, -0.030, -0.179 (base: fit -0.04 to +0.31, held -0.01 to +0.31). The hidden sizes' error is under the base's until 36 (held 0.145, 0.138, 0.135 against 0.152, 0.144, 0.139) and above it at 60 (0.149 against 0.141).
- **Not H2 (a growing pull).** The term's gradient at one step of the trainer (64 copies) over the bound's (512 trees), times the weight: 0.67, 0.67, 0.55, 0.16, 0.17 in `d93_pred`; on the base model, which never had the term, 0.62, 0.46, 0.58, 0.73, 0.81. It does not grow by an order. It is large from the first epoch: a step of the term is about half a step of the bound.
- **H3 holds, in a form am. 6 did not name: the latent's place runs away, not its width.** `nimiwae98_turn.py`, the median over trees of the prior's |mean| by dimension (the flow shapes the proposal inside a box of +-5):

| | 12 | 24 | 36 | 48 | 60 |
|---|---|---|---|---|---|
| `d92_cft`: largest dimension (dimensions over 5) | 3.1 (0) | 6.2 (1) | 8.4 (1) | 10.1 (1) | 12.5 (1) |
| `d93_pred`: largest (dimensions over 5) | 44.8 (8) | 230.5 (8) | 410.0 (9) | 416.7 (10) | 659.0 (11) |
| `d93_pp_pred`: largest (dimensions over 5) | 69.3 (13) | 442.4 (13) | 862.5 (13) | not finite | |

  The proposal's mean follows the prior's (410.0 against 409.8 at 36, 659 against 649 at 60), the prior's sd sits at its ceiling (4.48) for most trees in 1, 2, 4, 4, 8 dimensions of `d93_pred` at the five checkpoints (in the base in none: one dimension, for 16 % of the trees at most), and at 60 the proposal's sd reaches its own ceiling (7.39) in three (`d93_pp_pred`: the prior's in 1, 4, 12 dimensions, the proposal's in 0, 1, 5). With the latent at several hundred, the decoder's weights on the latent (`decoder_latent.weight`) hold 71 to 98 % of the squared norm of every gradient from epoch 24 on (the bound's 87 %, 82 %, 91 %, 71 % in `d93_pred`, 96 % and 98 % in `d93_pp_pred`; in the base they are not among the bound's first three), and the bound's own gradient is 4 to 28 times the base's from 24 on (means over the seeds: 5.7, 45.5, 24.8, 218, 171 against 5.8, 4.9, 5.6, 7.7, 6.6; `d93_pp_pred` 9.6, 149, 474). The training then comes apart: effective draws 7.3, 7.5, 7.1, 3.0, 2.0 of 32 (base 8.6 to 10.2), the bound at 32 draws +1.44, +1.75, +1.86, +1.06, -2.31 (base +1.72 to +2.39), the draws the records all but rule out 1.4 %, 1.3 %, 2.0 %, 8.9 %, 9.3 %, the model's sd of a diameter 0.038 to 0.053 (base 0.032 falling to 0.024).
- **H1 holds in part, and names the likely driver.** The part of the term's gradient through the draws' weights is the larger at a step at every checkpoint of `d93_pred` (58 against 29, 184 against 136, 148 against 82, 189 against 82, 176 against 91); it does not repeat before the collapse (cosine between the two halves of the seeds -0.02, +0.32, -0.36 at 12, 24, 36; the part through the predictions +0.06, +0.92, +0.40); to first order a step along it raises the fitting copies' score and not the held copies' (+14.3 against +1.1, +18.2 against +2.8, +44.6 against -8.2), where a step along the predictions' part raises both (+2.9 and +2.4, +108 and +90, +49.5 and +27.2) and the held trees' bound with them (+4.9, +16.4, +12.6). It does not oppose the bound as am. 6 expected (cosine -0.17, -0.09, -0.03: at right angles), and what it does to the held bound is mixed (-1.8, +8.3, -2.6). On the base model the same: the weights' part 35 to 61 at a step against 24 to 37, repeating at +0.61, +0.50, +0.18, -0.04, -0.11, and lowering the held copies' score at every checkpoint (-3.2 to -7.1) where the predictions' part raises it (+5.7 to +10.3).
- **A fact of the construction, checked on the small frame's model:** the term reaches the head of the prior (the place and the width of the latent) through the weights only: its gradient there through the predictions is exactly 0 (the draws come from the proposal; the prior enters a draw's weight alone). The summary of a tree's fixed attributes that the head reads (`prior_statics`) is also read by the decoder, so the predictions' part reaches that summary, not the head.
- **Reading.** The place of the latent is free: the prior's mean, the proposal's mean and the decoder can move together without changing what the model says. The bound alone lets one dimension drift (to 12.5 in 60 epochs); with the term 8 to 13 dimensions leave at fifty times that speed or more, from the first epochs, long before any measure worsens (at 36 the arm's E1 is the best seen, 0.0383). The collapse after 40 is what the size of the latent does to the decoder's conditioning and to a proposal the flow no longer shapes. The only way the term touches the prior is the weights' part, which is also the noisy part and the one that does not carry to held copies. Not shown: that this part is what moves the place (the predictions' part acts on the decoder, and the bound could answer that by moving the latent); the arm below is the test.
- **The remedy's arms (registered now; base setup `d92_cft`, 60 epochs, the frame on the machine):**
  - `d93_pnw`: the term with no gradient through the draws' weights (`--pred 1 --prednw 1`): the score teaches the predictions at the draws; the weights are the bound's alone. Am. 6's remedy for H1; with it the term cannot reach the prior's head.
  - `d93_pd101`: the term as built, with D101's switch (`--pred 1 --d101 1`: the proposal in the prior's coordinates, smooth limits). Am. 6's remedy for H3. Said before the run: the switch keeps the flow working wherever the latent sits; it does not hold the place, so the decoder's part of the collapse may remain.
  - Not registered: a limit on the prior's mean (it changes the base model and needs its own control); both remedies together (under D101 the predictions' part reaches the prior too, so it is not the clean form of either).
- **Rule (D107, with a first look that needs one training).**
  1. *Came apart:* the monitor bound at epoch 60 more than 0.25 nats under its own largest value, or a loss that is not finite at any epoch. Chosen after seeing the runs so far, and said so: the six runs that held show 0.000 (the curve never falls), `d93_pred` 4.04, `d93_pp_pred` 26.3. An arm that came apart at seed 0 is `not_adopted` and gets no second training.
  2. An arm that held is trained once more (`--seed 1`, `<arm>_s1`) and read by D107's rule against `d92_cft` and `d93_s1`: `adopt` / `no_gain` / `not_adopted`. If its second training comes apart: `not_adopted`.
  3. Reported without a bar: D93's one-seed table of seed 0, E1 by checkpoint, `nimiwae98_turn.py` on the arm (the place of the latent by dimension), and the diagnosis script once more on the arm that held.
- **Gates before the bundle:** as D99 for a change of the trainer: the reference with the switch off (0 differ), PyTorch = JAX with the new configuration (the predictive check with `prednw`, and with D101 if the list does not hold it), resumed = straight with the new arm, the verifier, self-tests, a trial on the small frame through the queue.

**D93 amendment 7 (2026-12-05; the diagnosis of am. 6 is built and tried on the small frame; nothing is read yet on the real checkpoints).**
- **The script:** `nimiwae93_diag.py` (PyTorch on the CPU, saved checkpoints only), run by `POST=d93diag bash run.sh cpu`: every saved checkpoint of `d92_cft` (the control, with `d93_pred`'s weight 11.46 x practice lineages / trees read from its `run.log`), `d93_pred` and `d93_pp_pred`; then `nimiwae98_turn.py` on the same runs. Files: `out/d93_diag_turn.json` and its lines in `out/d93_diag.log`, `out/d93_pred_turn.json`, `out/d93_pp_pred_turn.json` (the watcher serves the JSON files). A checkpoint whose parameters are not finite (`d93_pp_pred` at 48) is named and not read.
- **What it reads, where it is more exact than am. 6 said:**
  - *The samples:* practice copies of 600 fitting plots and of 600 of the fold's monitor plots (not trained on, and not the plots of the bars: "held" here), built by the trainer's own function, so a fitting copy is the copy the trainer drew; 2,048 fitting trees and 512 monitor trees for the bound.
  - *The gradient as the trainer takes a step:* for each of 8 noise seeds 64 practice copies drawn with replacement and 512 fitting trees (the trainer's batch sizes). The norms at one step and of the mean over the seeds, the cosine with the bound's gradient, how well each repeats (cosine between the means of two halves of the seeds), the parameters that hold most of it, and the pull three ways: at one step, of the means, and of what repeats (the root of the two halves' inner product: the noise of the draws does not add to it).
  - *The slopes* (not in am. 6: exact, to first order): what a unit step along each part does to the fit score, the held copies' score, the held trees' bound and the fitting trees' bound: the gradient of each quantity times the unit direction.
  - *The steps:* four lengths instead of three (1e-6 to 1e-3 of the norm of the generative parameters), forward and backward at the same noise: for each quantity the first-order change its gradient foretells, the measured odd part and the even part (the curvature), and the effective draws after the forward step. Reason: on the small frame's two-epoch models a step of 1e-5 is already outside the first-order range, and one-sided steps then show the curvature alone, whatever the direction.
  - The rest as am. 6: the score a copy and its two parts, fit against held; the hidden sizes' error, the parts of the predictive variance and the sd of the standardised errors; the copies' effective draws; from `run.log` the training's own score, loss and effective draws by epoch.
- **Its own checks, at every run:** the score it computes equals the trainer's PyTorch form (`nimiwae/jax/equivalence.py::_predictive_torch`, the form the PyTorch = JAX gate holds the JAX trainer to) on every fitting copy; the two parts of the gradient add up to the gradient (it stops above 1e-3 of its norm); `--selftest` on a made-up model (the proposal's parameters are left out, the parts add up, a step has its length and is put back exactly, the shares sum to 1, `run.log` is read).
- **Tried on the small frame** (two-epoch models: the readings mean nothing there, the machinery is what is checked): the three runs are read to the end; the score equals the trainer's on 225 copies in each; the parts of the gradient add up within 1e-6 of its norm; at the smallest step the measured odd part is the first-order change (`d93_pred`: held score +0.00282 against +0.00284 foretold, held bound -0.00205 against -0.00201) and from 1e-5 on the curvature is the larger, which is why the steps go both ways. Through the queue: D107 am. 1's two trials (5 minutes there; on the machine 13 checkpoints with larger samples: of the order of half an hour on the CPU).
- **Read with care, said before the reading:** the two parts of the gradient may nearly cancel (on the small frame their cosine is -0.36 to -0.94), so the size of one part alone says little: H1 is judged by what a step along the weights' part does to the held bound and the effective draws, and by whether that part repeats, as am. 6 says.

**D93 amendment 6 (2026-12-05; user: "diagnose the predictive score"; registered before its script; nothing is trained).**
- **What is read** (`nimiwae93_diag.py`, PyTorch on the CPU, and `nimiwae98_turn.py` beside it) on the saved checkpoints of `d93_pred` (12 to 60), of `d93_pp_pred` (12 to 36) and, as the control, of `d92_cft` (12 to 60: what the term would pull on a model it never trained). One fixed sample of practice copies from fitting plots and one from held plots, K = 32 as in training, fixed noise:
  1. the score a copy (its size part and its existence part), fit against held; the hidden sizes' error, the parts of the predictive variance, the copies' effective draws;
  2. the score's gradient to the generative parameters, split in two: through the draws' weights (the predictions held fixed) and through the predictions (the weights held fixed). For each part its norm, its cosine with the bound's gradient on a sample of fitting trees, and the pull: the term's weight x |score gradient| over |bound gradient|;
  3. a step along each part (three sizes): what it does to the fit score, the held score, the held bound and the effective draws;
  4. `nimiwae98_turn.py`'s readings (the latent's scale, draws outside the box, the bound at 32 and at 512 draws, which part of the log weight pays);
  5. from `run.log`, the training's own mean score by epoch.
- **What each outcome would mean, said before the reading:**
  - *H1, the weights.* The part through the weights is the larger, it opposes the bound (cosine under 0), and a step along it raises the fit score while the held bound and the effective draws fall and the held score does not follow; the part through the predictions does none of this. Remedy to register then: no gradient through the weights (the score teaches the predictions at the draws; the weights stay the bound's).
  - *H2, the pull.* Both parts behave, and the pull grows through training (the bound's gradient shrinks as the fit settles, the score's does not). Remedy: the term's weight tied to the bound's gradient, or the term switched off after a set epoch.
  - *H3, the latent's scale* (as D98 am. 3 and `trh`): the proposal's scale runs away (draws outside the box, the drawn sd of the first diameter) where the base's does not. Remedy: D101's switch for this arm.
  - *H4, the copies learned by heart.* The fit score keeps rising while the held score falls with the bound intact. Remedy: more lineages a step, or a lower weight.
  - *None of these:* reported as such. No remedy is built on a guess.
- **A reading, no bar.** A remedy is registered after it with its arm and its bars (D107's rule: two seeds).

**D93 amendment 5 (2026-12-05; MEASURED on the GPU machine through the queue of am. 4: `out/d93_compare.json`, `out/d93_seed_compare.json` and the runs' curves, read from the watcher; 60 epochs, the D93 ruler on held + VAL plots, base `d92_cft`).**
- **Verdict by the registered walk: no arm passes; `d92_cft` stays.**

| run | E1 (Brier, n 13,678) | E2 | E3 | size (n 11,498) | reading |
|---|---|---|---|---|---|
| `pp` (plot-level pooling) | +0.06 % (-1.7 to +1.8) | -0.53 % (-0.69 to -0.36) | +0.16 % (-0.6 to +1.0) | -0.38 % (-1.3 to +0.6) | no harm; no gain on E1 or size: not adopted. Bound (K = 100) 2.060 against 2.004 |
| `pred` (the predictive score), at epoch 60 | +5.7 % (+2.3 to +9.0) | +6.8 % | +9.0 % | +18.5 % (+16.9 to +20.1) | harm on every bar: not adopted. Bound -1.79, 3 effective draws of 100 (base 27) |
| `pp_pred` (both) | | | | | no reading: the training diverged (below) |
| `s1` (the base's setup, `--seed 1`; no bar) | +2.0 % (+0.3 to +3.6) | +0.04 % | +1.0 % (+0.2 to +1.8) | **+6.3 % (+5.2 to +7.4)** | what two trainings of one setup differ by |

  The base on this ruler: E1 0.04511, E2 0.08234, E3 0.02404, size 0.12731; G1 flat in every run (within 0.003 yr).
- **The predictive score does what it was built for, and its training does not hold.** Checkpoint scores (one scoring seed, no interval: readings, not bars), E1 at epochs 12 / 24 / 36 / 48 / 60: base 0.0493, 0.0461, 0.0448, 0.0441, 0.0427; `pred` 0.0425, 0.0423, **0.0383**, 0.0398, 0.0447. At epoch 36 the arm's E1 is 14 % under the base's at 36 and 10 % under the base's at 60; its size error there is 0.1267 against 0.1310 (base at 60: 0.1292); E2 and E3 are slightly worse throughout (0.0832 against 0.0821, 0.0224 against 0.0219 at 36). Then the fit comes apart: the monitor bound 1.58 at 36, 1.59 at 40, 0.79 at 48, -2.45 at 60 (base: 1.92, 2.09 at 36, 60); the effective draws of the last batch fall all the way, 5.7, 4.9, 4.2, 4.0, 2.2 at epochs 12, 24, 36, 44, 60 (base: 5.6 rising to 9.6); the loss turns up from epoch 40.
- **`pp_pred` diverged earlier and to NaN:** the bound peaks at epoch 16 (1.24), is 0.58 at 36, -25 at 44, the loss is NaN from epoch 45; the scoring of checkpoint 48 then stopped on the NaN model (`torch.multinomial`, `posterior.py::slot_summaries`): the queue recorded the step as failed and went on, as built. Its checkpoints before that: E1 0.0418, 0.0439, 0.0412 at 12, 24, 36.
- **Not known: why.** What is seen is a runaway in which the generative parameters trade the bound for the score while the effective draws fall (am. 3's variance term guards the score where few draws carry the weight; it does not stop the weights from concentrating). A hypothesis to test before any remedy is built, not a finding: the score's gradient reaches the generative parameters also through the draws' weights, so the model can raise the score by reweighting the draws instead of predicting the hidden records. To be measured on the saved checkpoints of `d93_pred` (12 to 60) before a change is registered.
- **What two trainings differ by (the `s1` reading; first measure of it on the real frame).** On the size error: 6.3 % (5.2 to 7.4), six times the no-harm bar (+1 %). On E1: +0.0009 Brier (95th percentile +0.0016, inside the bar of +0.002); E3 +0.0002; E2 and G1: nothing. The plot bootstrap's interval is the held plots' sampling, not the training's: **one training against one cannot be judged on the size bar.** What it changes in what was read before, without changing any verdict here:
  - D104 (size +4.6 %, E1 +0.0018): the size difference is inside what two trainings differ by; "harm" is not shown. The verdict stands on its other leg: no gain on any measure.
  - D101 (`cft` with the switch: size +3.8 %): inside it as well; that cost is not established.
  - D98, D103 (`hir`, `hic`, `trh`: +21 to +63 %): far outside; they stand.
  - `pp` here (size -0.4 %, E1 +0.06 %): nothing to see either way.
- **Proposed for the comparisons to come (the user's to accept; no bar is changed here):** an arm that matters is trained with two seeds and read against the base's two (`d92_cft`, `d93_s1`), seed by seed and averaged; the size bar is then read on that.
- **The queue after this:** `d93_pp_pred` is not retried and `d105_all` (the stand with both levers, D105 am. 2) is not trained: the user marks both done before the second bundle is copied (a retry would resume from the NaN state; `d105_all` carries the combination that diverged). `d105_stand` runs as built.

**D93 amendment 4 (2026-12-05; user, after a review of the model before a tree's first record: "yes start with step 1, and prepare the D93 arms", then "I am going to leave it running for long, can you prepare all the proposed fixes to run one after another?"; recorded before any D93 run): the three arms are run now, on `d92_cft`; the base's setup once more with another seed; a queue.**
- **Why now.** D93 was registered and built on 2026-11-14 and set aside the day after (D95 came first); no arm was ever trained on the real frame. The review of 2026-12-05 found the slots before a first record to be where the model is least constrained, and D93's two levers are the ones built for them. The only run that has trained with the predictive term is `d103_trh` (D103 am. 3), on another growth form.
- **Base and frame.** `d92_cft` (adopted, D92), named to the bundle (`D93_BASE=d92_cft`): the GPU folder of D104 holds no `d92_compare.json`. The folder's data is the frame `d104`; with the rule `disc` off its tensors are `d92`'s (D104 am. 1: 66 tensors, 0 differ). Arms (`pp`, `pred`, `pp_pred`), ruler and bars as registered (held + VAL plots; the held plots alone are reported beside them).
- **If D104 adopts its arm:** the D93 arms are still read against `d92_cft`, the setup they were trained on. Whether a lever and the climate at the plot add up is a later run.
- **New, a reading without a bar: `s1`, the base's own setup trained once more with `--seed 1`** (`D93_ARMS="pp pred pp_pred s1"`, into `out/d93_s1`; never in the walk). `POST=d93` puts the same ruler on it and writes `out/d93_seed_compare.json`: seed 1 less the base on every measure, with its interval. It is the first measure on the real frame of what two trainings of one setup differ by (after two epochs on the small frame two seeds differed by as much as D104's arm from the base, D104 am. 1). **How it is read, fixed now:** the script's bars and walk are unchanged; in the write-up an arm's gain on a measure that is smaller than |seed 1 - base| on that measure is called "within what two trainings differ by", and acting on such a gain is the user's call. D104's own second seed (`D104_SEED=1`) is queued behind it.
- **The queue** (`queue.sh`, `queue.txt`, in the bundle): the steps of `queue.txt` one after another, each `bash run.sh` with what its line says before it. It waits until no other run of these scripts is working on the machine; a finished step is not run again by a later start; a failed step is written down and the queue goes on with the next (a step that needs a failed one stops by itself; a later start tries the failed ones again); `touch out/QUEUE_STOP` ends it after the running step; lines may be added to `queue.txt` while it runs; the watcher's `data.json` carries its state (`queue`). **A later bundle is taken by the queue itself:** a step `NAME | @unpack FILE.tar` waits until the file is there and whole (its size unchanged for a minute, it lists without error, and its last member is the end mark `bundle.end` that `package_gpu.sh` now appends to every bundle: in the test a copy cut in half listed without error), unpacks it over the folder and starts again with the new `queue.txt`; so the build that follows (D105) only has to be copied to the machine, at any time. A bundle that is not there yet does not hold up the steps after its line: they run first. The script is one function, read whole before it runs, so that a bundle unpacked over it cannot change a queue that is running. The first list, one arm a step (an arm that fails does not take the others with it): `d93_pp`, `d93_pred`, `d93_pp_pred`, `d93_s1`; `d93_score` (`POST=d93` with `D93_ARMS=finished`: the arms that are trained to the end); `d104_seed1`, `d104_score` (`POST=d104` again, with both seeds); `batch_b` (`@unpack ../nimiwae70_gpu_d105.tar`).
- **Checks (2026-12-05, before the bundle).** On the small frame (`stub104/data_val`, 30,063 trees; two epochs; `--d85` taken out of the trial's training line only, because the small frame has 130 coded misses and the calibration needs 500; the real frame's runs train with it, as D104's arm does): the three arms and `s1` each trained with exit 0 and no traceback (`pred`: weight 0.1585 = 11.46 x 416 practice lineages / 30,063 trees, 64 practice lineages a step, the term's score -2.90 then -2.36 a copy; loss 203.0 then 15.5, as the base's); `s1` and `POST=d93` through the bundle's own `run.sh`: the ruler on the base, the three arms and `s1` (three scoring seeds each, the design check, the bound at K = 100), `out/d93_compare.json` and `out/d93_seed_compare.json` written, exit 0, no traceback; `POST=d93` with `D93_ARMS=finished` again (five runs "already done", the comparison rewritten identical) and in a folder with the base and `s1` alone (no arm: the ruler and the seed comparison, exit 0). Not results: after two epochs every arm, and the second seed, shows a "gain" on size against the base, which is what the second seed is there to measure on the real frame. The queue's logic with a stand-in `run.sh`: a failing step is written down and the queue goes on; a line added while it runs is taken; `out/QUEUE_STOP` ends it after the running step; half a bundle is not taken, nor a whole tar without the end mark; the whole bundle is unpacked, the queue starts again with the new `queue.txt`, tries the failed step again and runs the new step; a line added after the bundle's line runs before the wait for the bundle; `out/QUEUE_STOP` also ends that wait; exit 0. The server's `run.sh` and the bundle's differ in the D93 lines of this amendment only; of the bundle's other files only `nimiwae_watch.py` differs from what the machine holds (`d104b`), so the bundle may be unpacked while D104 trains (tar puts a new file in place of `run.sh`; the run that is reading the old one keeps it).
- **Bundle (code only, for the frame `d104` on the machine):** `nimiwae_r8/nimiwae70_gpu_d104c_code.tar`. Unpack over the folder, then `nohup bash queue.sh cuda > queue.out 2>&1 &`.

**D93 amendment 3 (2026-11-14; a review of the bundle before any D93 run): the predictive score's variance, and two smaller points.**
- **Found.** In the 2-epoch stub the arm with the predictive term had a held-out bound of -28.3 against -13.4 for the reference (K = 100, 7,690 trees): the term was pulling the fit apart early. Cause, measured on the adopted PyTorch model (453 hidden records of 290 practice copies, K = 32): the weighted variance of the draws understates the spread when few draws carry the weight. The standardised errors have sd 1.53 (1 would be honest), 2.6 % lie beyond 3, and where fewer than 2 draws are effective (1 % of records in a trained model, nearly all early in training) the score is -17 per record.
- **Change to am. 1's variance:** variance = weighted variance + (sum of squared weights, i.e. 1 / effective draws) x the mean squared deviation of ALL the draws from the weighted mean + the measurement variance + the discrepancy. With many effective draws the added term vanishes; with one it is the proposal's own spread. Same data: sd of the standardised errors 1.16, 0.9 % beyond 3, -0.36 per record where fewer than 2 draws are effective, mean score 0.38 against 0.02.
- **The learned discrepancy is held fixed inside the score** (no gradient from it), so the term cannot widen the measurement model to buy score.
- **Two starts of one setup could drift apart; cause found and removed.** D91 am. 6 saw the calibrated constants differ in the 11th digit between processes. In this review `cr` trained to losses differing at 1e-07 in two runs of the same code, and a stopped-and-resumed predictive run differed from a straight one (weights by 0.08 on the stub), with the coupling constants differing in the 9th to 10th digit. The cause is not the calibration: PyTorch's vectorised float32 exp / log give last-bit differences that depend on how a tensor is split across threads, which varies with the thread count and the machine's load. `lrate` and `dia_la` (built with them) differed in 676 and 787 of 41,524 trees between a 3-thread and an 8-thread build of the same rows; the constants only inherit that. **Now** the D74 features, the four calibrations and the practice copies run on one thread (`nimiwae70.one_thread`). Tested: the same rows build bit-identical tensors with 8, 1, 3 and 5 threads; two separate starts of the predictive arm with 8 and with 3 threads give identical losses at every step, identical constants and identical weights (their checkpoint scores differ in the 8th digit: the scoring forward pass on a different thread count). The constants are also rounded to 9 significant digits (a guard for the 16th-digit noise of the regressions); a resumed run still takes its saved values.
- **Final checks on the rebuilt bundle (md5 0c56f1a001ed66dea8638ddc788af56b):** the arm with plot pooling and the predictive score, stopped after epoch 1 on 5 threads and resumed on 3, against a straight run on 8: weights identical (max difference 0.0). The bundle's own `run.sh` with `RULER=<run>` end to end, exit 0; its code files equal the commit.
- **Consequence for earlier statements:** "a stopped and resumed run equals a straight one" held in the runs where it was tested, by the tensors happening to coincide; it is guaranteed on the CPU only from this commit on, and on a GPU not at all (D91 am. 6: the redone epoch of `d91_ref`). Runs already trained are not affected beyond round-off.
- **The ruler also reports** the held-out bound at K = 100 on 20,000 held trees for every run (the training curve's bound uses the run's own K, so `k96` could not be compared on it), and every labelled measure on the fold's held plots alone beside the registered held + VAL set.
- **A point for the user, not changed:** the D93 ruler scores on VAL plots. Earlier practice (D70: "validation plots excluded because they shaped the design") kept them out, and the proposal the user approved said "all five folds", which would need each arm trained five times; the registration replaced that by held + VAL. The bars stay as registered (held + VAL); the held-only numbers are reported so the choice can be revisited before any run.
- **Regression against the bundle the user last ran (1e9a1c1), stub:** `flex` and `cfc` train with identical losses at every step; `cr` and `crx` differ at 1e-07 to 1e-06 relative from the third step, which two runs of the SAME code also do (the constants' round-off above); within one process every law's weights and gradients are bit-identical across calls. The same stub models (`pool`, `crx`, `cfc`) rescored by both codes give identical instance rows and readings.

**D93 amendment 2 / D94 amendment 2 (2026-11-14; the code, before any D93 or D94 run).**
- **The ruler (`--rescore93`, `RULER=<run>`).** `nimiwae70_score.design_rows`: the design check per distance and, for the visit before the debut, by stand origin and wood group; sharpness and interval width per pre-debut slot. `--compare93` takes its arms as `NAME[@EPOCH]` in walk order, so D94 uses it too.
- **The ruler's first reading, on the adopted PyTorch model (450 held plots, then 476 held and VAL stub plots; exploratory):** in the 6.5 yr before a subplot-level debut the model's mean P(exists at 1 in) is 0.94 against 0.98-0.99 recorded on the microplot lineages, outside the range. The shortfall sits in planted softwoods (0.91 against 121 of 121 recorded) and in trees under 35 ft at their debut (0.72-0.85). The labelled E1 benchmark never showed it (too few instances per stratum). Cause not established (the breast-height gate under a young planted age, or the growth prior). The design check now reports it for every run; D93's predictive term scores exactly these hidden existences.
- **Plot-level pooling (`--plotpool 1`).** `Context.plot_tables` (one row per subplot visit, built on first use); the subplot level gains an embedding of the other subplots' records with the same-species flag. 3,000 slots against brute force: no wrong set, no count off, no record of the own subplot read. Every other tensor is as without the rule; the level's output starts at zero.
- **The predictive score (`--pred 1`, JAX trainer).** `nimiwae70.practice_tensors` builds the copies and their targets; `nimiwae_jax.train.pred_score` scores them; the step adds its gradient to the generative parameters. The log shows the weight and the mean score per epoch (`pred`). A stopped and resumed predictive run equals a straight one (weights identical, stub).
- **D94 in the bundle.** `PROBE=d94`: `k96` and `e180` on the base's own record (`q.json`; K is recorded there when it is not 32). `POST=d94`: the ruler on the base and both arms, `out/d94_compare.json`, and `out/d94_noise.json` (`e180` at epoch 60 against the base). `PROBE=d93` / `POST=d93` take their base, K and epochs from what D94 accepted, else from what D92 adopted, else `d91_pool`; a base that already carries a D93 change is refused.
- **Checks:** verify 144 / 144 on the d92 frame (3 new for D93); JAX against PyTorch PASS in 25 configurations plus the predictive score and its gradient (score 3e-07, gradient 5e-07 relative); CV selftest PASS; a 900-plot stub of `pp`, `pred` and `pp_pred` (JAX, 2 epochs) through the ruler and `--compare93`, no error; the bundle's D94 and D93 commands dry-run under each D94 outcome (no arm accepted, `e180`, `k96`). Then the bundle's own `run.sh` end to end on stand-in runs (CPU): `POST=d94` (the ruler on the base, `k96`, and `e180` at epochs 180 and 60; `d94_compare.json`, `d94_noise.json`) and `POST=d93` (the ruler on the three arms; `d93_compare.json`), both exit 0 with no traceback. Bundle nimiwae70_gpu_d92.tar md5 ff0390a2d7a1cb6458c0245b9e1e29dc. Not run on a GPU.

**D93 amendment 1 (2026-11-14; while building item 1, before any D93 run): the predictive term is a predictive score, not an importance-weighted likelihood ratio.**
- **Measured on the adopted PyTorch model (173 practice copies from 250 held plots).** The registered estimate, log p(full) - log p(visible) on draws given the visible evidence, at K = 32 (the training K): mean -1.04 nats per copy against +1.44 at K = 2000; it is carried by 1.9 effective draws of 32 (21 of 2000); two scoring seeds differ by 1.33 nats per copy (0.19 at K = 2000). The cause is the measurement density, about 0.03 wide in log DIA, against a posterior spread of about 0.15 for a record the proposal did not see: 32 draws cannot resolve it. A term this noisy and this biased at the training K would mostly inject noise.
- **Replacement, the same purpose (train for the hidden records given the visible evidence).** On the draws given the visible evidence, with their normalised weights w: for every hidden sized record, the Gaussian log score of its log DIA under mean = sum w log D and variance = the weighted variance of log D plus the measurement variance (FIA's and the learned discrepancy); for every slot whose existence the copy hid (a hidden record: exists; a FALSE label that was dropped: does not), the Bernoulli log score under p = sum w P(exists | z). On the same copies: two seeds differ by 0.38 nats at K = 32 (3.5 times less), mean absolute error 0.134 against a predictive spread of 0.151 (0.121 / 0.167 at K = 2000), so the spread is honest.
- **Unchanged:** which lineages (`bench_sizes`, the production evidence), fitting rows only, the weight (11.46 Nc / N), the gradient to the generative parameters only, 64 practice lineages per step, the arms and the bars.

## D92 — A constrained growth law for the decoder: Chapman-Richards and CfC (user, 2026-11-13: "I am trying to constrain the shape of the missingness for incomplete lineages through a constrained form ... both are worth trying"; "how about preparing both"; recorded before any code)
**Why.** The decoder gives a free size increment per visit and the path is their running sum; time enters only as an input. Nothing constrains how a tree grew between visits or before its first record, which is where lineages are incomplete (D56: the time a tree reaches 1 in is set by growth no measurement constrains; E1 has been open since). A growth law constrains exactly that stretch.

**Two growth modes beside `flex`, chosen by `--growth` and recorded in the model's config. Everything else is unchanged** (encoder, prior, age, existence from size, design rule, hazards, subplot level, importance weights, exact age grid): they consume only the latent path D, H.
- **`cr`, Chapman-Richards in state form.** The step depends on the current size and the elapsed time only, never on age (the decoder still does not read z0; D70's rule that growth is not read as age stands). With u = (D / A)^(1/p): u(t + Δ) = 1 - (1 - u(t)) e^(-kΔ), D = A u^p.
  - Per visit, from the decoder state: the ceiling A_t = D_{t-1} + softplus(a_t) (so a tree is never above its ceiling and the path cannot decrease) and the rate k_t = softplus(·) per year. Shape p per species (learned embedding), shared by its trees.
  - Slot 0 keeps the free initial size. Height has its own parallel curve. Δ is the real interval in years.
  - Time-consistent: with fixed parameters, one step over Δ1 + Δ2 equals two steps (a verify check).
- **`cfc`, a closed-form continuous-time cell** (Hasani et al. 2022) between the decoder transformer and the growth outputs: x_t = σ(-f Δ) g + (1 - σ(-f Δ)) h with f, g, h from [x_{t-1}, decoder state at t]; increments = softplus(W x_t), path = running sum (monotone). Exact in the interval length, but with little shape prior: many settings fit the records and differ between them.
- **Disturbance:** the parameters are predicted per visit from that visit's context (codes, neighbour records through the subplot level), so they respond to a disturbance recorded there. A date inside the interval, with different regimes before and after, is not in D92: it is a subplot-level quantity and belongs to D91 stage B.

**Runs (fold 0, D90's setup, JAX, 60 epochs, checkpoints 12 / 24 / 36 / 48 / 60).** On the frame rules of the arm D91 adopts (else `d91_ref`'s): arm `cr` and arm `cfc`. Reference: that adopted D91 run (flex), already trained.

**Bars (as D91: paired plot bootstrap, 1,000 resamples, 3 scoring seeds, all held plots, instance rows).**
- **No harm vs the reference:** 95th percentile of (arm - reference) at most +0.002 Brier on E1, E2, E3, +1 % on size MAE, +0.05 yr on G1.
- **Gain:** the 5th percentile of the gain above 0 on E1 or on size MAE.
- **Adopt** an arm that passes both; if both arms pass, `cr` (the stronger prior) unless `cfc` beats it with a 5th percentile above 0 on E1 or size.
- **Reported, not bars:** size error by years between the hidden visit and the tree's first visible record, and by interval length; the share of trees at their ceiling; the fitted shapes p by species; time-consistency of `cfc` (one long step against two).
- **First, a diagnostic on D91's rows (no training):** `pool`'s size error against years back and interval length. If it does not grow with distance, a growth law has little to fix; the arms still run, and the reading goes with the result.

**D92 amendment 12 (2026-11-14; user, on the result: "I don't know why cft is adopted. cft is too loose (basically a new growth dynamics every visit). I thought cft, cr, and cfc are control only."): the script's "adopted" is not an adoption of a growth law.**
- **Why the script says it:** the adoption rule (D92, am. 3, 5, 8, 10; written by the assistant) walks all nine arms as candidates. It never marked `cr`, `cft` and `cfc` as controls, although the assistant had called `cr` "the control for `crx`" to the user. That is an error of the registration, not a finding.
- **What stands:** the measured table and readings below. `cft` in its trained form is this visit's rate times the elapsed years: as free per visit as `pool`'s increments, with time explicit. It is not a constrained growth law.
- **What D92 did not test:** the user's question, a rigid form that constrains incomplete lineages. The constrained arm escaped: `crx` changes its rate in every interval (median 5.1 in log rate, coded or not) and puts the split at zero, as am. 4 warned a free change might.
- **Pending the user:** the base for D94 and D93 (`d91_pool`, or `d92_cft` taken as an input-form change and recorded as such), and whether to register arms whose constraint cannot be escaped (strictly persistent parameters; a change allowed only at visits with a recorded event; the same in the time-true form).

**D92, measured (2026-11-14; fold 0, epoch 60, all 5,492 held plots, 3 scoring seeds, paired plot bootstrap against `d91_pool`; `out_d92/d92_compare.json`, read through the watcher): `cft` is adopted.**

| arm - `d91_pool` (5 %, 95 %) | E1 | size | E2 | E3 | verdict |
|---|---|---|---|---|---|
| `crx` | **+0.0034 (+0.0021, +0.0048)** | -2.0 % (-3.5, -0.5) | -0.0003 | -0.0004 | fails (E1 harm) |
| `crx_yr` | **+0.0028 (+0.0014, +0.0044)** | -2.2 % (-3.8, -0.8) | -0.0006 | -0.0001 | fails (E1 harm) |
| `cr` | -0.0033 (-0.0048, -0.0017) | -3.3 % (-4.8, -1.8) | -0.0005 | -0.0003 | passes |
| `cft` | -0.0039 (-0.0054, -0.0023) | **-5.1 % (-6.6, -3.7)** | -0.0006 | -0.0009 | passes; beats `cr`; **adopted** |
| `cftx` | -0.0033 (-0.0047, -0.0018) | -4.2 % (-5.6, -2.9) | -0.0004 | -0.0005 | passes; does not beat `cft` |
| `cftx_yr` | -0.0029 (-0.0043, -0.0015) | -3.0 % (-4.4, -1.5) | -0.0005 | -0.0002 | passes; does not beat `cft` |
| `cfc` | -0.0032 (-0.0044, -0.0020) | -2.2 % (-3.7, -0.7) | -0.0006 | -0.0001 | passes; does not beat `cft` |
| `cfcx` | -0.0047 (-0.0060, -0.0033) | -1.4 % (-3.1, +0.4) | -0.0006 | -0.0004 | passes (E1 only); does not beat `cft` |
| `cfcx_yr` | **-0.0049 (-0.0063, -0.0035)** | -4.9 % (-6.4, -3.5) | -0.0007 | -0.0005 | passes; does not beat `cft` |

- Levels of `d91_pool`: size 0.1341, E1 0.0491, E2 0.0822, E3 0.0239. G1 moves by at most 0.0012 yr in any arm.
- **What the registered readings show.**
  - **No arm uses a change point.** The trained split sits at the start of the interval in every split arm (median share of the interval before it: `cfcx` 0.0012, `cfcx_yr` 5e-05, `cftx` 6e-08, `crx_yr` 2e-07, `cftx_yr` 3e-15, `crx` 2e-21), in coded and uncoded intervals alike, and it does not follow the recorded year (correlation 0.004 in `cftx_yr`, 0.04 in `cfcx_yr`).
  - **`crx` is not a persistent regime:** it changes the log rate by a median of 5.1 in every interval, coded or not (99.99 % above 0.1), so it is `cr` with more parameters; `crx_yr` by 0.44.
  - **`cft` reduced to the simplest law true to time:** its state relaxes at a median rate of 75 per decade, i.e. at once, so growth is this visit's rate times the elapsed years, with no memory in the cell.
  - **The trained `cfc` cell is not a function of elapsed time:** one step against two half steps differs by 97 % at the median (`cft`: 3 %).
  - **Size error by years back** (under 6 / 6-11 / 11-16 / over 16; reference 0.092 / 0.124 / 0.192 / 0.249): `cft` -5.0 / -3.9 / -6.3 / -6.3 %; `cfcx_yr` -3.8 / -4.6 / -5.7 / -6.4 %; `cfc` -3.5 / -2.2 / -2.0 / -0.3 %; `cfcx` -2.5 / -2.5 / -1.8 / +5.5 %; `crx` +0.4 / -1.6 / -2.3 / -7.0 %.
- **Reading.** Tying growth to elapsed years is what helps, and the gain holds at every distance; nothing else in the cells is used. With a split at zero, `cftx` is `cft` (a zero-length part does nothing in a cell true to time), while `cfcx` is `cfc` with a second update of the state per visit that reads the previous visit's decoder state (in `cfc` a zero-length step still moves the state): more depth, not a change point.
- **`cfcx_yr` (user: "is it smuggling something?"): open.** It differs from `cfcx` only by the five year channels, used as inputs and not for the split. Of the size benchmark's lineages 49 % carry a dated treatment on some slot (86 % in planted stands, 34 % in natural ones), 87 % of them cutting, 27 % artificial and 17 % natural regeneration, 23 % site preparation; 38 % are dated before the tree's first record. So the channels can carry the stand's starting date, which is an estimated age in all but name and conflicts with the rule that estimated ages are never inputs. Against that reading: `crx_yr` and `cftx_yr` read the same channels and gain nothing on size. Test when the rows are copied back: `cfcx_yr` against `cfcx` by stand origin and by whether a dated treatment is on the lineage.
- **Follows:** D94 and D93 take `d92_cft` as their base.

**D92 amendment 11 (2026-11-14; the am. 10 code and a read of the `cft` code, before the arms run and before any `POST=d92`).**
- **`cft` read again: nothing found.** Shapes, the interval in decades with 0 on padding (no growth, the state holds), the first slot, Simpson's weights, the readings on the model's device, the weight transfer. Its decoder outputs are bit-identical before and after the split was added to the shared step (8 tensors on a fixed input).
- **Built as registered:** `--growth cftx` in both backends (the `cft` step applied to the two parts of the interval, plus one layer for the split); `cftx_yr` is `--growth cftx --evyr 1`. Default arms `crx crx_yr cr cfc cft cftx cftx_yr cfcx cfcx_yr`; `--compare92` walks the am. 10 order.
- **Checks:** verify 141 / 141 on the d92 frame (2 new: with the split at the start `cftx` is `cft` exactly; moving the split moves the later slots only; under one regime the split changes the growth by 5e-05 relative and the state by less than 1e-06); JAX against PyTorch PASS in 23 configurations; CV selftest PASS; a 900-plot stub of `cftx` and `cftx_yr` (JAX, 2 epochs), clean; and the bundle's own `run.sh` (`POST=d92`, CPU) on the reference and all nine stand-in arms: the start-up verifier, ten rescorings one after the other, the readings, the nine-arm comparison and `out/d92_compare.json`, exit 0, no traceback. Bundle nimiwae70_gpu_d92.tar md5 e88603a5d75e8849226d45f98d265924.

**D92 amendment 10 (2026-11-14; user: "have cft stuff also with x and x_yr to be run just like cr and cfc"; recorded before any code, before `cfc` or `cft` had any result and before any `POST=d92`): the time-true cell with a change point.**
- **`cftx`.** `cft` with one split s per interval (from the decoder's state at that visit, as in `crx` and `cfcx`). Up to the split the cell's state relaxes toward the PREVIOUS visit's target at the previous visit's rate (the regime so far); after it, toward this visit's. The growth is the integral of the rate over both parts. Because the cell is true to time, an unchanged regime makes the split immaterial (the state exactly, the growth to the quadrature error), as in `crx` and unlike `cfcx`. One split per tree and interval, shared by DIA and HT.
- **`cftx_yr`:** `cftx` with the recorded years as inputs (the `evyr` rule of am. 3).
- **Arms and adoption.** The order becomes `crx`, `crx_yr`, `cr`, `cft`, `cftx`, `cftx_yr`, `cfc`, `cfcx`, `cfcx_yr`; bars and the walk as am. 3.
- **Reported:** as `cfcx`: the split's distribution in coded and uncoded intervals; in `cftx_yr`, the split against the recorded year's position.
- **Known at registration:** as am. 8, plus `cr` at epoch 36 (size 0.1319 against `pool`'s 0.1343, E1 0.0447 against 0.0477, readings).

**D92 amendment 9 (2026-11-14; the am. 8 code, before the arm runs and before any `POST=d92`).**
- **Built as registered:** `--growth cft` in PyTorch and JAX (three layers: rate and target from the decoder's state, the growth rate from the cell's state; rates start near 0.95 in and 3.4 ft per decade). The bundle's default arms are `crx crx_yr cr cfc cft cfcx cfcx_yr`; `--compare92` walks the am. 8 order.
- **Checks:** verify 139 / 139 on the d92 frame (3 new: an interval of length 0 gives exactly no growth, where `cfc`'s cell grows 0.40 in over no time; a longer interval gives more; two steps over 0.3 and 0.4 decades equal one over 0.7, the state to 1e-07 and the growth to 9e-05 relative); JAX against PyTorch PASS in 21 configurations; CV selftest PASS; a 900-plot stub of `cft` (JAX, 2 epochs) through rescoring, the readings and `--compare92` with all seven arms, no error. In that stub one step against two half steps differed by 0.008 % at the median (`cfc`: 16 %).

**D92 amendment 8 (2026-11-14; user: "how do we enforce the first constraint on CfC?", the constraint being that no elapsed time gives no growth; recorded before any code, before `cfc` had started training and before any `POST=d92`): a cell that is true to time.**
- **Why.** `cr` has two properties that `pool` and `cfc` lack: no elapsed time gives no growth, and more time gives more. In `cfc` time enters only through a gate, sigmoid(-f Δ), which is 0.5 at Δ = 0 (the state still moves), and the increment softplus(W x) is added once per visit whatever the interval.
- **`cft`.** Per visit, from the decoder's state alone (not from the cell's state): a relaxation rate f = softplus(·) >= 0 and a target h = tanh(·), both of size 32. Over the interval the cell's state relaxes toward the target, x(s) = h + (x_prev - h) exp(-f s): the exact solution of a linear equation, so x(0) = x_prev and two steps over Δ1 and Δ2 equal one over Δ1 + Δ2. The size grows by the integral of a positive rate over the interval, increment = ∫_0^Δ softplus(W x(s)) ds, by Simpson's rule on x(0), x(Δ / 2), x(Δ). So Δ = 0 gives exactly no growth and no change of state, and growth increases with Δ. The first slot gives the initial size (free, as in `cr`) and starts the state at its target. Time in decades, as `cfc`. No split in this arm.
- **Arms and adoption.** The order becomes `crx`, `crx_yr`, `cr`, `cft`, `cfc`, `cfcx`, `cfcx_yr` (`cft` constrains the cell, so it comes before `cfc`); bars and the walk as am. 3.
- **Reported:** one step against two half steps (the state is exact; the size differs by the quadrature error only); the rate's and the relaxation's quantiles.
- **What was known when this was registered (readings, one seed, half the held plots, not bars):** `cr` against `d91_pool` at matched epochs: size 0.1397 (12), 0.1361 against 0.1349 (24), 0.1319 against 0.1343 (36); E1 0.0470, 0.0452 against 0.0481, 0.0447 against 0.0477; held-out bound about 0.03 higher throughout. `crx` and `crx_yr` behind `pool` on size at every checkpoint. The assistant's stated expectation, before any `cfc` result: `cfc` near `pool`, below `cr`; the user's: `cfc` above `cr`.

**D92 amendment 7 (2026-11-14; a read of the am. 5 / am. 6 code before the user runs it).**
- **Nothing found in the code.** Read again: the `cfcx` step in both backends, the readings (every tensor on the model's device), `--compare92`, the bundle's arm handling.
- **Run end to end as the user will run it:** the bundle's own `run.sh` with `POST=d92` (CPU) on seven stand-in runs of 900 plots and 2 epochs (the reference and the six arms): the start-up verifier and selftest, seven rescorings one after the other, the readings, the six-arm comparison and `out/d92_compare.json`, exit 0, no traceback. `PROBE=d92` was dry-run against the real `d91_compare.json`: six arms on `pool`'s frame rules; a finished arm returns "already done".
- **Purpose of the split (user, 2026-11-14: "This is a data completion model not a causal one. The point of predicting a split is to reduce the variance for the Chap-Rich and (potentially) CfC").** Without a split the law must absorb a disturbance as variation of its parameters over the whole interval; with one, the parameters before and after can each stay tight. The decoder reads all of a tree's visits, so the state before the split knows what is recorded later: that is intended in a completion model (the user earlier: "back ported from next record is fine"). This amendment first recorded it as a limit of the arms; that causal framing was a mistake of the assistant's and is withdrawn. The registered bars test the purpose: a gain on size or E1 against `d91_pool`, and `crx` against `cr`.
- **Not tested: the GPU.** The readings and the new laws have only run on CPU here; the same code ran on the user's GPU for `crx` training and its checkpoint scoring.

**D92 amendment 6 (2026-11-14; the am. 5 code, before the arms run and before any `POST=d92`).**
- **Built as registered:** `--growth cfcx` in PyTorch and JAX (the cell's five layers plus one for the split); `cfcx_yr` is `--growth cfcx --evyr 1`. The bundle's default arms are now `crx crx_yr cr cfc cfcx cfcx_yr`; a finished arm is skipped, so `PROBE=d92` again trains only the two new ones. `--compare92` walks the am. 5 order.
- **Checks:** verify 136 / 136 on the d92 frame (2 new: with `cfc`'s weights the first slot is `cfc`'s first slot and moving the split moves only the later slots; paths never decrease, hold on padded slots, do not read z0); JAX against PyTorch PASS in 20 configurations (`cfcx` with pool + nbfate, and with pool + nohand + event years); CV selftest PASS; a 900-plot stub of `cfcx` and `cfcx_yr` (JAX, 2 epochs) through rescoring, the readings and `--compare92` with all six arms, no error; a second start of a finished arm prints "already done" and returns.
- **Seen in the stub (no evidence about the real run):** the split sat near 0.27 with and without a recorded code; with the year inputs it did not follow the recorded position (correlation 0.06).

**D92 amendment 5 (2026-11-14; user, on seeing that `cfc` has no predicted change time: "prepare it, but I will run it before POST"; recorded before any code and before any `POST=d92`; `crx` had finished training and its checkpoint readings had been read, `crx_yr` was training): the cell with a change point.**
- **`cfcx`.** The cell of `cfc` with one split per interval. Per interval, from the decoder's state at that visit: a split s in (0, 1). The cell runs over s Δ with the decoder's state of the PREVIOUS visit as its input (the regime so far), then over (1 - s) Δ with this visit's state (which carries the codes recorded at it). The interval's increment is s softplus(W x_mid) + (1 - s) softplus(W x_t); the size after the first part is the simulated intermediate state. The first slot is one step, as in `cfc`. One split per tree and interval, shared by DIA and HT.
- **Unlike `crx`:** the cell has no parameters that persist, only its state, and it is not exactly consistent in time, so "no change means the split has no effect" does not hold here; the split is a free quantity. Recorded as a limit of this arm.
- **`cfcx_yr`:** `cfcx` with the recorded years as inputs (the `evyr` rule of am. 3).
- **Arms and adoption.** The order becomes `crx`, `crx_yr`, `cr`, `cfc`, `cfcx`, `cfcx_yr` (the split adds freedom to the cell, so `cfcx` comes after `cfc`); bars and the walk as am. 3.
- **Reported:** the split's distribution, in coded and uncoded intervals; in `cfcx_yr`, the split against the recorded year's position.
- **What was known when this was registered (readings, one seed, half the held plots, not bars):** `crx` at epoch 60 against `d91_pool`: held-out bound 2.053 against 2.050, size 0.1344 against 0.1320, E1 0.0494 against 0.0464, E2, E3 and E2 at fire instances better by 0.0003 to 0.001.

**D92 amendment 4 (2026-11-13; the am. 3 code, before any D92 run).**
- **Built as registered:** `--growth crx` in PyTorch and JAX; the frame rule `evyr` (`--evyr 1`), which appends the five channels after the neighbour fates; `nimiwae92_frame.py` builds the frame `d92` = `d90` plus `ev_d_yr`, `ev_d_cont`, `ev_t_yr` (every d90 column and row unchanged, checked as whole rows; 6,943,790 rows). Of 479,567 subplot visits 46,701 carry a dated disturbance, 15,279 a continuous one and 71,362 a dated treatment.
- **Details fixed in code:** the tree's log rate and log ceiling excess come from the decoder's state at its first slot (start: 0.05 / yr; 5 in and 20 ft above the initial size); rate clamped to exp(-9..0.7) per year, excess to exp(-5..6); the change adds to both and persists; the ceiling used is never below the current size plus 0.001; the split is one per tree and interval, shared by DIA and HT.
- **Found while testing: the verifier's synthetic fixture had intervals of length 0,** so the D92 path checks of am. 1 / am. 2 for `cr` ("never decrease, hold on padded slots") ran with no time passing. The fixture now has its real intervals; `cr`, `cfc` and `crx` pass with time passing. (The round-off test over random steps and the equivalence test were not affected.)
- **Bundle:** `PROBE=d92` runs the arms of `D92_ARMS` (default `crx crx_yr cr cfc`) one at a time and needs the d92 data; `POST=d92` compares the arms present with the am. 3 order. The d90 rules build identical tensors from the d92 frame (66 tensors on 120 plots), so D91 runs and `POST=d91` work on it unchanged.
- **Checks:** verify 134 / 134 on the d92 frame (4 new: no change means the split has no effect, to 9.5e-07; a change has; the channels' positions on a constructed frame; the widened inputs); JAX against PyTorch PASS in 18 configurations (`crx` with pool + nbfate, and with pool + nohand + event years); CV selftest PASS; a 900-plot stub of `crx` and `crx_yr` (JAX, 2 epochs) through rescoring, the readings and `--compare92` with all four arms, no error; the adoption order on constructed rows (incumbent replaced by a better later arm, not by a worse one, a failing arm ignored).
- **Seen in the stub (2 epochs, 900 plots; no evidence about the real run):** the model already used the change in most intervals, coded or not (65 to 86 % above 0.1 in log rate). The registered reading will show whether a trained model keeps it for recorded events; if not, the change needs a prior, which would be a new registration.

**D92 amendment 3 (2026-11-13; user: "with structured growth ... the growth is now unconditional between two visits, ie it will have to account for disturbances just as a variation of normal growth ... if we can backport disturbances (either explicitly if dates in TRT or DSTRB are available, but careful, maybe not reliable) ... growth can have two different modes before and after"; "yes, register it and build it"; recorded before any code): a Chapman-Richards arm with persistent parameters and one change point per interval.**
- **Why.** In `cr` the ceiling and the rate are predicted afresh at every visit, so a disturbance can only show as one blended regime over the whole interval, and nothing ties one interval's growth to the next. Two modes mean something only if the mode before the event is the tree's own regime from the interval before.
- **`crx`.** Per tree, from the decoder's state at the first slot: a rate k and a ceiling A = initial size + exp(e), both for DIA and for HT, kept for the tree's life. Per interval, from the decoder's state at that visit: a split s in (0, 1) and a change (in log k and in e), zero at initialisation. The step runs Chapman-Richards with the regime so far over s Δ, applies the change, and runs the new regime over (1 - s) Δ; the new regime carries on into the next interval. The size at the split is the simulated intermediate state. A ceiling is never below the current size. With no change the split has no effect (the step composes exactly). Shape p per species as in `cr`. The decoder still does not read z0.
- **Recorded years as inputs (`evyr`, a frame rule; arm `crx_yr`).** FIADB v9.4: DSTRBYR1-3 "the year in which disturbance ... is estimated to have occurred", 9999 "if the disturbance occurs continuously over a period of time" (2.5.38); TRTYR1-3 "estimated" (2.5.44). They are crew estimates, as MORTYR, so they are never a fixed date: they enter as five input channels per slot and the model decides what to do with them. Measured in R4 (forested conditions with a first code): disturbance 24,691, of which 62 % dated, 20 % continuous, 17 % without a year; treatment 32,280, 73 % dated; of the dated ones on remeasured conditions 96.8 % and 93.4 % fall in (previous visit year, visit year]; 16 % of disturbance years equal the visit year and 23 % the year before. Fire and weather are always dated; insects, disease and animal damage mostly continuous.
  - Channels per slot: a dated disturbance on the subplot (0 / 1), its position in the slot's interval (the year's middle, as a fraction of (previous slot date, slot date], clipped to [0, 1]), the area share with a continuous disturbance, a dated treatment (0 / 1), its position. The first slot has no interval: all 0.
  - Which entry, when a subplot visit has several dated ones: the forested condition with the largest share of the subplot, then the entry number (1 before 2 before 3: FIA's order of importance), then the lower CONDID. Disturbance and treatment separately.
- **Arms and bars.** `crx` and `crx_yr` join `cr` and `cfc`, each against the adopted D91 run with the registered no-harm and gain bars. **Adoption, replacing the two-arm rule:** walk the order `crx`, `crx_yr`, `cr`, `cfc` (most constrained first; `crx_yr` after `crx` because it needs more inputs); the first arm that passes is the incumbent; a later passing arm replaces it only if it beats it with a 5th percentile above 0 on E1 or size.
- **Reported:** the split's distribution; the size of the change in log k, in intervals with a recorded disturbance or treatment code against those without (the change is free, so this shows whether the model spends it on recorded events); in `crx_yr`, the predicted split against the recorded year's position.
- **Not in this arm:** a date shared by the trees of a subplot (each tree has its own split; stage B), deaths placed at the split (ends stay per slot), dead trees' recorded sizes as evidence of the date (not verified against the guide), the allometric law and the cell with two sub-steps.

**D92 amendment 2 (2026-11-13; second read of the D92 code, before any D92 run).**
- **Found: the Chapman-Richards step could step down by float32 round-off.** Written as 1 - (1 - u) e^(-kΔ), it cancels when u or kΔ is small: over 2 million random steps 0.18 % came out below the starting size (worst 6e-6 in log size, past the 1e-6 tolerance of the no-decrease bar P1 on 5 in 10 million), and the result was off by up to 0.14 % where the size is a tiny share of its ceiling. Now u + (1 - u)(1 - e^(-kΔ)) with `expm1`, and the result floored at the starting size: the same law, no step down and none above the ceiling in 500,000 random steps (a new verify check; the path checks now require exactly no decrease). Both backends; no D92 model had been trained.
- **Read again and left as is:** the interval is real years in `cr` and decades in `cfc`, 0 on padding (the path holds); neither law reads z0; the subplot-level hand inputs that `nohand` zeroes do not include the interval; the resume fingerprint carries the growth law on both backends; weights go JAX to PyTorch for scoring with the new modules (the stub's scored shapes had moved off their start); `compare92` signs (gain = reference - arm; `cfc` against `cr`); am. 4 of D91 is not applied to D92 (reference and arms share a backend).
- **Checks:** verify 130 / 130, equivalence PASS (16 configurations).

**D92 amendment 1 (2026-11-13; the code, before any D92 run and before the D91 verdict).**
- **Built as registered,** in PyTorch (`nimiwae56.cr_step`, the `growth` argument through `nimiwae70`) and in JAX (`nimiwae_jax`), `--growth flex|cr|cfc` (default `flex`; recorded in the model's config and in the resume fingerprint). `cr`: rate from the decoder state through softplus (starts near 0.05 / yr), shape p = exp of a species embedding clamped to [0.37, 4.5] (starts at 1.65), ceiling = previous size + softplus + 0.001. `cfc`: a state of 32, time in decades.
- **Readings (as registered), written by `--rescore91` beside the instance rows (`readings92_e60.json`) and carried into `d92_compare.json`:** size error by years back to the first visible record and by years to the next record (columns `yrs_back`, `yrs_next` on the size rows; rows without them are rescored, so the registered diagnostic on D91's arms comes out of `POST=d91` from this bundle on); for `cr`, the share of the gap to the ceiling closed per step, the share of steps closing more than 95 % and the shapes of the 15 most common species; for `cfc`, one step against two half steps. The model readings use latents drawn from the prior on 20,000 held trees.
- **Bundle:** `PROBE=d92` trains `cr` and `cfc` on the frame rules of the arm D91 adopted, one at a time (`P_D92` for more); `POST=d92` rescores them and the D91 base run one at a time and writes `out/d92_compare.json`. If D91 left an arm undecided (am. 4 below), both stop until `D92_BASE` is set. `POST=d91` now rescores one run at a time (`P_POST` for more): four at once on one card was never measured.
- **Checks:** flex decode identical to the commit before (8 outputs); verify 129 / 129 (4 new: step consistency, monotone and held paths for both laws, z0 not read, config round trip); JAX against PyTorch PASS in 16 configurations, `cr` and `cfc` with the subplot level and neighbour fates among them; CV selftest PASS; a 900-plot stub of a flex reference, `cr` and `cfc` (JAX, 2 epochs) through rescoring, the readings and `--compare92`, no error; the am. 4 statuses on constructed rows (inconclusive, fail).

**D91 stage A, measured (2026-11-13; fold 0, epoch 60, all 5,492 held plots, 3 scoring seeds, paired plot bootstrap; `out_d91/d91_compare.json`, read through the watcher): `pool` passes and is adopted; `pool_nf` fails the E1 no-harm bar.**

| arm - `d91_ref` (5 %, 95 %) | E1 | E2 | E3 | size | E2 fire | E3 neighbours gone | G1 |
|---|---|---|---|---|---|---|---|
| `pool` | +0.0005 (-0.0007, +0.0017) | -0.0017 (-0.0019, -0.0014) | +0.0006 (+0.0001, +0.0010) | -6.3 % (-7.9, -4.7) | -0.0034 (-0.0046, -0.0022) | +0.0006 (+0.0002, +0.0010) | +0.0001 yr |
| `pool_nf` | **+0.0018 (+0.0004, +0.0031)** | -0.0020 (-0.0022, -0.0018) | -0.0004 (-0.0007, -0.0001) | -3.4 % (-5.1, -1.5) | -0.0033 (-0.0045, -0.0022) | -0.0004 (-0.0007, -0.0002) | +0.0001 yr |
| backend reading (PyTorch `d90_nbfate` - `d91_ref`) | +0.0007 (-0.0004, +0.0019) | -0.0002 | +0.0000 | +0.6 % (-0.9, +2.1) | -0.0014 (-0.0023, -0.0006) | +0.0000 | +0.0005 yr |

- Levels of `d91_ref`: E1 0.0486, E2 0.0839, E3 0.0233, size 0.1431, E2 fire 0.1071, E3 neighbours gone 0.0198, G1 8.427 yr. 273,970 instances, all scored by every run.
- **`pool`:** every no-harm bar met; gains on size and on E2 at fire instances. Adopted by the registered rule (the only arm that passes).
- **`pool_nf`:** E1's 95th percentile is +0.0031 against the +0.002 margin. E1 is not inconclusive: the backend reading stays inside the margin on it (am. 4). It fails.
- **Inconclusive bar (am. 4): size only** (the backend reading reaches +2.1 %, past +1 %). It decided nothing: both arms improve size.
- **What `pool` gives up:** the cause scores are slightly worse than the reference (E3 +0.0006, E3 where neighbours are gone +0.0006, both intervals above 0, inside the +0.002 margin), where `pool_nf` improves them (-0.0004). The hand-built neighbour fates carry cause information that the pooled records do not fully replace; the registered bars accept the loss.
- **Corrections to the readings reported before the verdict:** the size gain is 6.3 % on all held plots and three seeds, not the 11 % of the training hook's half sample and single seed; and `ref`'s E1 (0.0451 in the hook) is 0.0486 here, so the E1 gap between the backends was scoring noise of the half sample.
- **Follows:** D92 runs on `pool`'s frame rules (`--d90 1 --pool 1 --nohand 1`) with `d91_pool` as its reference; the layer (`LAYER=ga`) takes `d91_pool`.

**D91 amendment 7 (2026-11-13; fourth read, before the user's `POST=d91`).**
- **Nothing found in the scoring path.** Read again: `--rescore91`, the instance rows, `--compare91` with am. 4.
- **Run end to end as the user will run it,** with the bundle's own `run.sh` (`POST=d91`, CPU) on four stand-in runs of 900 plots and 2 epochs each: a JAX reference, the stub `pool`, a JAX `pool_nf` and a PyTorch reference, on the d92 data. The start-up verifier and selftest, four rescorings one after the other, the comparison and `out/d91_compare.json`: exit 0, no traceback. (The stand-ins are noisy, so every bar came out inconclusive and both arms undecided: the am. 4 path.)
- **The real `d90_nbfate` model** scores the same under this code and the d92 data as before them (stub plots; E1, E2, E3 and size equal to four digits on each of the three seeds).
- **Watcher:** it published only the adopted arm's name, so an undecided outcome read as no verdict. It now shows each arm's status, the undecided arms and the inconclusive bars, and serves the whole comparison under `compare` in `data.json`.
- Bundle nimiwae70_gpu_d92.tar md5 8f66ee6092b0861bfaaf6cf52a33abfa.

**D91 amendment 6 (2026-11-13; third read of the bundle before the user's run: resuming).**
- **Found: a resume of the very same setup could be refused.** The constants calibrated before training (the D74 coupling, D76 eps, D85 rho and tail) are recomputed at every start and compared exactly with the saved run's. Between processes they differ in the 11th digit now and then (seen on a 900-plot stub: delta -0.07563713629358675 against -0.07563713629824567), and the resume then stopped with "saved by another setup". A resume that was accepted had bit-equal constants, so no accepted resume was affected.
- **Now:** fingerprints compare floats to 1e-6 relative (everything else exactly), and a resumed run uses the saved run's constants, not its own recomputation, so it continues the saved run. Both backends.
- **Tested (stub, JAX, subplot level + neighbour fates, CPU):** a state saved by the previous bundle's code (f61d3bc) resumes under this code; a run stopped after epoch 1 and resumed gives the same loss, batch and noise key at each of its 16 steps as a straight run (identical to the last digit).
- **Not bit-reproducible, and not made so:** two separate starts of one setup can differ in those constants by round-off, which a young model (effective sample size near 1) amplifies; and on the GPU the redone epoch 24 of `d91_ref` (after the out-of-memory stop) logged a loss of -0.74782 against -0.74770 the first time. Both are far below the backend reading and the bars. `d91_ref` stands.
- **Checks:** verify 130 / 130, CV selftest PASS; the real `d90_nbfate` model through the new rescoring on the stub's plots, no error.

**D91 amendment 5 (2026-11-13; GPU memory, after the out-of-memory stop at the epoch-24 scoring with `P=2`).**
- **Cause, corrected:** am. 3's estimate (about 7 GB per arm) missed that JAX reserves 75 % of the card when it starts; the `pool` process held 17 GB of 24.5 GB whatever it used, and the PyTorch scoring in the other arm had no room.
- **Changes:** JAX takes memory as it needs it (`XLA_PYTHON_CLIENT_PREALLOCATE=false`, set before JAX is imported; the environment can override it); the scoring hook releases PyTorch's cached memory when it ends; a run prints the card's free memory and does not start below 10 GB free (`NIMIWAE_MIN_FREE_GB`).
- **Not tested here:** this machine has no GPU. A one-epoch CPU run through the changed code is clean; the three changes act only on a GPU. `P=1` stays the recommended setting until a `P=2` run is seen to hold.

**D91 amendment 4 (2026-11-13; user: "yes, register it"; before `d91_ref` finished training and before any `POST=d91`): a no-harm bar that the backend reading itself moves past is inconclusive.**
- **Why.** The backend reading compares the same setup trained twice (`d91_ref` with JAX, `d90_nbfate` with PyTorch). If its 5 / 95 % interval on a no-harm measure reaches past that measure's margin in either direction (+-0.002 Brier on E1, E2, E3; +-1 % size; +-0.05 yr G1), the margin is within retraining noise and a failure on it says nothing (D90 am. 3 was such a case).
- **Rule.** Such a bar is listed as inconclusive. An arm that meets every bar passes as registered. An arm whose only failed no-harm bars are inconclusive ones (and that has a gain) gets the status `inconclusive`: the script does not adopt it, and the decision goes to the user with the numbers. An arm that fails any other bar fails. Without the PyTorch run's rows there is no reading and the bars stand as registered.
- **Not changed:** the margins, the gain bars, the tie rule between `pool` and `pool_nf` (applied only to arms that pass).

**D91 amendment 3 (2026-11-12; third read of the stage A code, before any D91 run; and a correction).**
- **Correction to commit e0545ee:** its message says "one JAX epoch with D85 on (3,200 plots) clean". That run had failed: D85's calibration needs 500 coded misses and the sample had too few (a sample-size limit, not a code error). The message was written before the result was read.
- **The D85 path in the JAX trainer, rerun on 5,277 plots (2,500 chosen for coded misses):** rho calibrated on 2,704 coded misses (0.405), the lower tail (N 1.000, P pooled 0.991), then one epoch of the `pool_nf` setup on 209,677 trees (410 steps, 198 s on the CPU), the monitor curve and the completion scoring through the PyTorch hook, no error. The hook's age scoring was still running on the CPU when this was written.
- **Third read: nothing new in the model or the data handling.** Checked again: no benchmark copy reads its own hidden records; the fire and neighbour-gone subsets come from the data and are the same across arms; neighbours never cross plots; the subplot state reaches the proposal (and the flow's context) and the decoder, never the age prior; a closed sapling's graduate under a new number is a legitimate neighbour.
- **Two small fixes:** `--rescore91` redoes rows older than their checkpoint (a retrained arm would have kept stale rows); the record-table id fits 31 bits (it is copied to int32 arrays for JAX, where it is unused).
- **GPU memory (user: one RTX A5000, 24.5 GB).** JAX keeps the whole frame on the GPU: about 2.2 GB (`ref`), 3.6 GB (`pool`) and 4 GB (`pool_nf`) for 923,166 fit trees, plus about 3 GB each in training (D90's PyTorch peak was 2.95 GB) and the scoring peaks at checkpoints. Three arms at once come near the card's limit, so the run is started with `P=2`: two arms, then the third. Training resumes per epoch after any stop.
- **Checks:** verify 125 / 125, CV selftest PASS, equivalence PASS (14 configurations), JAX stub of the three arms with rescoring and `compare91` clean. Bundle nimiwae70_gpu_d90.tar md5 80e9ecff15bd44ff46b3b3428aafcf56.

**D90 amendment 4 (2026-11-12; user: "adopt nbfate"): neighbour fates are adopted by the user's decision, overriding the registered E1 no-harm bar.** Recorded as an override, not as a pass: the bar was missed by 0.0003 on one scoring seed; am. 3 measured the difference at -0.0012 pooled (5 / 95 %: -0.0024 / +0.00001) with a scoring-seed sd of 0.0013, and both primary bars passed. The Georgia layer is built from `out/d90_nbfate` epoch 60 (`LAYER_RUN=out/d90_nbfate LAYER=ga`). The production model, when the user releases it after the viewer check, trains with `--d90 1 --nbfate 1`. Lesson for the next registration: every bar gets a paired bootstrap and several scoring seeds, with instance rows saved.

**D90 am. 3 measured (2026-11-12; POST=d90e1, FIA/nimiwae_r8/out_d90/d90_e1.json): the E1 harm is NOT established.** `nbfate - frame` E1 Brier at epoch 60, seed-averaged, paired plot bootstrap 5 / 95 %:
- **Scored plots (3,307 instances, 888 plots):** +0.0002 (-0.0013 / +0.0016). By scoring seed: +0.0006, -0.0012, +0.0012 (sd 0.0013). The scoring seed alone moves the difference by four times the 0.0003 by which the bar was missed.
- **Unused held plots (3,561 instances, 951 plots):** -0.0025 (-0.0043 / -0.0006); `nbfate` better on all three seeds.
- **Pooled (6,868 instances, 1,839 plots):** -0.0012 (-0.0024 / +0.00001).
- **Reading as fixed:** harm not established; D90's registered verdict (`nbfate` not adopted) is unchanged by this. Adopting `nbfate` is the user's explicit decision or needs a confirmation on another fold. The "candidate" explanation (pre-debut slots) has nothing left to explain.

**D90 amendment 3 (2026-11-12; user: "yes"; after the measured result, so it cannot change the verdict): how noisy is the E1 difference.**
- **Why:** the two primary bars used a paired plot bootstrap; the no-harm bars are point estimates on one fold, one scoring seed and 3,307 E1 instances. `nbfate` missed E1 by 0.0003. The checkpoints at 48 and 60 are the same run, so they are not independent evidence that the gap is real.
- **Run (`POST=d90e1`, no training):** both arms' epoch-60 checkpoints; E1 instance rows on the held plots the run scored and on the held plots it never scored (`--score-frac` left out half); 3 scoring seeds each.
- **Reported (`out/d90_e1.json`):** `nbfate - frame` E1 Brier per part and pooled, per seed and seed-averaged, with a paired plot bootstrap (1,000 resamples).
- **Reading, fixed now:**
  - pooled 5th percentile above 0: the harm is real; a targeted fix is worth a run;
  - otherwise: the harm is not established. D90's verdict stays as registered either way. Adopting `nbfate` would then be the user's explicit decision or need a confirmation on another fold with bars set beforehand.
- **Found in review, fixed:** the end benchmark hid a tree's records by `slot_kind = 'real'` only, so a measured closure after the hidden interval would stay visible under the rule. No tree is affected in this frame (0 of 45,866 closed TRAIN trees have a third live record); `bench_end` now clears `d90_meas` / `d90_cut` from the instance visit on.
- **Corrections to earlier statements:**
  - "the D90 rule cannot change the calibrations" was wrong: eps and rho are identical to D86's, but the planted age-tail width moved 0.691 -> 0.701 and the coupling shifts moved slightly (a measured closure changes a tree's growth rate).
  - am. 2's cause is now measured: with the trained `frame` model, closed trees have a median `ess_k` of 297 (16 trees, 4 plots; D86 at inference: 1.6). Tree 13_1_179_28 4-3 stays at 3.5-4.6 in both trained models.
  - Tree 4-3 at 2011, K 2000: `frame` death 0.17 / cut 0.65; `nbfate` death 0.98 / cut 0.00.
**Am. 13 (2026-11-15): the growth readings of this decision were taken at latents the model does not use (z from N(0, 1) instead of the model's prior p(z | statics)) and are withdrawn until `POST=d92` is rerun with the corrected reading; the bars and the verdict are not affected.** Details, what rested on them and the fix: D95 am. 2.

## D90 — Closed saplings, neighbour fates and one candidate set per tree (user, 2026-11-11: "yes, register it and build it"; recorded before any code)
**Found in the Georgia viewer (D88), plot 13_1_179_28 tree 4-3.** A 1.0 in loblolly in 1999. It was closed RC8 at the 2006 microplot move, measured 3.2 in. A 2008 fire (DSTRBCD 30, STDAGE 25 to 3) killed all 11 trees on subplot 4, AGENTCD 30 in 2011. No loblolly debuts there afterwards. NIMIWAE completed it to 6-17 in, with P(gone by 2011) 1.5 % (K 2000 on the CPU: about 4 %). Three causes:
- **D65 deferred, never applied.** D65 am. 14 left am. 1's no-candidate signal and am. 2's sized closure to "the NIMIWAE retrain". No later decision picked them up. The frame carries `s0_dia` / `s0_ht` / `s0_kind`, but the model never reads them (pipeline_audit F10 checks only that they are filled). After a procedural closure every slot is `ignore` (nimiwae56 am. 5).
  - In the Georgia layer, 3,805 of 11,314 closed saplings (34 %) are completed to 5 in or more.
- **No neighbour input.** Nothing links a tree's fate to its neighbours' recorded fates. The subplot's fire code reaches the hazard as a covariate, and an emptied subplot is read mostly as cutting: after a closure, burned and emptied slots are 13 % death and 57 % cut.
- **Too few importance draws, three separate draw sets.** At K 100 the per-slot median, the lineage draws and the age quantiles each came from their own draws. For 25 % of the 149,801 trees with slots after their last record, the median at the final slot lies outside the range of their own draws. For tree 4-3 the 9 draws were 3 distinct paths.
  - Across three seeds at K 100, the 2022 median moves 6.8-10.3 in. At K 2000 it is 7.3-8.3 in.

**Items.**
1. **A sized closure is a measurement (D65 am. 2).**
   - Which slot: the tree's first status-0 event after its last live record, when it is `sized` (DIA, HT).
   - That slot becomes a measured slot: DIA and HT as recorded, existence true. It is then the tree's last record.
   - It stays out of the curated live tables (one list per visit, D65 am. 14) and out of every benchmark truth (benchmarks hide `slot_kind = 'real'` records only).
2. **The graduation cutoff (D65 am. 1, with am. 5's bar).**
   - Scope: sized closures at a microplot move (`procedural_breaks.is_microplot_move`) under 4 in.
   - Candidates: `retally_audit.py`'s own rule, imported rather than copied:
     - same-subplot, same-species subplot debuts (first record of a chain, ≥ 5 in, dead ones unless RC 4);
     - growth 0-0.6 in/yr from the closure size, and height not more than 5 ft lower for live debuts;
     - assigned one-to-one per subplot with am. 5's size prior, through visit +k.
   - Rule: at visit +k (k = 1, 2, 3), a sapling with no link in (move, +k] gets a `cutoff` slot at the design's subplot level (`thr_subp`). P(sampled) is the subplot's forested share, and D76 / D85's miss terms apply as on any cutoff slot.
   - Stays `ignore`:
     - a sapling linked at any k' ≤ k (it may live on under the new number);
     - visit +4 and later (untested);
     - closures of 4 in or more (above am. 5's 0.05 hidden-graduate bar);
     - unknown closures and unrecorded saplings (no size).
3. **One list per visit in stand totals (D65 item 3).** A tree closed or left unrecorded at a microplot move is `old_list` from the move on. `nimiwae56.stand_totals` leaves those slots out; per-tree products keep them.
4. **Neighbour fates, a new input.**
   - Opt-in per model (`nbfate` in the vocabulary and config); the D86 checkpoint does not read it.
   - Population: the subplot's trees alive at the subplot's previous visit (curated live records).
   - Outcomes, from each tree's record at this visit:
     - live;
     - first dead or cut record (closure dead records included; re-records and misrecorded deaths excluded);
     - a sized closure counts as live;
     - no record or an unknown closure: not counted.
   - Channels, 12 per slot. Shares of the counted trees recorded at this visit, separately for trees below and at or above `thr_subp` at the previous visit:
     - dead by fire (AGENTCD 30);
     - dead by weather (50);
     - dead biotic (10, 20, 40);
     - dead other (60, 70, none);
     - cut (STATUSCD 3 or AGENTCD 80);
     - plus log1p(counted trees) for each size group.
   - Leave-one-out: a tree's own outcome never enters its own slot, as `comp` leaves out its own basal area.
   - Placement: appended after the existing covariates, so their indices are unchanged.
5. **Products use one candidate set per tree.**
   - One `AgeGrid` per batch gives the age quantiles, the slot summaries and the lineage draws from the same weights over (grid age, draw). They agree by construction, and the cost is two grid passes instead of four.
   - K defaults to 2000, and the batch size scales down with K.
   - Each tree's effective number of draws is saved (`ess`; `ess_k` over the draws of the rest of z).

**Runs.**
- **Frame d90:** d80 plus items 1-4 (`nimiwae90_frame.py`, local; data prep, no fitting).
- **LAYER=ga v2 (now):**
  - model: D86 `alltrees` epoch 60 (no item 4), with items 1-2 at inference and item 5, K 2000;
  - output: `out/layer_ga_d90`, then the three Forest Explorer DBs rebuilt from it;
  - the user checks it; the production model still waits for that check.
- **PROBE=d90 (CV):**
  - setup: fold 0, D86's (Q flow, D74 D76 D85, every fit tree, default network, Schedule-Free), 60 epochs, checkpoints 24 / 36 / 48 / 60;
  - arm `frame`: items 1-2 in training;
  - arm `nbfate`: items 1-2 plus item 4;
  - reference: `out/d86_alltrees` (d80 frame).

**Bars (epoch 60, pre-registered).**
- **`frame` vs `d86_alltrees`, no harm:**
  - E1, E2 and E3 Brier not worse by more than 0.002;
  - size MAE ratio ≤ 1.01;
  - G1 not worse by more than 0.05 yr.
  - The benchmark trees and truths are the same; only closed saplings' inputs change. The count of held trees whose frame changed is reported.
- **`nbfate` vs `frame`, primary:**
  - E2 on fire instances (bench_end instances whose end slot has `dst_s30` ≥ 0.5) improves;
  - E3 on instances where at least half the counted neighbours were recorded dead or cut improves;
  - "improves" means the 5th percentile of a paired plot bootstrap (1,000 resamples) of (frame − nbfate) Brier is above 0.
  - The same no-harm bars as above, against `frame`.
- **Product checks, verify on the layer:**
  - at cutoff slots, at most 5 % of (slot, draw) pairs exist at or above `thr_subp` (5 % = the label-noise cap, RHO_MAX);
  - the per-slot median lies within its draws' range (±5 %) at 99 % or more of imputed slots;
  - every sized closure's DIA is kept exactly.
- **Reported, not bars:** tree 4-3's posterior; the fire / cut split of emptied subplots.

**D90 amendment 1 (2026-11-11; while building, before any result): the slots of the median bar.** "The per-slot median lies within its draws' range" is measured at imputed in-span slots where all 9 draws exist. With only 2 or 3 existing draws, even exact sampling puts the median outside their range about 25 % of the time; with 9 it is about 2 x 0.5^9 = 0.4 %. The 99 % level and the ±5 % tolerance are unchanged. `nimiwae90_check.py` implements the three product checks; the fire / cut split is measured at cutoff slots whose counted neighbours were at least half recorded dead by fire.

**D90 amendment 2 (2026-11-11; measured while building): the layer comes from a model trained with the rule, not D86 at inference.** On 6 Georgia plots with D86 epoch 60, the d90 frame and the rule at inference (K 2000; `nimiwae90_check.py`), the effective number of draws over the rest of z (`ess_k`) was median 1.6 for the 13 closed trees (all 13 below 10) against 897 for the other 221. Tree 4-3 alone was 2-3. D86's encoder never saw a closure measurement, so almost none of its proposals pass through it: these posteriors rest on one or two draws. The rule did what it should (tree 4-3 gone by 2011 in every draw, closures kept 13 / 13, median inside the draws 11 / 11), but the run "LAYER=ga v2 now with D86" is dropped. `LAYER=ga` now takes the D90 arm that `compare90` chose (`nbfate` if adopted, else `frame`), epoch 60, unless LAYER_RUN says otherwise; the closed-tree `ess_k` is reported again on that layer.

**D89 withdrawn (2026-11-11, user: "forget about MAR then"; not run).** P(R | X) is FIA's fixed design rule: nothing in it can be maximised, and it cannot separate imputed small saplings from observed ones (microplot saplings are below the subplot limit too); MAR would drop the true "below the limit" information (D55: basal area 1.29). The `--censor` setting and its verifier checks stay in the code; `PROBE=d89` is not to be run.

## D89 — The MAR arm again, on today's model: default and deep networks (user, 2026-11-11: "worth running an alltree normal vs deep comparison with MAR"; recorded before any run)
**Why.** D55 (VAL, 150k trees, 4 epochs, an early model) found MAR worse than the known design rule on sizes (MAE 0.255 vs 0.198), basal area (ratio 1.29 vs 1.09) and E1. Much has changed since (ages, anchors, D76 / D85, the flow, all trees, 60 epochs), and the user's criterion is now indistinguishable imputations, judged on draws.
**Arms (fold 0, D86's setup otherwise):** `alltrees` (default network) and `deep` (4 + 4 layers) with `--censor mar`: the FIA design-rule term is dropped (no "tallied, so >= limit", no "sampled and unrecorded, so < limit", none of D76 / D85's miss terms, which sit inside it, and in the size benchmark no "it was below the limit" at withheld records). Existence labels, the birth gate, anchors, measurements and the age prior (with the D85 lower tail) stay. Q = flow, D74, D76 / D85 flags as D86 (their calibrations run; their terms are inert under MAR), every fit tree, PyTorch, 60 epochs, checkpoints 24 / 36 / 48 / 60. Bundle mode `PROBE=d89`; out/d89_{alltrees,deep}. Compared with D86's known-rule `alltrees` and `deep` (same fold, seed and epochs).
**Code:** `censor` is a model setting (NIMIWAE70, make_model, model_from_cfg, train, `--censor`; recorded in the cfg, so the fingerprint and the checkpoint carry it; `q.json` only off the default). Verifier 104 / 104 (the default is the known rule; a MAR model is rebuilt as MAR; MAR weights ignore the tally limit while the known rule's depend on it); one MAR epoch through the CV driver on 150 plots trains, scores, saves and reloads as MAR.
**Rule (pre-registered; scored where the checkpoints are, fold 0's held size benchmark; the bounds are NOT comparable across the two arms, MAR has one term fewer):**
- **Primary, indistinguishability (the user's criterion), from posterior draws** (`nimiwae70_sizediag.draw_scores`: 50 coherent lineage draws per tree, K 300, the mean of seeds 0 and 1): CRPS on log DIA; the PIT's largest deviation from uniform (KS over deciles); the total-variation distance between the drawn and the true DIA-class shares (classes < 2, 2-3, 3-4, 4-5, >= 5 in, plus draws in which the tree does not exist).
- **MAR is preferred over the known rule, network by network, at epoch 60** if its CRPS is lower by at least 2 % AND neither its PIT deviation nor its class-share distance is higher; **and no harm:** E1, E2, E3 not worse by more than 0.002 (the CV's single-draw scores, noted as such), G1 not worse by more than 0.05 yr, the median size MAE at K = 1,000 (mean of seeds 0-4) not worse by more than 2 %. Otherwise the known rule stays. The other checkpoints are reported.
- **Expected (written before the run):** without the "below the limit" knowledge, MAR's draws should cross 5 in at withheld records more often than the known rule's 5.0 %, and its sizes should drift up (D55: basal area 1.29).
- **Known-rule baseline (alltrees e60, seed 0):** CRPS 0.105; PIT deciles 0.193 / 0.089 / 0.098 / 0.074 / 0.083 / 0.108 / 0.092 / 0.070 / 0.083 / 0.111 (KS 0.093: the bottom decile holds 19 %, the lower tail is too thin); class shares draws vs truth < 2 in 8.4 / 10.3 %, 2-3 15.0 / 14.4, 3-4 24.9 / 23.9, 4-5 46.0 / 51.4, >= 5 in **5.0 / 0** (the soft design-rule step leaks), none 0.6 / 0. On draws the small saplings are reproduced close to their real share; the median "inflation" (+0.39 at 1-2 in) is the median regressing to the middle.

## D88 — A NIMIWAE source for Forest Explorer's tree-trajectory layer, Georgia only, provisional (user, 2026-11-10: "make another layer based on nimiwae that produces the same graphs? Curate for GA only for now"; answers: model D86 alltrees epoch 60, TEST plots out, biomass by species allometry)
**What.** Forest Explorer's "FIA plots — tree trajectories" layer draws the curated, rule-based completion (`tree_trajectories` of the truth DB: real records, phantom back-fill, linear gap interpolation, curated ages). A second source, "NIMIWAE (Georgia, provisional)", draws NIMIWAE's completion with the same charts: a `Records` selector in the layer panel switches between them.
**Model and plots (user):** D86 `alltrees` at epoch 60 (d78 frame, D74 + flow + D76 + D85, every fit tree, default network; not adopted: D76 / D85 wait for the next CV, hence provisional). Georgia's TRAIN + VAL plots (7,550); **TEST plots stay out** (refused by the scripts). Completing a model's own training plots is how a production model is used, so this is a view, not a score.
**Pipeline.**
- `nimiwae70_layer.py` (bundle mode `LAYER=ga`, GPU machine): per lineage slot P(exists), P(gone by death / cut), size given existence (median log DIA / HT, bounded by the tree's own measurements; `nimiwae56.impute` with age on the exact grid), total age 10 / 50 / 90 % (exact product grid, D85 tail included), the record itself. Resumable per chunk of plots; meta.json records the model, its calibrations and the plots.
- `nimiwae_fe_layer.py` (here, light): a new DuckDB `FIA/nimiwae_r8/fe_layer_ga/nimiwae_ga.duckdb` with `tree_trajectories` in the curated schema, `PLOT` (coordinates of the layer's plots), `allometry`, `layer_meta`. Rows: recorded visits (`real`, measured DIA / HT kept) and every other in-span slot where P(exists) >= 0.5 (`nimiwae_pre` / `nimiwae_gap` / `nimiwae_post`, posterior median size). `age_calc` = NIMIWAE posterior median (age_q10 / age_q90 kept; the curated age axes kept for comparison). Fate: a recorded end keeps the curated fate (silvicultural_death, dead_disturbance, dead_natural, diverted_landuse); otherwise the most probable of P(exists), P(died), P(cut) at the last in-span slot (`nimiwae_alive` / `nimiwae_died` / `nimiwae_cut`, drawn as open markers). Biomass (user): FIA's DRYBIO at recorded visits; elsewhere per-species OLS of log DRYBIO on log DIA and log HT fitted on the layer's recorded trees (wood group below 50 records; DIA only where HT is missing; Duan smearing), `biomass_source` per row. Tree and visit attributes (species, land use, ownership, ecoregion, cycle, cut events) from the curated rows by natural id.
- Forest Explorer (`fe_pan`, FVSjl branch fia-truth): `FiaTrajectories.jl` keeps a read-only connection and plot summary per source (`source` on every request, default "curated"; the NIMIWAE DB path from `FIA_NIM_DB`, else the default above); the NIMIWAE intro types join the dashed-prefix and imputed-point rules, its fates get markers, the age axis is labelled NIMIWAE posterior median; `fiatraj.js` adds the selector and passes the source; the curated source is unchanged.
**Limits (shown in the chart legend and here):** per-tree posterior medians are for viewing; population products use draws (D81: medians shrink old trees). Biomass of imputed visits is an allometric estimate, not NIMIWAE output. Existence at P >= 0.5 is a display threshold.
**Tests (here):** the layer script on 12 GA plots with a local model (recorded sizes kept exactly, ages advancing with the visit dates, rerun resumes, TEST refused); the converter on its output (types equal to the curated table's, every filter and chart column present, the module's own summary and trajectory SQL run on it); `fiatraj.js` and `FiaTrajectories.jl` parse. Forest Explorer itself is not started in the container: the user restarts it on the host.

**D88 amendment 1 (2026-11-11, user: "can you do both a and b"; before the GPU run): the viewer gets three NIMIWAE representations.** Per-visit posterior medians pull toward the middle where the posterior is wide (the withheld-sapling median bias), so they cannot look like real lineages. Two more sources, one DB each, same rows schema:
- **(a) one posterior draw** (`nimiwae_ga_draw.duckdb`): draw 0 of coherent lineage draws (`sample_lineages`): its existence, sizes, birth date and end / cause; recorded visits keep their measurements; a recorded end keeps the curated fate.
- **(b) triple-goal** (`nimiwae_ga_tg.duckdb`; Shen & Louis 1998): rows as the median's (P(exists) >= 0.5); at imputed visits, within groups of comparable slots (kind x wood x visits before the first / after the last record, 4+ pooled), each tree keeps its rank by posterior median and takes the pooled draws' quantile at that rank, so the set has the posterior's spread; paths made monotone within the tree and kept within its own records; heights follow through the draws' log height-diameter slope; ages one value per tree at its first record (wood x planted-model x DIA class at the first record), later ages by elapsed time, never younger than breast height (l0) at the tree's earliest row.
- **Code:** `nimiwae70_layer.py` keeps 9 lineage draws per tree (`--draws`; DIA and age per slot, draw 0's height, existence, end, cause) and `l0`; `nimiwae56.sample_lineages` runs the network on its device and the rest on the CPU (as `impute`; CPU behaviour unchanged, verifier 104 / 104); `nimiwae_fe_layer.py --reps median,draw,tg`; Forest Explorer sources `nimiwae`, `nimiwae_draw`, `nimiwae_tg` (`FIA_NIM_DB`, `FIA_NIM_DRAW_DB`, `FIA_NIM_TG_DB`, defaults beside each other), the age axis and legend named per representation.
- **Review fixes (same day, before the GPU run):** finished chunk files are reused only under the same setting (`parts/setting.json`: model, epoch, plots, chunk, K, draws, seed; a mismatch is refused) and no slot may appear twice; triple-goal groups never drop a tree (a missing wood type or DIA class is a group of its own; `groupby(dropna=False)`); the bounds ignore a bounding record without a DIA (`fmin` / `fmax`) and the age class falls back to the median where the first record has no DIA; size groups add the DIA class of the bounding record (first for pre slots, last for post slots: < 5 / 5-7 / 7-10 / 10-15 / 15+ in), so a tree's quantile comes from comparable trees. Injected faults (80 trees without a wood type, their first records without a DIA): every row keeps a finite DIA, HT and age, DIA >= 1 in; a triple-goal value depends on its group's composition by construction, so moving trees between groups shifts the others' values.
- **Second review (same day):** triple-goal heights dipped at 9 imputed steps (each row's own size shift moved its height): now monotone within the tree and its recorded heights, as diameters. Biomass dipped where imputed visits meet records in all three (2 / 7 / 7: FIA's DRYBIO, with broken tops, cull and its own equations, against the plain species allometry): imputed biomass is now the allometry anchored to the tree's own record (times FIA / allometry at the bounding record: the first for visits before it, the previous one after it; clipped 0.25-4; `biomass_source` *_anchored). The posterior fate takes the last in-span ROW (pandas groupby.last mixes rows past missing values; output unchanged). Re-tested: no decreasing DIA, HT or biomass at any imputed step in any of the three, recorded values untouched, nothing missing, ages exact.
- **Built for Georgia (2026-11-11; LAYER=ga on the GPU machine from D86 alltrees e60, FIA/nimiwae_r8/out_d86/layer_ga: 7,550 plots, 362,121 trees, 1,602,024 slots, 9 draws; DBs in FIA/nimiwae_r8/fe_layer_ga, 24 s here).** Rows median / draw / triple-goal 1,032,729 / 1,031,559 / 1,032,729 (794,907 recorded; before the first record 203,417 / 204,652 / 203,417; after the last 34,346 / 31,941 / 34,346; gaps 59). Fates: recorded ends kept (silvicultural_death 90,712, dead_disturbance 27,144, dead_natural 17,492, diverted_landuse 9,206); NIMIWAE posterior alive / died / cut 210,431 / 3,604 / 3,532 (draw 210,000 / 4,294 / 3,273). Spread (median / draw / triple-goal): visits before the first record, share < 2 in 0.253 / 0.283 / 0.249, log-DIA sd 0.492 / 0.530 / 0.509; age at the first record sd 16.9 / 21.3 / 21.5 yr, share >= 80 yr 0.0049 / 0.0245 / 0.0254.
- **Third review (full scale):** one species fit (ACSA2, 68 records) had a negative height coefficient (taller = lighter): fits with b_h < 0 now fall back to the DIA-only form; where FIA's recorded biomass is far below the species fit (broken tops, cull), the anchoring ratio hit its 0.25 floor and an imputed visit could sit just above its record: imputed biomass is now also made monotone against the tree's records (never above the first record before it, never below the last after it). After the fix: no decreasing DIA, HT or biomass at any imputed step outside gap visits (the remaining decreases are all at the 59 gap visits, inside FIA's own record-to-record decreases, which are kept); recorded values identical across the three; nothing missing; ages exact. The FE summary's cycle values are integers (13 rows have none).
- **Tested (12 GA plots, the D86 alltrees e60 model):** recorded sizes identical in all three; every step touching an imputed visit non-decreasing (the 19 decreasing steps are FIA's own between records, kept); ages step exactly with elapsed time; the triple-goal ages restore the spread the medians lose (age at the first record, sd: medians 13.6 yr, one draw 18.6, triple-goal 18.9, pooled draws 19.8); no triple-goal tree younger than breast height at its earliest row; the module's summary and trajectory SQL run on all three DBs with the curated table's types; JS and Julia parse.

**D88 amendment 2 (2026-11-11, user: "I want to press on one FIA plot, and have all the 4 charts open", "depending on the switches toggled on").** The Records selector is replaced by four source switches in the layer panel (Curated, NIMIWAE median, one posterior draw, triple-goal; all on by default). Clicking a plot opens one chart per switched-on source in a grid, side by side: the first switched-on source is the primary (its dots, filter values, axis choices and tree sample); the other charts get the primary's sampled tree ids (`trees`, so all charts show the same trees) and `lenient` filters (values the source lacks, e.g. a curated-only fate, are dropped, not rejected); all charts share their axis ranges. A plot outside a source says so in its cell ("not in NIMIWAE …: Georgia TRAIN + VAL only"). Go to plot (user, same day): a typed plot key (STATECD_UNITCD_COUNTYCD_PLOT; spaces, dashes, dots and leading zeros tolerated) switches the layer on if needed, flies the map there, highlights the dot and opens its charts as if clicked (`/api/fiaplots/locate`, the primary source's summary); the curated and NIMIWAE tables mark every tree's last row as its end (alive ones get the open circle; the NIMIWAE converter had marked only deaths and cuts). fe_pan commits on FVSjl fia-truth; the tree-list SQL checked in DuckDB (listed trees only, unknown ones ignored, empty list empty); JS and Julia parse; FE itself runs on the host.

## D87 — Scope: the hierarchical liquid-flow model is genveg's work, not NIMIWAE's (user, 2026-11-09: "this would be work within the genveg repo not the nimiwae one. The extent nimiwae goes only for the completion work. genveg uses whatever the design for nimiwae is")
The design first recorded here (commit ba7044e) moved to the genveg decision log: standmap `docs/DECISIONS.md` G54. **NIMIWAE's scope is the completion of the FIA records** (this repo, the transformer model, D70-D86 and what follows). Genveg builds its hierarchical model on NIMIWAE's design (the tree observation model, the age prior and grid, D74 / D76 / D85, l0, the planted model, the event definitions) and is checked against NIMIWAE's bars; nothing in this repo depends on genveg. A NIMIWAE design change is a change for genveg too (G54 records how it follows).

## D86 measured (2026-11-10; PROBE=d86 on the d78 frame, fold 0, 48 epochs, all four arms; pasted by the user, out/d86_compare.json; files to be copied back): no arm wins, the rule chooses `alltrees` with the default network.
- **Against `alltrees` at 48:** deep +0.124 nats, E1 -0.0030, **size MAE x1.070**, G1 +0.0003, still rising, **gap +0.101** -> fails (size, gap); wide +0.102, **E1 +0.0030**, **size x1.062**, G1 +0.0007, **monitor bound falling 36 -> 48**, **gap +0.353** -> fails; deepwide -0.011, E1 +0.0010, size x0.989, G1 -0.0011, falling, **gap +0.836** -> fails. Calibrations (eps, rho, sigma_L N / P) identical across arms.
- **Reading:** on every fit tree the larger networks overfit (the fit - monitor gap grows with capacity: deep 0.10, wide 0.35, deepwide 0.84 above the reference; wide and deepwide's monitor bounds peak by 36 or earlier) and lose on size; deep's bound gain comes with 7 % worse size. The user's overfitting concern (D86) is what decides it. D82's 24-epoch, 400k-tree wins did not survive longer training on all trees.
- **The reference keeps learning:** monitor bound +0.083 (24 -> 36), +0.057 (36 -> 48); 2,107 s / epoch with four arms sharing the GPU (deep 2,611, wide 2,276, deepwide 2,944); peak GPU 2.95 GB.
- **D85 trained (reported, not bars):** fold-0 gate pulls at 48 (age scale, z < -2): alltrees 8 of 68,270 (0.012 %), deep 3, wide 10, deepwide 12; D76's registered bar is 0.10 %. **G5 0.800 at 24 / 36 / 48 in every arm** (the D85 scoring test gave 0.753 with the pooled test constant 0.80): with sigma_L calibrated per direct model on trees with a prior (am. 4), the lower side no longer overshoots. G5 moves by single trees between arms (n 3,751): the age posterior is close to the prior (D77), so G5 measures the prior's calibration, not the network.
- **For the next CV (registered there):** all trees, default network, D74 + flow + D76 + D85 on d78; the length and stopping rule from this curve (still +0.057 per 12 epochs at 48).

**D86 amendment 1 (2026-11-10, user: "imagine that the run is supposed to be 100, and we decided to stop it at 48 or 60 after seeing no more improvement anywhere"; "there is still a chance for grokking (double descent)"): every arm extended to 60 epochs, read as early stopping.** The run is treated as a long one that stops when nothing improves any more; 48 was a checkpoint, not an end. All four arms continue (a falling held-out bound can recover: grokking / double descent), so `wide` and `deepwide` are not stopped by their decline at 48. The epoch-48 rule's result stands as recorded (no arm wins); epoch 60 is reported as `out/d86_compare_e60.json` (the same comparisons, prev = 48, no choice), and if the curves are still moving at 60 the run can be extended again the same way. What the next CV inherits (network, length, stopping rule) is decided at its registration from the full curves.
- **Mechanism:** `nimiwae70_cv.py --extend` (bundle mode `PROBE=d86x`, `D86X_EPOCHS` default 60, `D86X_ARMS` default all four) continues a saved run of the same setup: the training-state fingerprint must match in everything but the epoch count, the new count must be larger, and the Schedule-Free step must be past the new warmup (the only length-tied part: 5 % of the planned steps; an extended run differs from a planned 60-epoch run only in its first 2.4 vs 3 epochs of warmup). `done.json` is kept as `done_e48.json`; checkpoint 60 is scored (with grid completion) and fold-0 gate pulls are counted at 60.
- **Review fixes (same day, before any run):** a reading compares against the reference's previous scored checkpoint (60 -> 72 reads against 60, not 48); readings label arms `meets_criteria`, not `wins`; `PROBE=d86x` refuses `D86X_EPOCHS` <= 48 (that is the rule) and `D86X_ARMS` without `alltrees` (the reference), before any training.
- **Second review fix (before any run):** an interrupted extension refused to resume (its state carries the new epoch count, and the check demanded a smaller one); with --extend a saved count equal to the requested one is now a plain resume. Tested: 1 epoch, extension to 3 stopped after epoch 2, rerun -> bit-identical to 3 epochs straight; a finished extension rerun is refused (in the bundle `run()` reports it done before that). Caveat: the fingerprint compares the recalibrated eps / rho / sigma_L exactly, so run the extension with the same `P` (CPU threads) as the D86 run; otherwise it may refuse (safe, not silent).
- **Epoch-48 outputs are untouched by an extension:** `model_e48.pt`, `g1_e48.parquet`, `miss.json`, `d85.json`, `gatepull_e48_d86.json` and `out/d86_compare.json` are never rewritten; `curve.json` / `scores.json` keep every earlier entry exactly and gain the new ones; `done.json` moves to `done_e48.json`; the starting training state is kept as `train_state_e48.pt` (train_state.pt is overwritten each epoch), copied only when a finished run is first extended (an interrupted extension, resumed, makes no extra copy). A killed extension (driver, 150 plots: 1 epoch, extension to 8 killed after 3 saved) resumes ("extension resumed"), the curve has every epoch once, the final checkpoint is scored, a rerun reports it done. Checked on the real CV driver (150 plots, data reader patched): earlier checkpoint, G1 rows, q.json, state and done file byte-identical, earlier curve and score entries equal.
- **Third review fix (before any run):** `PROBE=d86x` built the `alltrees` line as "alltrees " (empty flags), and GNU `xargs -L 1` joins a line ending in a blank with the next one: `alltrees` would have been launched with `deep --layers 4` as extra arguments (argparse error, the mode stopping with "an arm FAILED", `deep` never run). Lines now carry no trailing blank. Checked by running the generated run.sh with a stub python recording its calls: four training calls each with only its own flags, `--extend` and `--ckpts 24,36,48,60`, four gate pulls, the reading at 60; `D86X_ARMS="alltrees deep" D86X_EPOCHS=72` gives two calls with `--ckpts 24,36,48,72` and the reading at 72.
- **First GPU attempt failed (2026-11-10), fixed:** every arm stopped while loading its state, before training (`TypeError: RNG state must be a torch.ByteTensor`). `train()` loads the state with `map_location=device`, which on CUDA moves the saved CPU RNG state to the GPU, and `torch.set_rng_state` / `torch.cuda.set_rng_state` need CPU byte tensors. A bug of the resume path itself (no PyTorch training had resumed on the GPU before); CPU tests could not show it. Fix: `.cpu()` on both before restoring. Test: the loaded RNG state made device-like (only `.cpu()` gives a usable tensor), the old code fails with the same TypeError, the fixed one resumes and the extension is bit-identical to a straight run. Nothing was damaged: the states are still epoch 48, `done_e48.json` / `train_state_e48.pt` were set aside, a rerun continues. **The calibrations the D86 run used (fold 0, from the log): eps 0.0177, rho 0.433, sigma_L N 1.000 (the clip: against the coupled prior the natural model's lower tail is not lighter than Gaussian), P 0.691.** So in training the lower tail narrows only planted-model priors, which is why G5 stayed at 0.800; the gate-pull drop comes from the correlated misses and the planted tail.
- **Tested** (150 train plots, CPU, warmup pinned): 1 epoch + extension to 2 gives bit-identical weights and losses to 2 epochs straight; refusals for another setup (k), a count not larger, and a larger count without --extend; the epoch-60 reading on stub folders (arms not extended left out, no choice), the epoch-48 rule unchanged; verifier 102 / 102, CV self-test.

## D86 reading at epoch 60 (2026-11-11; PROBE=d86x, all four arms extended 48 -> 60; FIA/nimiwae_r8/out_d86/d86_compare_e60.json; a reading, D86's verdict at 48 stands)
- **Held-out monitor bound (nats / tree), peak (epoch) / 48 / 60, gap at 60:** alltrees 0.991 (58) / 0.949 / 0.988, -0.033; deep **1.101 (58)** / 1.073 / 1.096, 0.101; wide 1.062 (40) / 1.051 / 1.038, 0.390; deepwide 1.044 (26) / 0.938 / 0.869, 0.971. No grokking / double descent by 60: wide and deepwide decline steadily after their peaks while their gaps grow. The default does not overfit; its gains shrink (+0.083, +0.057, +0.039 per 12 epochs).
- **Scored (fold 0) 24 -> 36 -> 48 -> 60:** size MAE alltrees 0.1509 / 0.1514 / 0.1521 / 0.1540, deep 0.1466 / 0.1542 / 0.1627 / 0.1674, wide 0.1503 / 0.1569 / 0.1615 / 0.1655, deepwide 0.1433 / 0.1482 / 0.1504 / 0.1559: **size error is lowest at the first scored checkpoint in every arm and grows with training, also while the monitor bound still rises.** E1 alltrees 0.0510 -> 0.0469, deep 0.0479 -> 0.0439 (E2 / E3 improve slowly); G1 8.44 and G5 0.800 in every arm at every checkpoint (age is the prior's, not the network's). deepwide at 24 is better than alltrees at 60 on the bound, size, E2 and E3 and within 0.0007 on E1: a large network stopped early may be best (one fold, one checkpoint, outside the registered rule).
- **Fold-0 gate pulls at 60 (age scale, z < -2):** 10 / 4 / 16 / 12 of 68,270 (0.006-0.023 %). Calibrations identical across arms: eps 0.0177, rho 0.433, sigma_L N 1.000 / P 0.691.
- **Next (user, "yes"):** find why size error grows with training (breakdown of the hidden-size benchmark by slot type, size class and distance to the nearest record, per checkpoint) before the next CV's network, length and stopping rule are registered.

## D86 size diagnosis (2026-11-11; nimiwae70_sizediag.py on the D86 checkpoints, fold 0's full size benchmark, 2,815 hidden records; FIA/nimiwae_r8/out_d86/sizediag)
- **The size benchmark** back-casts microplot saplings: their records below the subplot limit are hidden and reconstructed from the later >= 5 in records, knowing only 1 <= DIA < 5 in. Size MAE is on log DIA (a share of the diameter: 0.15 ~ 16 %).
- **Monte Carlo noise:** one evaluation has a seed-to-seed SD of 0.0015-0.0020 (5 seeds; the GPU and CPU draw different streams from the same seed, so the CV's numbers are one draw each). **The default network's rise 0.1509 -> 0.1540 was noise:** over 5 seeds 0.1516 (24) vs 0.1520 (60). **The larger networks' rise is real:** deep 0.1510 -> 0.1653 (5 seeds); full benchmark wide 0.1472 -> 0.1628, deepwide 0.1409 -> 0.1542.
- **Mechanism (paired per record, 24 -> 60):** the larger networks grow overconfident about sapling histories: their 10-90 % intervals narrow (deep, two visits before the first visible record 0.49 -> 0.36, three visits 0.64 -> 0.41) while errors grow, so coverage falls (deep 0.73 -> 0.58, wide 0.75 -> 0.64, deepwide 0.74 -> 0.63); the increase is spread over size classes, wood types and origins, largest furthest back; bias unchanged. The default barely moves (intervals slightly narrower, coverage 0.72 -> 0.69).
- **Standing issue (every arm, every epoch, not a drift):** the smallest saplings (1-2 in) are reconstructed far too large (bias about +0.40 in log, ~ +50 %; MAE 0.44 vs 0.07 at 4-5 in): knowing only 1-5 in, the median pulls toward the middle. Open, separate from training length.
- **For the next CV's registration:** a single evaluation's noise (SD ~0.0015, ~1 % of the size MAE) is as large as the registered size bar (ratio <= 1.01), so size (and E1-E3, whose noise is not yet measured) must be scored as a mean over several seeds or as paired differences. D76's no-harm numbers were single draws (recorded, not re-decided; D76 failed its primary bar anyway).

## D86 size diagnosis 2: small saplings shrink toward the middle for lack of information, not capacity (2026-11-11; user: "too complex to separate complete lineages from non-complete ones ... or not complex enough"; nimiwae70_sizediag.py --plots fit, bench_truth)
- **Memorisation test:** the same benchmark on the fold's FIT plots (the model trained on those trees' full records) scores like the held plots: alltrees 0.153 -> 0.154 vs 0.153 -> 0.152 (24 -> 60), deep 0.148 -> 0.165 vs 0.151 -> 0.165, deepwide 0.136 -> 0.145 vs 0.141 -> 0.154. No memorisation (a little in deepwide); deep's growth with training happens on its own training trees too. Training never shows the hidden-sapling input (a subplot tree's pre-tally sizes are never observed), so back-casting comes from the growth model learned on visible saplings.
- **Is the information there? (held records, MAE log DIA / bias at 1-2 in):** NIMIWAE default e60 0.152 overall, **0.440 / +0.39**; deepwide e24 0.141, 0.400 / +0.35; the tree's own rate after its first visible record 0.236, 0.860 / +0.80; its species' median sapling rate (fit plots) 0.334, 1.176; constant 3 in 0.348, 0.723; **a gradient-boosting model trained on the true sizes of all 21,310 fit-plot benchmark records** (years and visits before the first visible record, first visible DIA, own rate, species, wood, planted, year) 0.183-0.188, 0.551-0.624. NIMIWAE is the best predictor tested. The 1-2 in records lie a median 10.8 yr before the first visible record (then 5.7 in): reaching it they grew ~0.4 in / yr, about twice the 0.18 in / yr they grow after 5 in, so the later record does not reveal the sapling-stage growth.
- **Calibration:** grouped by the predicted size class, the median of truth - prediction is -0.06 to +0.07 in every class (calibrated given the prediction); grouped by the true class the smallest look shrunk. The D81 pattern (a predictor with too little information), not a capacity failure in either direction; larger networks barely help (deepwide e24 0.400 at 1-2 in) and grow overconfident with training.
- **Side findings:** the lower interval is too narrow overall (truth below q10 0.19-0.21 against 0.10; the CV scores without the fitted interval factors, which bar A2's protocol adds); 39-143 hidden records (deep e60 the most) get a median >= 5 in although the benchmark tells the model they were below the limit (a soft-constraint leak, small, to look at).
- **On "deep but narrower" (user):** not supported as a fix for this (information-limited). It remains a reasonable capacity arm (depth helped the bound and E1-E3, width drove the overconfidence), to be tested with multi-seed scoring if wanted.

## D86 size diagnosis 3: shown vs withheld records; more importance samples (2026-11-11; nimiwae70_sizediag.reconstruction; user questions)
- **Records shown (autoencoding):** saplings recorded at 1-2 in, visible to the encoder, are reconstructed as 1-2 in on training and held plots alike (alltrees e60: posterior error 2.7 %, a plain decoder pass at the encoder mean 4.2-4.3 %, 96.7-96.8 % of decoder outputs in 1-2 in; deep e60 and deepwide e24 the same). The model can represent small saplings; no train / held gap, so no overfitting of reconstruction.
- **Records withheld (the size benchmark, imputation):** the +0.39 bias at 1-2 in is on records hidden from the model (it sees the later >= 5 in records and "existed, 1 <= DIA < 5 in"), as for every tree first tallied on the subplot at 5 in; training and held plots alike. The earlier wording "the limit is information" overstated the evidence: failing baselines do not show the information is absent.
- **More importance samples (held, alltrees e60):** K 100 -> 1,000: MAE 0.152 -> 0.140 (-8 %, every class: 1-2 in 0.440 -> 0.428, 2-3 0.241 -> 0.211, 3-4 0.149 -> 0.136, 4-5 0.071 -> 0.065), bias at 1-2 in unchanged (+0.39). Inference is part of the size error (the encoder never sees a withheld-sapling input in training); the small-sapling bias is in the model's posterior itself. The CV's completion scores should use K = 1,000 (29 s per checkpoint on CPU).
- **Open (user hypothesis: the transformer as temporal structure):** the decoder has no running state (increments from z and slot covariates, no dependence on the current size), so a withheld early path falls back to the model's typical growth. Tests, cheapest first: (1) importance sampling from the model's prior (does the generative model produce "small sapling, then fast growth" histories at all?); (2) masked training (withhold sapling records of complete lineages during training); (3) G54 stage A (a liquid tree decoder) with this benchmark's small-sapling bias as a registered metric. History: D55's structured size-dependent decoder lost on sizes, E1, E2 (shared responses, possibly too rigid).

## D86 — Capacity round 2: depth and width on all trees, longer (user, 2026-11-08: "I'd still have a run of deep+all trees vs wide + all trees vs all 3, and run for longer"; "yes, include per-model sigma_L"; recorded before any code)
**Why.** D82 found every arm winning at 24 epochs with every curve still rising, chose all trees + wide, and left the combinations untested. The user's concern: width risks overfitting, depth adds complexity; so all three capacity combinations on all trees, run long enough to show where the curves flatten and whether anything starts to overfit.
**Arms (fold 0, age on, one GPU process each, same seed, folds, K 32, batch 512, learning rate and Schedule-Free warmup rule as D82):** the configuration the next CV would train with: d78 frame, Q = flow, D74, D76, **D85 (both components, sigma_L per direct model, am. 4)**, PyTorch (the JAX trainer refuses D85), every fit tree (`--trees 0`).
- `alltrees`: the default network (2 + 2 layers, width 64): the reference (added by the agent: without it the round can rank the three arms but not say whether capacity pays on top of all trees; D82's all-trees arm was trained without D85 and for 24 epochs, so it is not a like-for-like reference);
- `deep`: 4 + 4 layers (`--layers 4`); `wide`: width 128 (`--width 128`); `deepwide`: both.
- 48 epochs, checkpoints 24 / 36 / 48 (scored as the CV scores them: draws for the bars, grid completion at 48), the curve every 2 epochs; resumable (every arm saves its full state each epoch). Output out/d86_{alltrees,deep,wide,deepwide}.
**Rule (pre-registered; epoch 48, against `alltrees`):**
- An arm **wins** if its monitor bound is at least **0.05 nats / tree** higher, E1 not worse by more than 0.002, size MAE ratio <= 1.01 and G1 not worse by more than 0.05 yr (D82's rule), **and it shows no overfitting:** its monitor bound at 48 is not below its bound at 36, and its fit - monitor gap at 48 exceeds the reference's by at most 0.05 nats.
- **Choice:** the winner with the largest gain; a winner with fewer parameters is preferred when its gain is within 0.05 nats of the largest (order: wide or deep by parameter count, then deepwide). No winner: the next CV uses all trees with the default network.
- **Reported, not bars:** monitor gains 24 -> 36 and 36 -> 48 per arm (the next CV's length and stopping rule are registered with that CV, from these curves); seconds per epoch, optimizer steps and peak GPU memory; G5 at each checkpoint (D85's risk: 0.753 at the bar edge in the test); fold-0 gate pulls at 48 per arm on the age scale (tag d86); the calibrated eps, rho and sigma_L (N / P) per arm, which must be identical across arms (same fit trees; a check, not a reading).
**Not decided here:** D76 and D85 adoption (with the next CV's bars), the next CV's epochs and stopping rule.

## D82 measured (2026-11-08; PROBE=d82 D76=1 on the d78 frame, fold 0, age on, 24 epochs; FIA/nimiwae_r8/out_d82/d82_compare.json): all three arms win; the rule chooses all trees + wide (their combination untested).
- **Against base at epoch 24 (base monitor bound 0.518, E1 0.0547, size 0.1547, G1 8.438):** deep +0.137 nats, E1 -0.0002, size x0.996, G1 +0.003; **wide +0.235**, E1 +0.0008, size x0.959, G1 +0.002; **all trees +0.275**, E1 -0.0030, size x0.993, G1 +0.001. All win; chosen by the rule: all trees + the largest capacity gain (wide); deep + wide and deep + all trees untested.
- **Reported:** seconds per epoch with four arms sharing one GPU 833 / 1,035 / 897 / 1,403 (base / deep / wide / all trees); peak GPU memory 2.96 / 3.77 / 4.06 / 2.94 GB; fit - monitor gap at 24 -0.125 / -0.098 / -0.038 / -0.088; every arm still rising (bound gain over the last 8 epochs +0.20 / +0.18 / +0.15 / +0.10). **All trees at equal optimizer steps** (its epoch ~10.4, curve epoch 10): 0.509 vs base 0.518 at 24, so its gain is mostly more steps on more distinct data, not more information per step: the base is undertrained. Width is a capacity gain at equal steps for +8 % time.
- **D83 reading 2 (fold-0 gate pulls at epoch 24, z0 < -2 of 68,270):** base 140, deep 102, wide 95, all trees 82; cv76flow rescored on d78 at epoch 36: 89. Bigger or longer-trained models pull fewer (-30 to -40 % vs base); the base at 24 vs cv76flow at 36 mixes frame and training length.
- **Proposed next (user decision): one confirmation arm,** wide + all trees, fold 0, 48 epochs (checkpoints 24 / 36 / 48), against the all-trees arm: confirms the combination, shows where the curve flattens (the next CV's length and stopping rule), and gives gate pulls at 48.

**D84 measured (2026-11-08; DUMP=d84 on the GPU machine, cv76flow epoch 36 on the d78 frame, all five folds; output pasted by the user): the prediction HOLDS.**
- **Consistency:** the dump's z0 < -2 count equals XCHECK's (632 = 632), so it scores the same trees with the same posterior.
- **Prediction (am. 1):** 280 pulls with z0 < -3; 98.2 % have >= 2 tally-size empty pre-debut visits vs 7.2 % of the controls (lift 91 points; needed >= 80 % and +20).
- **By group, tally-size empty visits 0 / 1 / 2 / 3+ (%):** z0 < -3 0.4 / 1.4 / 40.7 / 57.5; -3..-2.84 2.2 / 3.3 / 60.9 / 33.7; band -2.84..-2 6.5 / 19.6 / 44.2 / 29.6; controls 70.1 / 22.7 / 5.8 / 1.4.
- **Who they are (medians):** z0 < -3: DIA at debut 12.3 in, observed growth 0.02 in / yr (the floor), prior median age at debut 64 yr -> posterior 11.5 yr; 93 % natural hardwood. -3..-2.84: 13.0 in, 0.13, 61 -> 11.3, 92 % natural hardwood. Band: 9.2 in, 0.12, 33 -> 11.1, 57 % natural hardwood, 31 % planted softwood. Controls: 5.7 in, 0.21, 20 -> 20, 35 % natural hardwood, 42 % planted softwood. Implied growth since breast height above the site-tree envelope: 89 % (z0 < -3), 89 % (-3..-2.84), 60 % (band), 3 % (controls).
- **Reading:** the extreme pulls are large, barely growing natural hardwoods (about 60 yr by their prior) left unrecorded through two or more visits at which they were already tally-size, made about 11 yr old. The mechanism is repeated misses: with independent misses two cost eps^2, so "not yet born" wins. Contrary to the cost arithmetic, the -2.84..-2 band is also mostly multi-visit (74 %), so the fix should reach it too. **D84's "holds" branch applies:** next, before designing D85 (correlated misses), (1) check in FIADB what these trees are (crew misses, or procedural artefacts: boundary or condition changes, renumbering, reconcile codes), and (2) measure the repeated-miss rate from FIA's coded misses. Both are light reads, here, on the dump.

**D84 amendment 1 (2026-11-08; before the dump has run on real pulls): the prediction counts tally-size empty visits, against the controls.** A 15-plot build test (cv76flow fold-0 checkpoint on d78, 215 late large debuts, pull labels faked to exercise the analysis) showed that most debuts have several empty visits anyway (controls: 1 visit 18 %, 2: 38 %, 3+: 44 %), so ">= 80 % of extreme pulls with >= 2 empty visits" would hold by base rate and test nothing. The trade-off concerns empty visits at which the tree should already have been tally-size. **Amended prediction:** among z0 < -3 pulls, the share with >= 2 tally-size empty visits (the growth rate "too small then" would need, (DIA at debut - limit) / years, exceeds the tree's observed rate, or its stratum's median observed rate from the controls when it has none) is >= 80 % AND at least 20 points above the controls' share. The dump stores every empty visit's needed rate; the raw empty-visit counts stay reported.

## D83 reading 1 (2026-11-08): the d78 frame alone, XCHECK=d78 (cv76flow / cv74flow epoch-36 checkpoints rescored on d78; pasted by the user)
- **Same trees:** trees_by_fold 68,270 / 64,632 / 68,049 / 67,961 / 66,469 on both frames for both runs (335,381). d78 verifier 100 / 100.
- **z0 < -2:** cv74flow 0.658 % -> 0.560 % (2,206 -> 1,879); **cv76flow 0.297 % -> 0.188 %** (995 -> 632). **z0 < -3:** cv74flow 0.363 % -> 0.422 %; cv76flow 0.083 % -> 0.083 %.
- **Reading:** the new frame (per-species l0, the planted prior) lowers the gate pulls, more so with D76 (-37 % vs -15 %); D76 + d78 together 0.188 % against the original 0.658 % (-71 %), still above the 0.10 % bar. The extreme pulls (z0 < -3) do not fall (flat with D76, up without): the several-empty-visits mechanism is untouched; the breast-height size anchor remains the named remedy.
- **Per fold (files in FIA/nimiwae_r8/out_d78):** cv76flow on d78, z0 < -2: 89 / 108 / 152 / 137 / 146 (z0 < -3: 34 / 43 / 67 / 58 / 78); cv74flow 349 / 348 / 321 / 417 / 444 (z0 < -3: 274 / 258 / 232 / 305 / 347). **Fold-0 reference for the D82 probe's arms: cv76flow on d78, 89 of 68,270 (0.130 %)**; on d72 175. Fold 0 is the lowest fold on d78, so it is not representative of the pooled 0.188 %.
- **Caveats:** z0 is in prior standard deviations and d78's priors are narrower (median sd 0.30 vs 0.41) and younger for planted trees, so the yardstick differs between frames (a narrower prior raises counts at a fixed age shift, so the fall is if anything understated); the networks were trained on d72's priors (their coupling and eps from d72-era vocabularies), so this is the frame's effect at fixed networks, not a d78-trained model (reading 2: the D82 probe's fold-0 gate pulls).

## D76 measured (2026-11-08; cv76flow vs cv74flow, epoch 36, all five folds; FIA/nimiwae_r8/cv76flow/d76_compare.json): the primary bar FAILS, every no-harm bar passes. Adoption tabled (D83).
- **Primary (gate pulls), 335,381 subplot-level late large debuts (the same trees in both runs):** share with posterior median z0 < -2 cv74flow 0.658 % -> **cv76flow 0.297 %** (995 trees; bar <= 0.10 %): -55 %. By fold 175 / 175 / 204 / 204 / 237. z0 < -3: 278. Sensitivity (reported): eps x0.5 0.365 %, x2 0.239 % (z0 < -3: 404 / 99).
- **No harm, all pass:** G1 -0.002 yr (D70 set -0.003); G1 bias -0.15 yr; G5 0.776; age-on E1 +0.0014 (bar 0.002; folds +0.0002 / -0.0006 / +0.0035 / +0.0033 / +0.0007), E2 +0.0001, E3 +0.0001; size MAE ratio 0.995; residual slope 0.012 vs delta -0.129 (bar 0.5 |delta|). eps per fold 0.0174-0.0178.
- **Reported:** age-off E1 +0.0021, E2 -0.0001, E3 +0.0001, size 0.996; grid completion (age on) E1 +0.0008, size 0.993.
- **Reading:** the crew-miss term does what it was built for and costs nothing measurable elsewhere, but it cannot reach the bar: each unrecorded visit costs log(eps), so a tree with several sampled empty visits before its debut stays cheaper as "not yet born" (the D76 design's own caveat). By the pre-registration it is not adopted; the user tabled the decision (D83) until the d78 rescore (XCHECK) and the D82 probe's gate pulls are in.

## D83 — D76 tabled; how much do the later changes move the D76 gate-pull check? (user, 2026-11-07: "let's table the decision for 76 for now, and see if the updates to be run are going to change POST 76 check and by how much")
**D76 interim (cv76flow POST, folds 0-2 of 5, as read off the logs; the verdict file is pending):** share of subplot-level late large debuts with posterior median z0 < -2, cv74flow 0.61 % (1,228 of 200,951) -> cv76flow 0.28 % (554); z0 < -3 685 -> 159; eps x0.5 0.35 %, x2 0.22 %. The pre-registered bar (<= 0.10 %) is very likely missed although the share falls by 55 %. **The adoption decision is tabled** until the measurements below are in. Nothing after D76 addresses the residual's mechanism (several sampled empty visits before the debut make "not yet born" cheaper than repeated misses); the D74-deferred breast-height size anchor is the named remedy, not built.
**Measurements, no new training:**
- **(1) The frame alone:** `XCHECK=d78 bash run.sh cuda` in a bundle built from d78 rescores cv76flow's and cv74flow's epoch-36 checkpoints on the d78 frame (l0 table, planted prior; same networks, their D72-era coupling and eps from their vocabularies), tagged d78 (`gatepull_e36_d78.json`); untagged D76 files are never touched. Reported side by side with the d72 numbers (`nimiwae70_gatepull.py --report RUN`). This isolates the frame's effect at fixed networks; it is not a d78-trained result.
- **(2) Training on d78, and network size:** the D82 probe adds a fold-0 gate-pull check per arm at epoch 24 (`gatepull_e24_probe.json`, reported in `d82_compare.json` as `gatepull_fold0`, not a D82 bar). Compared with fold 0 of the D76 runs: same frame-independent tree population definition, but a different frame and 24 vs 36 epochs, so it is read as a direction, not a like-for-like number.
- Both are readings for the D76 decision, not bars; the D76 bars stay as registered.

## D82 — Capacity and data probe for the joint model (user, 2026-11-06: "yes, write up D82"; recorded before any code; runs after D76's verdict)
**Why.** cv74flow is not converged at 36 epochs and shows no overfitting: the monitor bound rose +0.39 nats / tree from epoch 12 to 24 and +0.15 from 24 to 36 (every fold +0.13 to +0.17); fit - monitor gap -0.02 throughout; E1 0.0623 -> 0.0578 -> 0.0543, E2 / E3 slowly improving, size MAE flat after 24, G1 flat (the age posterior is the prior, D77). The network is small: encoder and decoder transformers of 2 layers, width 64, 4 heads, feed-forward 128 (67k parameters each), the flow 120k, 284k in all; training uses 400,000 of about 920,000 fit trees per fold (`--trees`). Undertraining and too little capacity look the same in these curves; a probe at equal epochs separates them. Capacity cannot move G1 or the old-tree shrinkage (both sit in the direct prior); it can move completion (sizes, E1-E3).

**Arms (one fold, fold 0; age on only; the configuration adopted after D76's verdict, i.e. cv74flow's or cv76flow's, on the frame registered for the next CV (d78); same seed, folds, K, batch size, learning rate and Schedule-Free warmup rule):**
- (a) **base:** 2 + 2 layers, width 64, 400k trees.
- (b) **deep:** 4 + 4 layers, width 64, 400k trees.
- (c) **wide:** 2 + 2 layers, width 128 (feed-forward 256), 400k trees.
- (d) **all trees:** 2 + 2 layers, width 64, every fit tree of the fold (about 2.3x the optimizer steps per epoch).
- 24 epochs, checkpoints 12 and 24, the curve every 2 epochs, the same scoring as the CV (draws for the bars, grid completion reported); resumable as every run. Output out/d82_{base,deep,wide,alltrees}.

**Build (each step read twice before anything runs):**
- `arch = dict(layers=L, d=D)` in the model cfg, threaded through every module that today reads the global `D_MODEL` or `tenc`'s default 2 layers (statics, input / output layers, both transformers, the prior head, the flow's context). The default (2, 64) must give **bit-identical** weights and log weights to today's code (verifier check), checkpoints carry it, the resume fingerprint includes it, and `model_from_cfg` rebuilds it. The CV gets `--layers` / `--width`; `--trees 0` already means every fit tree.
- The JAX port covers the default architecture only; the probe runs on PyTorch. If an arm wins, extending the port is a separate step.

**Pre-registered rule (epoch 24, fold 0, against (a)):**
- An arm **wins** if the monitor bound is at least **0.05 nats / tree** higher AND E1 is not worse by more than 0.002 AND size MAE is not worse by more than 1 % AND G1 is not worse by more than 0.05 yr.
- If several win, the largest monitor gain is chosen; if (d) and a capacity arm both win, the next CV uses both (their combination is not probed: recorded as untested when the CV is registered). If none wins, the next CV keeps the base network and only its length is decided.
- **Reported, not bars:** the bounds and E1-E3 at epoch 12 (speed vs level), the monitor bound at equal optimizer steps for (d), seconds per epoch and peak GPU memory per arm, the fit - monitor gap (overfitting) per arm.
- **Not decided here:** the next CV's epoch count and stopping rule (registered with its bars, using this probe's curves).

## D81 — Old-tree age shrinkage accepted as a known limitation (user, 2026-11-06: "accept the limit and document it"; "there just isn't enough data to support a tight envelope for old age trees")
- **Decision:** no further model change for the old tail. Documented for consumers in `docs/NIMIWAE_AGE_LIMITS.md` (old-tree shrinkage by true age and species, the planted 15+ in exception, unvalidated natural saplings, l0, the dominant-tree truth).
- **Evidence (committed code, `nimiwae70_score.age_limits`, cv74flow epoch 36):** by true age < 20 / 20-40 / 40-60 / 60-80 / 80+ yr: MAE 3.7 / 5.5 / 8.3 / 10.6 / 19.6, median bias +3.1 / +1.7 / -0.6 / -6.2 / -17.7; old (>= 60) bias loblolly -19.4, slash -18.0, shortleaf + Virginia -12.8, yellow-poplar -11.8, sweetgum -11.0, longleaf -8.5, other oaks -7.1, white oak -5.4. Calibrated given the prediction (deciles -0.7 to +1.3). The data: of 16,434 aged R4 loblolly (TRAIN) 184 are >= 80 yr and 23 >= 100; white oak 1,042 of 3,696.
- **Correction of the 2026-11-06 diagnosis note ("tails too thin"):** its population-tail numbers came from a one-off script that halved the posterior's probability above the median. With the committed function: trees older than 80 yr observed 1,482, expected from the posteriors 1,496, from the medians 699; older than 100 yr 285 / 347 / 31. The posterior envelope reproduces the old tail; only per-tree medians shrink. The note's statement that draws keep about two thirds of the old tail is wrong.
- **Product rule:** age distributions and cohort birth dates come from posterior draws (`sample_lineages`), never from per-tree medians. Stated in the `impute` and `sample_lineages` docstrings.
- **Re-measured every run:** `--summary --data` writes `age_limits` per epoch (by true age, old trees by species group, population tail, calibration by prediction decile).

## D80 measured (2026-11-06; frame d80, out/d80_prior_{base,new,gate}.json): FAILS, not adopted. d78 (D79) stays the age frame.
- **S1 fails:** old VAL linked site trees (>= 60 yr, 1,101): G1 16.15 -> 16.32 yr (needed: 0.25 better), bias -13.7 -> -13.8.
- **S2 fails:** G1 8.891 -> 8.904 (must not be worse); bias -1.62 -> -2.18 (|bias| +0.56, limit 0.25). G2 site 8.60 -> 8.56 and G3 western saplings 8.96 -> 8.84 improve.
- **S3 passes:** planted classes -0.52 / -0.29 / -0.36 / -0.54 / +0.05 yr, coverage 0.83-0.86; 15+ in KNOWN at -0.24 / 0.912.
- **Reported:** legacy trees (143) 18.77 -> 19.16; old pines 20.13 -> 20.55, yellow-poplar 16.71 -> 17.35, sweetgum 19.70 -> 20.09, white oak 13.61 -> 13.61, other oaks 13.98 -> 13.85. Stand coverage 98-100 %. Permutation importance on G1 (yr of MAE): DIA spread 0.12, tallest HT 0.07, trees >= 15 in 0.05, relative DIA 0.04, the rest <= 0.03.
- **Why the probe did not carry over (a reading):** the probe was a residual model trained, out of fold, on the G1 rows themselves (R4 linked site trees, scored with their tally features, on top of the posterior). The direct prior learns the stand effect from all its age records, of which 240k of 300k are western BHAGE / TOTAGE records whose stands relate to age differently; on the R4 site trees it helps the site records (G2) and the western saplings (G3), not the linked tally view of old R4 trees.
- Per the pre-registration nothing is tuned. The code stays (`nimiwae_stand.py`, `--stand`, `--compare80`), off by default; d80 is my own output and used by no run.

## D80 — Stand-structure features in the direct prior (user, 2026-11-06: "yes, write up D80"; recorded before any code)
**Why.** The old-tree regression to the mean (note below) is mostly missing information. User review of the levers: within-plot pooling of site-tree residuals punishes legacy trees in managed stands (628 trees >= 60 yr and >= 1.5x their plot-mates' mean age: MAE 15.5 -> 16.0, 56 % worse), so it is dropped; widening intervals by predicted age is circular (the old trees are the ones predicted average), dropped; species is already a feature (0.9 % of the residual variance), and species x growth rate adds nothing beyond D74 (slopes +-0.05). Stand structure, which contains no ages, is the lever left: an out-of-fold probe on cv74flow's G1 residuals gave all 8.30 -> 8.15, old >= 60 13.56 -> 12.89 (bias -9.7 -> -8.2), old loblolly 20.3 -> 18.3, yellow-poplar 13.8 -> 12.5, white oak 11.9 -> 11.5; being the largest tree of a young stand counts as evidence of age, so it acts in the right direction for legacy trees.

**Features (one committed function, `nimiwae_stand.py`, with a selftest), per plot-visit, from FIADB TREE for every source alike** (R4 site, field-age and frame records; western TOTAGE / BHAGE records): live trees (STATUSCD 1), SUBP <= 4, DIA >= 5 in (the subplot tally: one sampling design in every region, so counts compare), annual visits, natural ids (state, unit, county, plot, INVYR):
- stand: `st_n5` trees >= 5 in, `st_n15` trees >= 15 in, `st_dmax` largest DIA, `st_qmd` quadratic mean DIA, `st_dsd` DIA standard deviation, `st_hmax` tallest HT;
- the tree against its stand (its own record's DIA and HT): `st_rel_d` = DIA / st_dmax, `st_rel_q` = DIA / st_qmd, `st_rel_h` = HT / st_hmax.
- No ages, no TPA expansion, no condition ids (CONDID is visit-scoped; the probe used the plot-visit). A visit with no tree >= 5 in, or a frame record whose canonical plot key has no raw FIADB match (renumbered plots), gets missing values, which the booster handles.
- Options considered: frame records for R4 and FIADB for the west (two definitions; rejected), condition-visit stands (mixed-condition plots split; not what the probe measured), TPA-weighted stats with saplings (mixes microplot and subplot designs).

**Model.** Both D79 models (N and P) get these features in addition to the f+p set; everything else as D79 (l0 table, targets, field-age records, cross-fit, widths, routing, no sapling shift).

**New frame `d80`** = a copy of d78 with the refit prior (af_mu, af_sd, af_model, age_oof). d78 stays as the D79 state.

**Pre-registered gate (VAL, `nimiwae_age_direct.py` report; against the D79 prior on the same truth; no GPU):**
- **S1 old trees:** G1 MAE on VAL linked site trees with truth >= 60 yr improves by >= 0.25 yr.
- **S2 no harm:** G1 MAE (all VAL linked) not worse; |G1 median bias| not larger by more than 0.25 yr; G2 site not worse by more than 0.10; G3 (western TOTAGE saplings) not worse by more than 0.25.
- **S3 planted:** D79's P1 classes as before, the 15+ in known exception under its drift guard.
- **Reported, not bars:** the legacy-tree group on VAL (truth >= 60 and >= 1.5x the mean truth of the plot's other linked site trees), old-tree MAE by species group, the features' coverage (share of records with a stand), and permutation importance of the new features.
- **If a bar fails:** reported as is, no tuning. If all pass, d80 is the frame for the next age CV (registered before it runs, after D76's result).

## Note 2026-11-06: the old-tree regression to the mean, diagnosed (cv74flow epoch 36, all five folds' G1 rows; one-off reads, no decision)
- **Calibrated given the prediction:** median truth - posterior median per decile of the prediction -0.7 to +1.3 yr; sd of truth 22.2 vs of medians 18.7, correlation 0.85. Bias given the TRUE age (old -9.7, young +3.1) is the cost of missing information, not a scale error; stretching the predictions would lower it and raise the MAE.
- **Tails too thin:** by true age, share above the 90 % limit 0.01 (< 20 yr) ... 0.15 (60-80) ... 0.38 (80+). Population count of trees older than A, observed vs expected from the posteriors: 80 yr 1,482 vs 984 (medians: 699); 100 yr 285 vs 183 (medians 31). Products that draw from the posterior keep about two thirds of the old tail; medians keep half or less.
- **Stand information is strong:** residual (log truth - log posterior median) correlation with the other site trees of the same plot 0.46 (same visit, 5,990 trees) / 0.40 (any visit, 9,432 G1 rows = 51 %). Out-of-fold empirical-Bayes pooling (shrinkage fitted on the other CV folds, n / (n + 1) weighting): those rows 8.44 -> 7.73 yr, old >= 60 13.40 -> 12.08, bias -9.8 -> -7.3; all G1 8.30 -> 7.94. 86.8 % of frame records sit on a plot with at least one site tree at some visit. Raw ages of the other site trees are worse than the model (10.88 vs 8.57); it is their residuals that carry the signal.
- **Noise floor:** 3,447 re-cored R4 site trees: |change in AGEDIA - elapsed years| mean 2.36, median 0.44 (about 1.7 yr per record). Most of the 8.3 yr is model error.

**D78 / D79 amendment 1 (2026-11-06): semantic review of the code (user: "semantically double check the D78 and D79 code").**
- **Fixed, the G1 truth's l0:** the model's l0 is per tree (species and stand origin at the tree's first real record, `nimiwae_l0.tree_l0`), but the G1 truth looked it up per visit from that visit's condition, so a tree whose condition changes between planted and natural (40,238 frame trees) got a truth that jumps by 0.76 yr between its visits, and model and truth disagreed: 366 of the 18,364 site refs. Now `r4_truth_l0` uses the frame's per-tree `l0` wherever the records carry it (site_refs, nimiwae70_eval, nimiwae70_prior_read, the direct report's VAL linked set), and falls back to the record lookup on frames without it (d72: 2 / 5, unchanged). New checks: nimiwae_l0 selftest (a tree leaving the planted stratum keeps its first record's l0), verifier "G1 truth = AGEDIA + the per-tree l0 on every site ref" (18,364 refs).
- **Made explicit, the P1 population's routing:** the VAL planted check set `planted = 1` from the curation's condition code while the export routes each record by its own condition. They agree on all 113,352 VAL field-age records (0 differ; all are served by P), so nothing changed; `planted` now comes from the record's own condition, as in the export.
- **Recomputed** (refs on d78, both reports; the fitted priors are unchanged: neither change touches a training target): P1 identical (15+ in KNOWN at -1.029 / 0.908); P2 G1 8.891 vs baseline 8.846 (+0.045, pass), G3 8.959 vs 9.007, G2 site 8.603 vs 8.619; planted G1 site trees 4.35 (bias -1.10), natural 10.23. nimiwae70_verify 98 / 98 on d78, 96 / 96 on d72.
- **Read as correct:** the l0 table rules (planted median of field age - AGEDIA; western mode with an explicit tie rule; defaults as before); the targets (per age record; field ages are total ages); field-age record selection (TRAIN, planted own condition, live, first record, 5 per visit by natural-id hash); the two models (N excludes field ages, P only R4 planted records) and the shared plot hash of the cross-fit, so no frame tree's prior sees its own plot; the flag at the prior's slot, the same record the P1 15+ class predicts from; the drift guard; the sapling coupling and its judge; the product pass-through.
- **Noted, not changed:** the width booster is fitted on every training plot, so TRAIN frame trees' prior widths saw their own plot's residuals (as since D70); in the western sapling test a reused tree number could pair two trees (rare; bounded by the rate floor); a planted site record's target takes stand origin from the site tree's condition, while its tally twin's truth takes the tree's first record.

**D79 ADOPTED (user, 2026-11-06: "yes"), with the planted 15+ in class as a known exception (ACCEPT + FLAG, the curation's KNOWN pattern).**
- **Recorded values:** VAL planted, DIA >= 15 in (1,622 trees): bias -1.0293 yr (bar +-1.0), 80 % coverage 0.9075 (bar 0.70-0.90). d72's prior there: +6.83 / 0.76.
- **Drift guard** (`nimiwae_age_direct.KNOWN_P1`): a refit prints KNOWN while |bias| <= 1.0293 + 0.25 and coverage <= 0.9075 + 0.02, and FAILS as "known exception DRIFTED" beyond; if the class passes again, an INFO line suggests retiring the exception. Every other class, and P2, stays strict. The D79 report now gives P1 pass (KNOWN) and P2 pass.
- **Flag:** `B['age_known_bias']` per tree (nimiwae70.build): the tree's prior came from the planted model and its DIA at the prior's slot is >= `KNOWN_BIAS_DIA` (15 in). `sample_lineages` returns it as `age_known_bias`, so every age product can carry it. 0 on frames without `af_model` (d72). Verifier: the flag equals the rule re-derived from the frame (d78: 5 of a 100-plot VAL sample; 35 of a 300-plot sample).
- **Checks:** nimiwae70_verify 90 / 90, 97 / 97 on d78, 96 / 96 on d72; nimiwae56_verify 64 / 64; JAX equivalence on d78 PASS.
- **Consequence:** d78 (l0 table, planted model N + P, no sapling shift) is the frame for the next age CV. Its configuration and bars are registered before it runs, after D76's result.

## D79 measured (2026-11-06; d78 frame, out/d79_prior*.json, out/d78_sapling_*.json). Adoption of the planted model awaits the user.
- **Refactor check:** the restructured fit (`Fitted`, routing) with --planted-model 0 reproduces the D78 baseline report exactly.
- **Models:** N on 297,582 records, P on 83,195 (75,243 field ages + planted R4 site records). Frame priors: N 2,800,392 real slots, P 928,926 (column `af_model`).
- **P2 passes:** G1 8.898 vs baseline 8.851 (+0.047, limit 0.10); natural G1 trees 10.232 vs 10.265; planted G1 site trees 4.36 vs 4.04 (bias -1.13 vs +0.14); G3 western saplings 8.96 vs 9.01; G2 site 8.60 vs 8.62.
- **P1 fails on one class:** VAL planted bias / 80 % coverage by DIA class 1-3 -0.65 / 0.834, 3-5 -0.64 / 0.832, 5-7 +0.02 / 0.868, 7-9 -0.05 / 0.867, 9-15 +0.31 / 0.863, **15+ -1.03 / 0.908** (limits +-1.0 and 0.70-0.90). The baseline on the same VAL trees: +3.21 / 0.38, +3.35 / 0.41, +2.53 / 0.53, +1.31 / 0.65, +1.20 / 0.79, +6.83 / 0.76.
- **Per the pre-registration this is a fail and is not tuned.** Accepting it with the 15+ class as a known exception (flagged) would loosen a bar after seeing the result, so it is the user's decision.
- **Sapling coupling test (D78): the mechanism holds.** 1,114 western whorl saplings (989 plots) with an earlier annual visit (13,506 TRAIN TOTAGE saplings; 40 % at the 0.02 in / yr floor): delta -0.169 (95 % plot bootstrap -0.204 to -0.135); out of fold better in 5 of 5 folds, MAE 10.67 -> 10.21 yr (4.3 %). Rate range 1-99 %: 0.02-0.152 in / yr. Constants SAP_DELTA / SAP_RATE in nimiwae70.
- **Sapling extension judge (D78): FAILS, so saplings keep no shift.** TRAIN planted saplings with a field age (prior read alone, the D79 prior), without -> with the shift: 1-3 in (20,220) bias -0.25 -> -0.56, coverage 0.826 -> 0.797; 3-5 in (15,004) bias -0.29 -> -1.08, coverage 0.821 -> 0.728 (m_s -2.88 over 31,975 saplings of a 20 % plot sample). Planted saplings grow faster than average, and the planted prior is already unbiased there. The code stays (nimiwae70.calibrate_coupling(sapling=True), train(sapling=)), off by default.
- **Checks:** nimiwae70_verify 90 / 90 (96 with either frame; new: the frame's per-tree l0, the sapling formula off by default); JAX equivalence on d78 PASS; selftests of nimiwae_l0 (5), nimiwae_age_direct (6), nimiwae_sapling_coupling (3) PASS.
- **d72 untouched:** the D76 bundle and cv76flow still use it; every D78 / D79 change is a no-op on a frame without `l0_table.parquet` / `l0`.

## D79 — Planted conditions get their own direct model (2026-11-06; registered after D78's bars failed, before any D79 code)
**D78 measured (d78 frame, report files out/d78_prior_{base,new,bars}.json): (a) FAILS, not adopted.**
- **l0 table:** R4 planted loblolly 2.76 yr (2,515 site trees, IQR 1.00-3.04), slash 3.00 (393, IQR 1.32-3.09); no other species reaches 200. Western FIA constants for the species listed in the D78 build log. Frame trees by l0: 2.0 339,896; 2.76 319,986; 3.0 83,751; 5.0 959,552.
- **P1 (VAL planted field age, f+p):** bias 1-3 in -0.64, 3-5 -0.69, 5-7 +0.00, 7-9 +0.06, 9-15 +0.42, 15+ -0.45 yr (d72 prior: +3.8 / +4.2 / +3.3 / +2.8 / +2.2 / +1.9 on fold 0); coverage 0.84 / 0.83 / 0.87 / 0.86 / 0.87 / **0.917** (15+ above 0.90): fails on one class.
- **P2:** G1 (VAL linked site trees, 4,189) **10.56 vs 8.85 yr (+1.71, limit 0.10): fails**, bias -1.10 -> -3.19 (without the planted feature: 15.66, bias -9.75); G3 (western whorl saplings) 9.00 vs 9.01; G2 site 8.64 vs 8.62.
- **Cause:** the direct model encodes R4 site records with crown class 6 (`CC_SITE`) but predicts every R4 tally tree with its own crown class 1-5. Before D78 no training record sat in that tally region (R4, class 1-5) and the model extrapolated into it; the 75,243 planted field-age records now fill it with plantation ages, and natural tally trees are pulled young. G2 (site records, class 6) does not move.
- Per D78, nothing was tuned. d78's seq.parquet carries this failed prior; it is rebuilt by D79 (d78 is my own output and not used by any run).

**D79 design.** The user's intent, planted ages in planted conditions only, without moving natural trees:
- **Two direct models:** N = exactly the D78 baseline fit (every age record, the l0 targets, no field ages); P = planted R4 records only: R4 site records in a planted condition plus the D78 field-age records (same selection: TRAIN, first record per tree, at most 5 per plot-visit). The same features, the same 2-fold cross-fit by plot, each with its own width booster.
- **Use:** P for R4 records in a planted condition (the record's own STDORGCD 1); N for everything else (natural R4, western). A tree's prior is still read at its first record with a prior, so its model is fixed by that record's condition.
- **Options considered:** (i) give field-age records the site class 6 (they are tally trees, so planted tally predictions would not learn from them); (ii) drop crown class for R4 (loses a signal the western records use and changes every natural prediction); (iii) the two models. **(iii)**: natural predictions are those of N by construction.
- **Bars: D78's P1 and P2, unchanged.** P2's G1 is now expected near the baseline (natural trees use N; only planted site trees change).
- **Then the D78 sapling test** on N's out-of-fold priors (the western saplings use N).

## D78 — Planted field age as a direct-prior target, years to breast height per species, a sapling coupling test (user, 2026-11-06: "yes all"; recorded before any code)
User approved: (a) planted field age as a target of the direct prior, planted conditions only (lifts "STDAGE is never a target" there and only there); l0 = 2.8 yr for planted southern pines from the R4 measurement and FVS-SN for the rest; the western whorl-sapling coupling test.

**One deviation, decided before building:** FVS-SN is NOT used for l0. Its height curves (sn/htcalc.f: Carmean's form H = b1 SI^b2 (1 - exp(b3 A))^(b4 SI^b5), from ground level) inverted at 4.5 ft, at the R4 median site index (COND.SICOND, SIBASE 50, SISP = the species): loblolly 0.84 yr (SI 87), slash 1.71, longleaf 2.28, white oak 2.78, yellow-poplar 0.59. The only R4 measurement, planted loblolly, says 2.8 (below). Near the origin these curves extrapolate the stem-analysis data they were fitted to, and they fail that check by about 2 yr. Options: (1) use them anyway; (2) rescale every species by the loblolly ratio (transfers a planted-pine calibration to natural hardwoods); (3) keep 2 / 5 where R4 has no measurement. **Decision: (3).** Published years-to-breast-height tables for eastern species remain a possible later source.

**l0 table (`nimiwae_l0.py`, one committed script with a selftest; DATA/l0_table.parquet, keyed by species and planted):**
- **R4 planted:** a species with >= 200 linked site trees (am. 17 rule, TRAIN plots) in planted conditions with a field age at the same visit: l0 = median(field age - AGEDIA). Planted trees of that species only.
- **Western BHAGE records:** FIA's own constant, the modal TOTAGE - BHAGE of the species on western records carrying both (CA, OR, WA), if >= 100 records and the mode holds >= 50 % (the user's earlier instruction: these constants as l0 priors only). Used for the 'bha' age records' targets.
- **Otherwise 2 yr softwood / 5 yr hardwood,** as now.
- **One definition:** the direct prior's targets (site and bha records: a_obs + l0), the G1 truth (site_refs, the eval scripts), the frame's per-tree l0 (new column `l0`; the model's gate and the coupling calibration read it; a frame without the column keeps 2 / 5, so d72 runs are unchanged).

**Planted field-age targets in the direct prior (`nimiwae_age_direct.py`):** new source 'fld': live frame records on TRAIN plots in a planted condition (the record's own STDORGCD 1) with the curation's eligible field age (age_from_stdage: planted, FLDSZCD gate), DIA > 0, HT > 0; each tree's first such record; at most 5 trees per plot-visit, picked by crc32 of the natural id (no row order). Features as a tally tree (west 0, the tree's crown class, planted 1). They join the 2-fold cross-fit by plot, so a frame tree's prior never sees its own plot's field ages. VAL and TEST field ages stay out of fitting; VAL planted is the held-out check.

**New frame `d78`** = d72 plus the refit prior (af_mu, af_sd), the `l0` column, site refs rebuilt with the new truth, and the out-of-fold prior of every training age record (`age_oof.parquet`, for the sapling test). d72 is not modified (cv76flow runs on it).

**Pre-registered checks on the refit prior (VAL, `nimiwae_age_direct.py` report; no GPU):**
- **P1 planted:** VAL planted field age, every DIA class with >= 200 trees: |median bias| <= 1.0 yr and 80 % coverage 0.70-0.90.
- **P2 no harm**, against the d72 prior scored on the same truth: G1 (VAL linked site trees) MAE not worse by more than 0.10 yr; G3 (western saplings 1-5 in, TOTAGE) not worse by more than 0.25 yr; G2 site not worse by more than 0.10 yr.
- If P1 or P2 fails, it is reported as is, with no tuning.

**Sapling coupling test (`nimiwae_sapling_coupling.py`):** western TOTAGE saplings (1.0-3.0 in, whorl counts) whose plot has an earlier annual visit with the same tree live and measured (natural ids, consecutive annual DIA; PREVDIA is never used: at a first annual visit it often equals DIA). Rate = DIA change per year, floor 0.02 in / yr (D74). y = log TOTAGE - the out-of-fold prior's log age; x = log rate - its mean.
- **Mechanism holds** if all three: the slope delta < 0 with a 95 % plot-bootstrap interval excluding 0; out-of-fold (5 folds by plot) MAE in years with the shift delta (x - m) lower than without in >= 4 of 5 folds; pooled improvement >= 2 %.
- **If it holds:** the coupling is extended to saplings (DIA < 5 in at the prior's slot, an observed rate) with the sapling delta and the log rate clamped to the western calibration's 1-99 % range (no extrapolation beyond its support); judged on the frame's planted saplings by the prior read alone (the posterior equals the prior there, D77 finding): planted sapling bias not worse by more than 0.25 yr and coverage not lower by more than 0.02. Otherwise saplings keep no shift.

**Not decided here:** the next CV run on d78 (its bars will be registered before it runs, after D76's result).

## Note 2026-11-05: evidence for the open age items (planted saplings, l0, a sapling coupling); no decision yet
One-off reads on cv74flow (epoch 36) and the D72 frame; any number that becomes a decision will come from a committed script.
- **The posterior is the prior, saplings included.** Planted trees of fold 0 (25 % of held planted plots, 26,093 trees): the posterior median sits 0.0-0.3 yr from the prior median and the 80 % coverage is identical. Saplings with a FALSE-then-TRUE bracket (55-61 %) move 0.3 yr. Bias of the prior against the planted field age by DIA class 1-3 / 3-5 / 5-7 / 7-9 / 9-15 / 15+ in: +3.8 / +4.2 / +3.3 / +2.8 / +2.2 / +1.9 yr; 80 % coverage 0.35 / 0.35 / 0.47 / 0.52 / 0.58 / 0.65.
- **The two truths agree in planted stands.** On 3,097 linked site trees in planted stands with a field age: AGEDIA + 2 / 5 minus field age, median -0.8 yr at every DIA class; AGEDIA minus field age for loblolly (2,515 trees) median -2.76 yr, IQR -3.0 to -1.0. So the field age (guide 2.5.51: average total age of the trees in the field size class, by local procedure) is close to a measurement there, and planted loblolly reaches breast height about 2.8 yr after the field age's origin.
- **On those site trees the posterior is +0.8 yr against the field age; on the other planted trees of 7-15 in, +2.1 to +2.6 at every crown class.** Within the same 137 plot-visits, site and non-site trees have the same prior bias (+1.3 vs +1.25 yr): the gap is between plots (planted plots without a site tree run older), not between trees. The direct prior is cross-fitted (a TRAIN tree takes the fold that left its plot out), so this is not in-sample.
- **Western whorl saplings as a coupling test set:** 24,202 TOTAGE records (all 1.0-3.0 in), 7,356 with PREVDIA and REMPER >= 1 (7,119 trees), planted 0.4 %, mostly subalpine fir, Douglas-fir, Engelmann spruce, lodgepole, aspen; annual DIA growth q10 / 50 / 90 0.02 (floor) / 0.03 / 0.096 in; Spearman(log age, log rate) -0.31 before any prior. R4 saplings 1-3 in (TRAIN): planted q10 / 50 / 90 0.00 / 0.08 / 0.48 in / yr, 45 % above the western p90; natural 0.00 / 0.04 / 0.18, 24 % above.

## D77 — CV scoring of completion on the age grid, and G1 lookup baselines in every summary (user, 2026-11-05: "go ahead with 8 and 9")
**8, the scoring method.** The products integrate the age latent on the exact grid (D70 am. 18), while every CV completion score (size MAE, E1, E2, E3) used importance draws for every latent. Measured on cv74flow fold 0 (3 % of held plots, the same plots both ways): E1 0.0487 draws vs 0.0466 grid; size MAE 0.1567 vs 0.1577; E2 0.09953 vs 0.09950; E3 0.03786 vs 0.03786; earlier on the same fold, E1 0.0530 vs 0.0498. Grid costs about 23x on CPU (280 s vs 12 s), and draws scoring is about 230 s per checkpoint on the GPU.
- **Options:** (a) switch the bars to grid now; (b) grid at every checkpoint, reported; (c) grid at the last checkpoint only, reported, with a rescore path for finished runs; (d) leave as is.
- **Decision: (c), and grid becomes the scoring of completion bars registered after D76.** D76's bars were registered on importance draws and cv74flow was scored that way, so switching them now would change a pre-registered test after the fact. Every age-on run now also scores `completion_grid` at its last checkpoint (`S.completion(age='grid')`; about +1 h per run at the GPU ratio measured on CPU, reported). `nimiwae70_cv.py --rescore-grid RUN` (`GRIDRESCORE=RUN bash run.sh`) adds `scores_grid.json` to a finished run, on the same score plots and held inputs. `--d76-base` and `--summary` report the grid values (out - base deltas; fold means). G1 / G5 were already on the grid (am. 14) and are unchanged.
- **Smoke:** a 1-epoch CPU run with D74 + D76 writes completion and completion_grid; the summary and the comparison read them. The rescore reproduces the timing test's numbers and skips a done epoch.

**9, the baselines.** `nimiwae70_score.baselines(data, folds, nf)`: per CV fold, lookups fitted on the linked site trees of the other folds' TRAIN plots and scored on the fold's held plots (training mean, median, species median, species x DIA class median with fallbacks), plus the direct prior and the current curated ages. `--summary --data data` prints them next to the joint G1 per epoch and link set, and checks the trees are the ones the run scored (per-fold counts). Reproduces the one-off D74 numbers exactly; cv74flow at 36, am. 17 set: training mean 18.14, median 17.98, species median 13.28, species x DIA median 10.27, current ages 9.81, direct prior 9.16, joint 8.30; D70 set 18.28 / 18.05 / 12.93 / 9.86 / 9.49 / 8.77 / 7.97.

**Found while testing (a reading, not a change):** cv74flow's G1 is flat over training (fold 0: 8.379, 8.377, 8.377 at epochs 12, 24, 36) while size MAE improves (0.163 -> 0.152), and the joint sits 0.30 yr below the prior read alone (`mae_prior`, 8.60; cv72 joint on the same trees 8.605). For site trees the age posterior is essentially the prior with the D74 coupling: the gate only acts near birth, and the trained networks barely move these ages. The learned part of the model can matter for age only where the gate binds (saplings, late debuts), which is where items 3-5 (planted saplings, l0, a sapling coupling) sit.

## D76 — Crew misses of not-yet-listed trees in the "sampled, no record" term (user, 2026-11-05: "yes, write up the crew-miss fix"; recorded before any code)
**Problem (D70 am. 18 addendum):** a tree absent at a sampled visit before its debut can only be (a) below the tally limit, (b) on an unsampled spot, or (c) not yet at breast height. For large ingrowth with no missed code, (c) is the cheapest, so the age gate rewrites the tree's age: posterior median z0 < -2 for 0.32 % of held trees >= 5 in that debut after a sampled unrecorded visit (cv74flow fold 0, 1,260 such trees), 0 % for trees recorded from the first slot.

**Evidence (15 % of TRAIN plots, 191,888 trees, D72 frame; one-off reads, the numbers that set epsilon will come from committed code):**
- **Listed trees are almost never silently missed:** 0.03 % of sampled visits strictly inside a tree's record have no record (42 of 121,533). FIA crews reconcile every previously tallied tree, so absence after a tree is on the list stays informative.
- **New trees are missed often, mostly with a code:** of debuts after a fully sampled earlier visit, coded misses (codes 3 / 6 / 7, already the "missed" mode) are 26 % at the microplot (7,072 of 27,066) and 1.7 % at the subplot (849 of 50,003).
- **Uncoded misses of new trees:** uncoded debuts that would have needed more than 0.75 in / yr of growth above the limit since the earlier visit: 1.3 % (microplot), 1.1 % (subplot); more than 1.0 in / yr: 0.6 %, 0.4 %. Microplot pre-debut slots already carry soft FALSE labels with an error rate rho <= 0.05; subplot-level pre-debut slots have no label and rely on the "sampled, no record" term alone, which has no miss rate.

**Design:**
- **Where:** the "sampled, no record" term at PRE-DEBUT slots (t < f, the first visible record) whose tally limit is above the existence level (subplot-level slots: the term already acts there; microplot slots keep their soft labels). Post-record absences are unchanged (listed trees, 0.03 %), and coded misses keep the missed mode.
- **Form:** P(no record | z) = 1 - p_s g_t sigma(x_t) (1 - eps): a present, at-or-above-limit tree on a sampled spot is missed with probability eps. Age off (g_t = 1): the same eps in the D55 term, so the age-on and age-off arms keep comparable completion (G6, G8).
- **eps fixed from data, never learned in the joint** (a learned miss rate could make every absence uninformative): per CV run, on that run's fit plots, eps = the share of uncoded subplot-level debuts after a fully sampled earlier visit whose implied growth above the limit since that visit exceeds G_MAX, where G_MAX = the 99th percentile of annual DIA growth between consecutive measured records of 5-7 in trees on the same fit plots. Stored in the vocabulary (like the D74 coupling) and logged. Expected from the evidence: about 0.005-0.015.
- **Unchanged:** everything else in D74 + D73 (cv74flow's configuration), frame, folds, seed, epochs, scoring (importance draws; G1 / G5 on the 61-node grid).

**Checks, set now; D76 is adopted only if all pass (cv76flow against cv74flow, same folds, frame, seed, epochs):**
- **Primary:** among held trees >= 5 in at the prior's slot that debut after a sampled unrecorded subplot-level visit, the share with posterior median z0 < -2 (product grid, all five folds' held plots) falls from cv74flow's value to <= 0.10 %.
- **No harm:** G1 (both link sets) mean MAE not worse than cv74flow by more than 0.05 yr; |median bias| <= 2; G5 coverage 0.75-0.85; E1, E2, E3 Brier not worse by more than 0.002; size MAE not worse by more than 1 %; the D74 residual-slope guard still <= 0.5 |delta|.
- **Reported, not bars:** eps per fold; the same prevalence for microplot debuts; sensitivity of the primary to eps x0.5 and x2 (rescored on the trained model, no retraining); planted field age by DIA class.
- **If the primary fails:** reported as is, no tuning; the remaining fix is the breast-height size anchor (deferred in D74), because one miss per visit at eps ~ 0.01 costs about as much as moving z0 three prior standard deviations, so trees with two or more unrecorded visits may still be pulled young.

**Build (each step read twice before anything runs):** the eps calibration routine (frame-level, fit plots), the term in NIMIWAE70.cutoff_term and the age-off base term behind one flag, the same in nimiwae_jax/model.py with the equivalence check extended, verifier checks (the term against its formula; eps = 0 reproduces cv74flow's weights exactly; eps only at pre-debut subplot-level slots; calibration recovers a planted rate), the CV flag (--d76, out/cv76flow), the prevalence script as committed code (it also recomputes cv74flow's baseline value).

**D76 amendment 1 (2026-11-05): built, not yet run.**
- **Form as built:** P(no record) = 1 - p_s (1 - eps) g sigma(x) is the existing term with p_s scaled by miss_keep = 1 - eps at pre-debut subplot-level slots (1 elsewhere), so both the age-gated and the age-off terms take it unchanged; the encoder still reads the observed p_s. `nimiwae70.pre_debut_subplot`, `apply_miss`, `calibrate_miss`; `train(..., d76=)` in both backends (eps in the vocabulary and the resume fingerprint); `--d76` in the CV; run.sh `D74=1 D76=1` -> out/cv76 (Q=flow: out/cv76flow). Scoring builds apply the model's eps too.
- **Primary check as code:** `nimiwae70_gatepull.py` (the same masks as the calibration). Reproduces the baseline: cv74flow fold 0, 2 % of held plots, 0.32 % of subplot-level late large debuts below -2 (the earlier one-off number).
- **eps on real fit plots:** fold 0, 30 % of fit plots: G_MAX 0.675 in / yr (109,561 growth pairs of 5-7 in trees), 1,224 of 69,597 uncoded subplot-level debuts exceed it, eps 0.0176; 6,000 fit plots: 0.0213. Somewhat above the 0.005-0.015 expected in the design (a reported quantity, not a bar).
- **Checks:** nimiwae70_verify 87 / 87 (93 with the frame; 6 new: factor 1 when off and weights bit-identical, 1 - eps exactly at pre-debut subplot-level slots, the term against log(1 - p_s (1 - eps) g sigma(x)), weights move when on, calibration recovers a planted 3 % rate); nimiwae56_verify 64 / 64; JAX equivalence with the factor on 174 slots: pass; both backends calibrate the same eps and carry it in the vocabulary.
- **Run order:** `Q=flow D74=1 D76=1 bash run.sh cuda` (out/cv76flow), then `python -I nimiwae70_gatepull.py --data data --run out/cv76flow --device cuda` and the same for out/cv74flow (the baseline on all held plots), then `python -I nimiwae70_cv.py --out out/cv76flow --compare out/cv72_g1` and `--summary` for the no-harm bars against cv74flow's numbers.

**D76 amendment 2 (2026-11-05): semantic review of the build (user: "semantically double check the code"); still not run.**
- **Read as correct:** `pre_debut_subplot` (t < f, tally limit above existence, inside the window); `apply_miss` after the coupling in `build`, so every build with the run's vocabulary (fit, monitor, held scoring, benchmarks) carries the run's eps, and checkpoints keep it in the vocabulary; the factor enters only the cutoff-mode term (missed and interval modes never read p_s); hidden benchmark records before the first visible one get the factor, as an unlisted subplot tree would. `calibrate_miss`: growth pairs are consecutive measured visible records (hidden records have mD 0), the limit is the slot's own (`exp(llim) + HALF_UNIT`), the needed growth is a lower bound (the tree was below the limit at the earlier visit), coded misses and partly sampled spots leave both the numerator and the denominator. Both backends: eps is calibrated on all fit trees before the subsample and is part of the resume fingerprint; the JAX term is `psamp * miss_keep` (equivalence passes with the factor on).
- **Fixed:** (1) the pre-registered no-harm bars against cv74flow had no code (the am. 1 run order pointed at `--compare out/cv72_g1`, which is D74's comparison). `nimiwae70_cv.py --out out/cv76flow --d76-base out/cv74flow` evaluates all of them per epoch from the two runs' scores (G1 both link sets <= +0.05 yr, |bias| <= 2, G5 0.75-0.85, age-on E1 / E2 / E3 <= +0.002, size MAE ratio <= 1.01, residual slope <= 0.5 |delta|) plus the primary from `gatepull_e{epoch}.json`, which counts only when it covers all held plots of all five folds; it reports eps per fold (new `miss.json` per run) and the age-off deltas. Tested on cv74flow against itself: every delta 0, ratio 1, residual slope 0.0128 as recorded. (2) The reported eps x0.5 / x2 sensitivity had no code: `nimiwae70_gatepull.py --eps-scale S` rescores a D76 run with eps x S into `gatepull_e{epoch}_eps{S}.json` (no bar). (3) Am. 1 said gatepull uses "the same masks as the calibration": it does not, by design. The primary's population (pre-registered) is debuts after a SAMPLED visit at DIA >= 5 in at the prior's slot; the calibration's is debuts after a FULLY sampled visit, any size. (4) Comment of WEST_RATIO had moved onto the MISS_Q line.
- **Verifier:** two new checks: calibration ignores coded, partly sampled, microplot-level and previously recorded debuts (eps unchanged when 400 such fast-growing debuts are added); no factor at a pre-debut microplot-level slot. nimiwae70_verify 89 / 89 (95 with the frame).
- **Flaky check fixed (not caused by D76):** nimiwae56_verify N1 failed about 1 run in 3 with the same code and inputs (posterior difference ~1.6e-3; 0 on one thread, 0 within a process). The float32 passes differ by a couple of ulps from process to process (vectorised kernels), and at |lw| ~ 3e4 that moves posteriors by ~1e-3. N1 now runs in float64 with a 1e-9 bar: exactly 0 in five runs; 64 / 64. The am. 1 "64 / 64" was a passing draw.
- **Run order:** `Q=flow D74=1 D76=1 bash run.sh cuda`; `nimiwae70_gatepull.py --run out/cv76flow` and `--run out/cv74flow` (all held plots); `--eps-scale 0.5` and `2` on cv76flow; `nimiwae70_cv.py --out out/cv76flow --d76-base out/cv74flow`.

**D76 amendment 3 (2026-11-05): second read of the comparison and gatepull code (user: "semantically double check the new compare and gatepull code").**
- **Fixed in `compare_d76`:** (1) an incomplete run could adopt (fold means over whatever folds existed): new bar `complete` (all five age-on folds in both runs, with their G1 rows and coupling files); the residual slope and delta now use exactly the folds the other bars use. (2) The primary ignored the base value and trusted the stored `pass`: it is now recomputed as pre-registered, the out share below the base's AND <= 0.10 %, from files that cover all held plots of all five folds at the same epoch and eps scale 1, in BOTH runs. (3) The gatepull population is defined by the data alone, so the per-fold tree counts must be equal in the two runs (`primary_same_trees`); otherwise the primary fails. (4) No G1 rows no longer crashes (the slope bar fails). Reported in addition: the D70-set bias and coverage, the coupled G1 count.
- **Tested** on synthetic gatepull files over cv74flow scores: falls 0.32 % -> 0.05 % passes; equal shares, a half-coverage file, different tree counts, a missing base file all fail the primary; a missing fold fails `complete` and adoption.
- **Gatepull read as correct:** masks from data only; `--eps-scale` replaces the factor (it never multiplies the run's own eps); the same seed per population; held builds get the CV's inputs (HTCD for the t height model, the run's coupling and eps; no anchors).
- **Interpretation recorded:** the completion bars (E1 / E2 / E3, size) apply to the age-on arm, the product; the age-off arm's deltas are reported. Bias and G5 bars are on the am. 17 link set, as in D74; the D70 set's values are reported.

## D75 — Training in JAX (user, 2026-11-04)
User: "could you make an implementation using JAX ecosystem instead of pytorch?", then "use idiomatic jax design", "comment the code well", "jax 0.7.2 is too old use latest".
- **Stack:** JAX 0.12.0.1, Flax 0.12.12 (NNX), optax 0.2.8 (installed into FIA/.venv_fia; GPU: `pip install -U "jax[cuda12]" flax optax`).
- **Scope (decided):** training only, for the configuration the CV trains (known rule, flexible growth, no process noise, static prior; age on / off; Gaussian or flow q; D74 terms). The data build stays PyTorch / NumPy (preprocessing both backends must share); scoring, the CV hook and the flow check keep using the PyTorch module. Options: (a) port everything (scoring and benchmarks too: large, every benchmark re-verified); (b) training only with weight transfer, chosen: the costly GPU part moves, the scoring code is unchanged and already verified.
- **Design:** package `nimiwae_jax/` (flow.py, model.py, weights.py, train.py, equivalence.py). The model has an `encoder` subtree (statics, transformer, flow) and a `generative` subtree (prior, decoder, scales), so the two gradients route by subtree: one forward pass, one vjp, two cotangents (the bound's -softmax(lw)/n for the generative side, DReG's -sg(w~)^2/n for the encoder), as nimiwae70.train. Optimizer: optax clip_by_global_norm(5) + contrib.schedule_free_adamw, the same algorithm as nimiwae70.ScheduleFreeAdamW except that optax's warmup starts at learning rate 0. The frame sits on the device once; batches are gathered by index inside the jitted step; matmuls at full float32 (no TF32).
- **Weights:** one table (`weights.pairs`) maps every PyTorch parameter to its Flax variable and back (Linear transpose, fused attention in-projection split into query / key / value heads); every PyTorch parameter must be paired except lsH under the t height model, which PyTorch never trains.
- **Equivalence (equivalence.py, real batch of 300 frame trees with 13 anchors, 131 coupled trees, 23 visual heights), all six configurations (age on / off x Gaussian / flow x Gaussian / t height):** log weights and DReG weights within 3e-7 relative, both gradient sets within 1.8e-5, weight round trip exact. The first attempt failed on the flow configurations: a test perturbation of 0.2 on every flow weight made the splines so steep that inverting them was ill-conditioned in BOTH frameworks (float64 round trip 9.6 in each; forward passes agreed to 1e-14), so the port was exact and the test was not; the flow perturbation is now 0.02 (a trained flow's last layers average |w| ~ 0.004). nimiwae70_flowcheck now reports the flow's forward-inverse round trip on a trained checkpoint (smoke 2.5e-6).
- **Smoke (CPU, 6,000 trees, D74, 2 epochs):** trains with both proposals; the hook receives a PyTorch NIMIWAE70 with the averaged weights; epoch after compile 7 s (flow) vs about 11 s in PyTorch.
- **Bundle:** `BACKEND=jax bash run.sh cuda` (output folder with _jax, e.g. out/cv74flow_jax), runs the equivalence check on the GPU machine first, sets XLA_PYTHON_CLIENT_PREALLOCATE=false (several processes per GPU). Runs record the backend in q.json; a folder refuses another backend.
- **Not a result yet:** JAX and PyTorch runs differ in noise draws, so their CV numbers agree only statistically; a backend comparison on the same folds is the check.

**D75 amendment 1 (2026-11-04): semantic review of the JAX code; resumable training (user: "if the training is interrupted, it currently restarts the epochs from zero").**
- **Review findings, fixed:** (1) optax's warmup with 0 steps holds the learning rate at 0 forever (PyTorch guards with max(1, warmup)); JAX now passes max(1, warmup) (only runs under about 20 steps were exposed; the CV warms up about 1,400). (2) to_torch built tensors from read-only JAX arrays (warnings only); now copies. Everything else read as equivalent: gradients (both cotangents), routing, initialisation identical to PyTorch's (same build, calibration, subsample, init order and seed), batch partition, averaged-weight evaluation, weight table completeness and inverses.
- **Equivalence extended:** forced branches the real batch lacks (20 moved trees, 30 benchmark-only interval slots), both proposals: within 6e-7 / 5e-6. Optimizer: optax clip + schedule_free_adamw vs nimiwae70.ScheduleFreeAdamW + clip_grad_norm_ on the same 5-gradient sequence (clipped steps included): y and x within 7e-7.
- **Resume (both backends):** `train(..., state_path=)` saves after every epoch, after its hook, atomically (temporary file then rename): parameters, optimizer state (Schedule-Free z, x, second moments, step and weight sums; optax state via nnx.to_pure_dict), batch-order and noise RNG states (numpy, torch / CUDA, JAX key) and the history, with a fingerprint of the setup (backend, trees, epochs, K, batch size, seed, lr, q, cfg, D74, calibrated coupling); a different setup refuses to resume. The CV driver passes f*_age*/train_state.pt (.pkl for JAX), reloads curve.json and scores.json when resuming, and replaces a curve point of a redone epoch instead of duplicating it.
- **Tested:** 3 epochs straight vs interrupted inside epoch 3's hook and resumed: bit-identical weights and identical losses, PyTorch and JAX (CPU). On a GPU, kernels are not bitwise deterministic, so a resumed run matches statistically.
- **Runs started before this change** have no state file and still restart from epoch 0 once.

**D74 amendment 1 (2026-11-03): build notes and two changes, made before any D74 result.**
- **Observed, not latent, growth rate.** The coupling reads the tree's observed log DIA growth rate (first to last measured visible record, >= 1 yr apart, floor 0.02 in / yr), the quantity the calibration regresses on, so prior and calibration agree by construction and the two-stage refit is dropped. No path from the other latents into age opens; the exact grid is unchanged. Hidden records have mD = 0, so benchmarks never read them.
- **The am. 12 guard becomes a residual check.** With a data-defined shift, the posterior's age-on-rate slope on held trees equals delta by construction, so the planned slope bar tested nothing. Replaced by: on held G1 trees with a shift, regress log truth - log posterior median on the log rate; |slope| <= 0.5 |delta| (too strong a coupling gives a negative slope, too weak a positive one).
- **Age-off arm:** with D74 it gets the same Student-t height model (G6, G8 compare like with like), no anchors and no coupling.
- **G1 sets.** site_refs.parquet now holds the am. 17 set (18,364 TRAIN links; 18,362 shared with the D70 set, same ages); the D70 set is site_refs_d70.parquet, reproduced bit-identically. Every scoring reports both from one grid pass. cv72's checkpoints are rescored on both (`--rescore-g1`), so the D74 bars compare the same trees (fold 0: 3,751 vs 4,204 trees, D70 count equal to cv72's).
- **HTCD** (ht_refs.parquet, from FIADB TREE at the same visit; split tree numbers mapped by TREE mod 100000): 3,727,795 of 3,729,318 real slots; 1: 3.48 M, 2: 47k, 3: 8.6k, 4: 92, null: 189k. Modelled heights barely reach the curated frame.
- **The frame is unchanged** (seq md5 0b63609e...), so cv74 and cv72 differ only in the model.
- **Smoke (CPU, 3,000 fit plots):** calibration on 1,345 anchor rows gives delta -0.173 and width factor 0.915, matching the standalone analysis (-0.18, 0.91); class means of the log rate 1: -1.46, 2: -2.00, 3: -2.04, 4: -2.75, 5: -2.92; 66k of 139k trees shifted, mean shift 0.000; no anchors in held builds; checkpoints reload with the coupling; the age-off D74 arm trains.
- **Checks:** nimiwae70_verify 73 / 73 (79 with the frame; 13 new: rate, la features, anchor slot, HTCD classes and masking, shift formula and eligibility, coupled ages, anchor term, Student-t against torch.distributions, calibration recovers a planted delta, grid exactness with a shift); nimiwae56_verify 64 / 64; audit and CV selftests pass.
- **Run order (bundle run.sh):** `G1RESCORE=out/cv72 bash run.sh cuda`, then `D74=1 bash run.sh cuda` (out/cv74), then `python -I nimiwae70_cv.py --out out/cv74 --compare out/cv72_g1`, and `--summary` for G6 / G8.

## D73 — Optional flow proposal q for the joint age model (user, 2026-11-03)
User: "Could you make the training optionally use a flow-based q ? but first check what the state of the art is". Off by default; `--q flow` (CV) / `Q=flow bash run.sh` (bundle, into `out/cv72flow`).
- **Literature (2026-11-03):** Agrawal, Sheldon & Domke 2020 (arXiv 2006.10343): real-NVP coupling flows with importance weighting and DReG / STL; >= 1 nat over full-rank Gaussians on about half of 30 models; DReG needs a second (inverse) pass. Durkan et al. 2019 (arXiv 1906.04032): rational-quadratic spline couplings, same analytic inverse as affine, far more flexible; the default conditional flow of sbi / zuko. Kingma et al. 2016 (IAF): one-pass sampling, but the density at a given z needs one pass per dimension. TarFlow (Zhai et al., ICML 2025, arXiv 2412.06329): transformer autoregressive flows for images, sequential inverse. Tucker et al. 2018 (arXiv 1810.04152): DReG holds for any reparameterised q.
- **Options:** (a) full-covariance Gaussian; (b) affine (real-NVP) coupling; (c) RQ-spline coupling; (d) IAF / autoregressive; (e) continuous flow / flow matching.
- **Decision: (c), conditional on the encoder's tree state.** DReG and the exact age grid both need log q at a given z, so the inverse must be one pass: coupling, not IAF or ODE flows. Splines over affine for flexibility at the same cost. (a) is subsumed by stacking, and a non-Gaussian, multimodal posterior (e.g. a size path consistent with two growth histories) is the case worth testing.
- **Design (`nimiwae_flow.py`):** e ~ N(mu, sigma) from the encoder as before; z0 (age) = e0 untouched; z_rest = T(e_rest; c), c = the encoder's tree token, T = 6 coupling layers (masks cycle even / odd / low / high half), 8 bins on [-5, 5], identity tails, MLP 64 x 2 per layer, last layer zero so T starts as the identity (the flow q starts exactly as the Gaussian q). log q(z) = log N(e) - log |dT/de|. q(z) = q(z0) q(z_rest), so the exact age grid (D70 am. 14) is unchanged: it draws z_rest from the flow and adds back q(z0 = g). Age off: all 16 dimensions flow.
- **DReG:** the density uses detached Gaussian, context and flow weights (`torch.func.functional_call`), z keeps its path; the flow weights are encoder parameters. Hooks `sample_z` / `log_qz` in `nimiwae56`; the Gaussian path is unchanged (same draws, same formula).
- **Checks** (`nimiwae70_verify.py` section 16, 18 new, 66 / 66 with the frame): spline derivative and inverse against autograd in float64 (1e-14 / 1e-12); flow log-determinant against the autograd Jacobian; flow at initialisation = Gaussian q (same draws, lw within 1e-4); z0 untouched; forward density = inverse density; DReG weights equal lw in value, train the flow and hold every q parameter fixed; no-limit grid posterior is the prior under a perturbed flow; checkpoints rebuild from cfg (pre-D73 checkpoints load as Gaussian). `nimiwae56_verify` 64 / 64.
- **Verifier fix, found while checking (not caused by D73):** `nimiwae56_verify` N1 failed on the D72 frames (also at HEAD): an untrained model gives |lw| ~ 59,000 on some trees, where float32 spacing is 0.004, and the check compared lw to an absolute 1e-5. The lw comparison is now relative (1e-5 of the scale); the posterior comparison stays absolute. Standalone it differs by 0.0; after another check it differed by 2 ulps.
- **Age grid without the inverse (second read):** the grid used to score its fixed draws through the flow inverse. Where a trained spline is flat (slope ~1e-3, allowed by MIN_D), the float32 inverse misses e by ~3e-3, up to ~0.4 nats of log q at sigma 0.018. It now takes the exact log q(z_rest) of the draws from the forward pass (`joint(..., lqz=)`), and asserts age on. DReG keeps the inverse: only its gradient is used.
- **Cost (CPU smoke, 4,000 trees, K 16):** 7 s vs 5 s per epoch, +120k parameters (163k to 283k).
- **Pre-registered comparison (cv72flow vs cv72, same folds, frame, seed, epochs):** adopt the flow only if, at the epoch chosen for the Gaussian run, the mean monitor bound improves by >= 0.05 nats per tree in at least 4 of 5 folds, the monitor gap (fit - monitor) is not larger by more than 0.02, and every D72 bar that passes for the Gaussian run still passes (G1 MAE also not worse by more than 0.1 yr). Otherwise the Gaussian stays and the flow remains an option. ESS is reported, not a bar.

**D69 amendment 2 (2026-11-01): the id change on the regional fit.** Am. 1 guessed a regional fit would move less. It moved more. Step 2 rerun on the same data with only `natural_record_id` changed: natural saplings under 5 in +0.58 yr mean, 0.84 mean absolute, 3.4 at the 99th percentile (596,563 records); natural 5+ in -0.01, 0.18; planted under 5 in -0.08, 0.34; planted 5+ in 0.00, 0.10. No estage age changes. The data changes of steps 2-3 alone move natural saplings -0.09 yr. Out-of-fold errors are unchanged, because those saplings are not scored. Reading: natural sapling ages sit outside the model's training sizes, so they depend on the bootstrap draw by about half a year. They are not stable values; the joint age model (D70) replaces them.

**D66 amendment 2 (2026-11-01): float aggregates in sorted order.** The final regional pair differed on one `cohort_disturbance` row: `would_be` sat on a 6-decimal rounding boundary, so summing in another order rounded it the other way (6949585.934721 vs 6949585.93472). Rounding had only made this rare. Every float sum, mean and std in a keyed aggregate now sorts first (SQL `SUM(... ORDER BY ...)` for the forest proportions). Lint L8 rejects the unsorted form.

## D71 — Live R4 DB replaced: natural ids, no CN logic, closure fix (2026-11-01)
- **Build:** commit acab08f, all 8 states, one fit scope. `FIA/truth/fia_truth_r4.duckdb` replaced once; the previous DB is kept as `fia_truth_r4.pre_d69.duckdb` until the user drops it.
- **Checks passed:** verifier 219 pass, 0 fail, 4 KNOWN cells; plain and shuffled builds at different thread counts identical on all 40 tables; lint clean; `retally_audit.py` reproduces 392 of 395 values, and the other 3 are break coverage, with moves not in breaks going from 403 to 0.
- **Skipped:** the verifier's subset two-thread-count section (e, D40); the full-region pair covers more.
- **Old vs new, R4:** curated_trees 4,496,120 to 4,522,556 (26,436 closure dead records, 11,918 cut); live records and DIA unchanged, 3,729,318 in both. Trajectories 4,845,688 to 4,838,871. Sim A 3,940,757 to 3,934,023; phantom rows 211,439 to 204,705. Sim B 2,293,491 to 2,293,520. Drops 263,183 to 263,200. Breaks 13,734 to 24,212. cond_link 238,106 to 131,311. Disturbed subplots 73,581 to 74,184 of 129,227.
- **Tree fates:** censored_procedural 91,021 to 64,585; dead 269,851 to 284,370; silvicultural_death 350,102 to 360,511; diverted_landuse 36,647 to 38,156; disappeared_inferred_removal 48 to 21.
- **Ages:** mean change +0.04 yr, 0.12 absolute. Model ages +0.15 yr, estage ages +0.0003 yr. Part of this is the D66 revision, which the previous live DB did not have; the rest is the redraw of D69 am. 2.
- **Not run on the new DB:** any consumer, calibration or training; `nimiwae56_verify`. Results on the old DB are not comparable with new ones.

**D70 amendment 2 (2026-11-01; user: use structured growth for the joint model).** Reason: with flexible growth, age is tied to size only at the first slot; structured growth shares the size response, so age and size stay consistent along the whole path. The joint model keeps the D56 per-interval noise (structured form, rate · exp(σ u - σ²/2)), so a tree can depart from the shared response in an interval while its age stays exact. This reverses the earlier growth selection for this model only. Cost on record, D55 VAL, V1 known + flex vs V3 known + struct: size MAE log DIA 0.198 vs 0.247, E1 Brier 0.126 vs 0.144, E2 Brier 0.152 vs 0.175, E3 Brier 0.078 vs 0.062, ESS 2.8 vs 1.8, bars 3 vs 2. Expected risks to score: ages pulled toward the mean, suppressed-then-released trees, and an overconfident b that makes the E1 bound too sharp. Bars are set before scoring.

**D70 amendment 3 (2026-11-01; user, after seeing the bias risks: do not use structured growth). Replaces am. 2.** The joint model keeps flexible growth, the D55 and D56 selection, with no per-interval noise (D56 selected the base arm). The gap am. 2 was meant to close is closed by scoring the shared age-size curve at every slot: log D_t ~ N(log S(t - b; species, site, soil, climate, v(z)), sigma_S). Age stays exact through b. The tie between age and size is soft, so a suppressed or released tree can leave the curve at a cost, and sigma_S is learned and monitored so it cannot swallow the constraint.

**D70 amendment 4 (2026-11-01): build notes and bars, set before any training.** `nimiwae70.py`, `nimiwae70_verify.py`, `nimiwae_age_prep.py`.
- **Birth anchor:** b = t_N - a_N, a_N > 0, N the frame's last slot. The first version anchored at the first slot, which forced birth before every slot and made the E1 bound impossible; the verifier now tests birth inside a lineage. t_N is known context, so the birth date cannot leak the tree's record pattern.
- **Western ages go through the curve, not lineages.** Those regions have no curated lineages (D70), so TOTAGE and BHAGE records train and test the curve as site trees do. R4 lineages reach age only through the curve.
- **Crown class in the curve:** delta(cc), with site trees as their own class. Western CCLCD identifies the crown effect; the site-tree class is its selection offset. Years to breast height come from the curve, TOTAGE none.
- **Frame fix:** cut closures (STATUSCD 3, 11,918 records) had no dead date in the frame; `dr` now reads STATUSCD 2 and 3.
- **Bars (VAL for choices; TEST once). All must pass before these ages replace `estimated_age`.**
  - G1 site-tree age, linked held-out trees: MAE at or below the current `estimated_age` on the same trees; |median bias| <= 2 yr. Linked = exact DIA and exact height tier, scoring only, because the anchor decision is open.
  - G2 curve age on held-out records, by source: |median bias| <= 3 yr; tally trees by crown class: overtopped |median bias| <= 5 yr.
  - G3 small trees, RSCD 22 and 26 held-out, 1-5 in: |median bias| <= 3 yr.
  - G4 stability: two seeds, natural saplings under 5 in: mean age differs by <= 0.2 yr (the current imputation moves 0.58 yr with a redraw).
  - G5 calibration: 80 % interval of predicted age on G1 trees covers 0.75-0.85.
  - G6 no harm to completion, against age off on the same data: size MAE log DIA at most 5 % worse; E2 and E3 Brier at most 0.005 worse.
  - G7 sigma_S stays between 0.05 and 0.5, the range where the curve neither forces the path nor stops constraining it. Reported every epoch.
  - G8 E1: on the hidden-number benchmark, E1 Brier at least 0.005 better than age off. If this fails the age bound stays off E1; the ages may still pass the rest.

**D70 amendment 5 (2026-11-02): end-to-end audit, `pipeline_audit.py`, `docs/PIPELINE_AUDIT.json`.** Truth DB, frame, age records and the joint model on real data.
- **Found by review, fixed:** E1 had no code (pre-move FALSE labels stayed); unborn trees could carry tally size; `predictions` and `stand_totals` used the base build and would have crashed; nothing kept validation records out of fitting. Fitting now asserts train split, first record per tree, ages within range.
- **Found by running, fixed:** the frame's final query took hours at regional scale because `t.tree IS NOT NULL` in a join's ON clause forced a nested-loop join. Moved to the select, the frame builds in 42 s and steps are timed. County tests were too small to show it. The age prep's correlated NOT EXISTS hung; a window replaces it. Cut closures had no dead date in the frame.
- **Soil:** `TreeAgeTransformer/tree_age_output/solus_soil.parquet` is NaN in every field on all 389,614 plots, so its null count of 0 meant nothing. Replaced by `soil_extract.py` and `FIA/nimiwae_r8/solus_plot.parquet`: 0-30 cm depth-weighted, restriction and bedrock depth, real values on 99.1 % of frame plots and 98.7 % of age records. TreeAgeTransformer read the same empty file; what used it is unchecked.
- **Age records:** identical repeated site-tree rows count once. Ages above 400 yr are out of fitting (`fit_ok`), 5,054 records, all but a handful western. TOTAGE keeps 24,202 of 127,047 records because 102,845 are woodland species measured at root collar; all kept are under 5 in. No tree has both TOTAGE and BHAGE at breast height, so years to breast height are identified only across sizes.
- **Check changed after seeing data:** A7 first capped ages at 1000 yr, then required site trees <= 400 yr. Both were guesses, not G bars. Western ages above 1000 yr are long-lived species. The one R4 site tree above 400 yr, a 9.9 in chestnut oak at 458 yr, looks like a recording error and is out of fitting by the cap; two yellow-poplars at 318 and 368 yr stay in and are suspect. A7 now tests only that fitted ages stay in the curve range.
- **Result:** audit all pass; `nimiwae56_verify` 64 of 64 in 4 of 5 runs on this code, N1 failed once (9.8e-03 on log weights near -3000) and has not been reproduced, cause unknown; `nimiwae70_verify` 17 of 17.

**D70 amendment 6 (2026-11-02; user chose the prior).** Years to breast height: one value per species group, log l ~ N(log l0, 0.3), l0 = 2 yr softwood, 5 yr hardwood, the values verifier (k) already uses. One prior term per group enters the objective, scaled like the rest. Report how much E1 moves when l0 shifts by 2 yr. The prior stays valid if the model later trains on all regions: only RSCD 22 and 26 hold TOTAGE or BHAGE, so elsewhere it keeps most of the weight.

**D70 amendment 7 (2026-11-02): first dev run failed; the birth date collapsed.** 150,000 trees, 4 epochs, GPU, seed 0, VAL. G1 fail (MAE 29.4 vs current 9.4, bias -25.6), G2 fail (site +0.4 passes; BHAGE +4.4, TOTAGE -11.2, overtopped -14.4), G3 fail (-9.2), G5 fail (0.01), G6 fail (size 24.5 % worse; E2, E3 pass), G7 pass (0.22), G4 not run, G8 unusable.
- **Cause:** predicted age at the last slot was 30.4 +- 1.0 yr for every tree, 30.3 yr at 1-3 in and 30.3 yr at 15+ in, correlation with log DIA 0.08. Vigour v(z) had sd 0.67 and no cost, so it absorbed all size and b stayed constant. More epochs would not fix it.
- **Change:** v = tau (z_0 - mu_0) / sigma_0, so under the prior v ~ N(0, tau), with tau the between-tree spread the age records identify. No bar changes.
- **E1 benchmark bug:** `bench_sizes` required `cond_status == 1`, a column null since D55 am. 7, so the benchmark held only TRUE labels and E1 scored nothing. Fixed. E1 from frames after am. 7 must be rechecked, `truth_v1` included.
- **Curve shape to watch:** inverted on site trees, bias runs -9 yr at 5-8 in to +18 yr at 16+ in. Inverting size given age spreads ages too wide; lineage ages should improve on this through the prior on b, and G1 will show it.

**D70 amendment 8 (2026-11-02): birth head on a log scale.** With vigour fixed, a 30,000-tree test still gave ages of 26.8 to 27.9 yr across all sizes, correlation with log DIA 0.46. The head output years through softplus from a start near 25, and at a learning rate of 1e-3 its weights could not span tens of years. It now outputs log age.

**D70 amendment 9 (2026-11-02): the curve width collapsed; the curve term moves to measurements.** Run d70b (400,000 trees, 12 epochs): `sd_S` fell from 0.23 to 0.013, below G7's 0.05, tau rose to 0.53, and the loss went to -7.7 against about +0.1 with age off. Cause, a design error: the curve term scored the latent size path, which is deterministic given z, so it is a density on the model's own output with no entropy term. The path can sit on the curve, and each slot earns log(1 / sigma) without limit.
- **Change:** the term reads measured log DIA at visible records, with a fixed width SIG_S = 0.15, so it is a likelihood of data and cannot grow without limit. Records use the same width. Hidden visits and unmeasured slots are no longer pulled toward the curve, which should also ease G6. Unmeasured slots are still limited by the unborn rule and by growth being monotone.
- **G7 no longer applies:** it tested a learned width that no longer exists. This retires a bar rather than loosening it, and the reason is recorded here.
- **SIG_S = 0.15 is a judgement**, between the size measurement error and the between-tree tau. Sensitivity to be reported.

**D70 amendment 10 (2026-11-02): second dev run, scored on VAL. No bar passes except site-tree bias in G2; the ages are not used.** 400,000 trees, 12 epochs, GPU; `FIA/nimiwae_r8/out/d70b_report.json`.
| Bar | Target | Result | |
|---|---|---|---|
| G1 linked trees | MAE <= current 9.4; bias <= 2 | MAE 18.8; bias +7.2 | fail |
| G2 records | bias <= 3 by source | site -0.02; BHAGE +3.3; TOTAGE -5.2 | fail, site passes |
| G2 overtopped | bias <= 5 | -16.9 | fail |
| G3 1-5 in | bias <= 3 | -9.0 | fail |
| G4 two seeds | <= 0.2 yr | 3.0 yr mean, 5.1 per tree | fail |
| G5 coverage | 0.75-0.85 | 0.41 | fail |
| G6 completion | size <= 5 % worse; E2, E3 <= 0.005 worse | size 11 % worse; E2 +0.001; E3 +0.000 | fail on size |
| G8 E1 | >= 0.005 better | 0.016 worse (0.077 vs 0.061, n 3,423, base 0.83) | fail |
- **Better than the first run:** G1 MAE 29.4 to 18.8, bias -25.6 to +7.2, coverage 0.01 to 0.41, size penalty 24.5 % to 11 %. No collapse: loss, tau and sd_disc level off.
- **Implausible ages:** 1.7 % of validation trees above 200 yr, 42 of 38,839 above 400 yr, up to 754 yr.
- **Years to breast height:** reach 34 yr in some groups against l0 of 2 and 5, so one prior term per group is too weak against the records; l is absorbing curve misfit.
- **Crown:** bias runs from +47 yr (CCLCD 2) to -17 yr (CCLCD 5), so a crown offset on the curve does not capture it.
- **Reading:** age is poorly determined by DIA through an inverted curve; tau 0.43 in log size spreads ages widely. The current imputation stays.

**D70 amendment 11 (2026-11-02; user asked): Schedule-Free AdamW available.** `ScheduleFreeAdamW` in `nimiwae70.py`, `--opt sf` (Defazio et al. 2024, arXiv 2405.15682): lr 1e-3, beta 0.9, warmup the same 5 % of steps, no Polyak step because this loss has no zero floor. Evaluation uses the averaged weights. An optimizer comparison needs both arms on the same optimizer. Bars unchanged. Expected effect: stable late training and anytime stopping; it does not address the design limits of am. 10.

