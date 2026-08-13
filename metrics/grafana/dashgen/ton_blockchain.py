"""TON Blockchain: chain state, where block-production time goes, and external messages."""

from .lib import (
    JOB,
    JOB_SEL,
    NODE,
    SEL,
    SLOT,
    agg_line,
    agg_timeseries,
    agg_variable,
    attributed,
    chain_timeseries,
    dashboard,
    failure_bands,
    fleet_timeseries,
    gauge,
    histogram_quantile,
    line,
    of_target_bands,
    plain_stat,
    rate,
    ratio,
    reference_line,
    row,
    same_reporters,
    sel,
    series_style,
    slot_variable,
    stacked_timeseries,
    standard_variables,
    summed,
    table_legend,
    threshold_lines,
    thresholds,
    unstacked_marker,
    unstacked_total,
    variable_custom,
    worst_node_stat,
)

SELF = "ton-blockchain"
RATE = "$__rate_interval"
# $chain expands to "master|-1" or "shard|0", so one value filters both chain= and workchain=.
CHAIN = "~${chain:raw}"

# The collator's outer phases in the order it runs them (timer scopes in collator.cpp), so the
# stacked pipeline reads bottom-to-top as the block being built; whatever the phase timers do not
# cover becomes "active other". final_storage_stat is carved out of combine's window, so it sits
# just before it.
PIPELINE_ORDER = ("preinit", "queue_cleanup", "dispatch_queue", "import_internals",
                  "import_externals", "process_new_msgs", "enqueue_new_messages",
                  "final_storage_stat", "combine_account_transactions", "create_shard_state",
                  "create_block", "create_collated_data", "create_block_candidate")
PIPELINE = "~" + "|".join(PIPELINE_ORDER)

# The validator's phases in the order validate-query runs them (validate-query.cpp), the four
# transaction timers where the per-transaction checking happens. Validation work can run in
# parallel contexts, so these are drawn as lines and never stacked.
VALIDATION_ORDER = ("unpack_block_candidate", "process_mc_state", "validate_block_tlb",
                    "unpack_state", "unpack_block_data", "precheck_account_updates",
                    "precheck_account_transactions", "precheck_msg_queue",
                    "unpack_dispatch_queue", "check_in_msg_descr", "check_out_msg_descr",
                    "check_dispatch_queue", "check_processed_upto", "check_in_queue",
                    "trx_tvm", "trx_storage_stat", "trx_other", "check_transactions_other",
                    "check_new_state")
VALIDATION = "~" + "|".join(VALIDATION_ORDER)
TRANSACTIONS = "~trx_tvm|trx_storage_stat|trx_other"
REJECTED = "!~accepted|duplicate|reprioritized"
STORAGE_OPS = ("~check_signature_consensus|apply_block_to_state(_fast)?"
               "|serialize_state(_to_file)?|transaction_storage_stat_[ab]"
               "|cell_(load|store|store_refcnt_diff)"
               "|celldb_(store_cell|store_cell_multi|prepare_stats|gc_cell)"
               "|rocksdb_commit_(write_batch|transaction)|fd_sync")


def blocks(kind="collated", *, over=RATE, node=False, **labels):
    """Blocks collated or validated; chain truth uses every reporter unless `node` is set."""
    reporters = NODE if node else JOB
    return f"rate(ton_{kind}_blocks_total{sel(**reporters, chain=CHAIN, **labels)}[{over}])"


def per_block(numerator, *, by=None, kind="collated", over=RATE, group_left=False):
    """A rate divided by the blocks it went into; where nothing was produced, no series.

    `group_left` joins on `by` rather than matching label sets, for a numerator carrying labels
    (a phase, say) that the block count does not.
    """
    made = summed(by, blocks(kind, over=over, node=bool(by and "instance" in by), result="ok"))
    join = f" on ({by}) group_left ()" if group_left else ""
    return f"{numerator} /{join} ({made} > 0)"


def share_of_block(numerator, *, kind="collated"):
    """Per-block share for a stacked breakdown: a scalar divisor keeps the phase label."""
    made = summed(None, blocks(kind, result="ok"))
    return f"{numerator} / scalar(clamp_min({made}, 1e-9)) and on () ({made} > 0)"


def phase_seconds(operation, *, node=False, **labels):
    """The block-processing timer for one operation and phase of the selected chain."""
    scope = sel(**(NODE if node else JOB), operation=operation, chain=CHAIN, **labels)
    return f"ton_block_processing_seconds_total{scope}"


def stage(operation, *, node=False, **labels):
    """Seconds one phase of collating or validating spends per second, chain-wide."""
    return f"rate({phase_seconds(operation, node=node, **labels)}[{RATE}])"


def collated_seconds(clock, phase):
    """Chain-wide collation seconds for one clock and phase set."""
    return summed(None, stage("collate", clock=clock, result="ok", phase=phase))


def phase_per_node(operation, phases, kind):
    """Seconds one node spends in each phase, per block it collated or validated itself.

    The chain-scope phase panels answer "where does a block's time go"; this is the same
    decomposition kept per node, which is what answers "and on which node".
    """
    spent = summed("job, instance, phase",
                   stage(operation, node=True, clock="real", result="ok", phase=phases))
    return per_block(spent, by="job, instance", kind=kind, group_left=True)


def clamped_gap(minuend, subtrahend):
    """A residual bucket: two totals differenced, charged per block, never negative."""
    return f"clamp_min({per_block(f'({minuend} - {subtrahend})')}, 0)"


def error_share(kind, by=None):
    """Failed attempts over all attempts of one production stage."""
    node = bool(by and "instance" in by)
    return ratio(summed(by, blocks(kind, node=node, result="error")),
                 summed(by, blocks(kind, node=node)))


def rejections():
    """Admissions the mempool refused, by reason."""
    return f"rate(ton_mempool_ext_admission_total{sel(**NODE, outcome=REJECTED)}[{RATE}])"


def evictions():
    """Externals dropped from one node's mempool without being applied, by reason."""
    removed = rate("ton_mempool_ext_removed_total", "reason, job, instance", over="5m",
                   reason="!applied")
    return f"{removed} > 0"


def collating(by):
    """Collation seconds per block, with the wait for externals taken out."""
    def phase(name):
        return summed(by, stage("collate", node=bool(by and "instance" in by),
                                phase=name, clock="elapsed", result="ok"))

    return per_block(f"({phase('total')} - {phase('wait_externals')})", by=by)


def collation_rate(metric):
    """A per-collation counter for the selected chain."""
    return f"rate({metric}{sel(**JOB, chain=CHAIN)}[{RATE}])"


def by_source(metric):
    """Block arrivals per source, as a share of the blocks the node actually applied."""
    def arrivals(name, by):
        return summed(by, f"rate({name}{sel(**NODE, workchain=CHAIN)}[{RATE}])")

    applied = arrivals("ton_first_received_total", "job, instance")
    return summed("source", f"{arrivals(metric, 'source, job, instance')}"
                            f" / on (job, instance) group_left() ({applied} > 0)", agg="avg")


def masterchain_rate(over):
    """Masterchain blocks/s: the seqno delta when every node reports arrivals, else their median."""
    seqno = f"ton_masterchain_seqno{JOB_SEL}"
    arrivals = f"ton_first_received_total{sel(**JOB, workchain='-1')}"
    delta = f"clamp_min((max({seqno}) - max({seqno} offset 1m)) / 60, 0)"
    everyone_reports = same_reporters(seqno, arrivals)
    median = f"quantile(0.5, sum by (job, instance) (rate({arrivals}[{over}])))"
    return f"({delta} and on () ({everyone_reports})) or {median}"


def shard_rate(over):
    """Shardchain blocks/s as the median node's first-arrival rate."""
    arrivals = f"ton_first_received_total{sel(**JOB, workchain='0')}"
    return f"quantile(0.5, sum by (job, instance) (rate({arrivals}[{over}])))"


def shard_collations(over):
    """Shard blocks this fleet collated successfully - the denominator of the two shard tiles."""
    return summed(None, f"rate(ton_collated_blocks_total"
                        f"{sel(**JOB, chain='shard', result='ok')}[{over}])")


def collation_budget(over):
    """Collation seconds per produced block, minus waiting, as a share of the configured slot."""
    def phase(name):
        spent = sel(**JOB, operation="collate", chain="shard", phase=name,
                    clock="elapsed", result="ok")
        return summed(None, f"rate(ton_block_processing_seconds_total{spent}[{over}])")

    return (f"({phase('total')} - {phase('wait_externals')})"
            f" / ({shard_collations(over)} > 0) / {SLOT}")


def discarded_share(over):
    """Candidates collated but never applied - trustworthy only while every node reports both."""
    counted = f"ton_collated_blocks_total{sel(**JOB, chain='shard', result='ok')}"
    arrivals = f"ton_first_received_total{sel(**JOB, workchain='0')}"
    both_report = same_reporters(counted, arrivals)
    return (f"clamp_min(1 - {shard_rate(over)} / {shard_collations(over)}, 0)"
            f" and on () ({shard_collations(over)} > 0) and on () ({both_report})")


def synced_applied(over):
    """Applied externals per second, counting only nodes whose view of the chain is current."""
    fresh = f"abs(ton_masterchain_block_age_seconds{JOB_SEL}) < 120"
    caught_up = (f"clamp_min(ton_masterchain_seqno{JOB_SEL}"
                 f" - ton_shardclient_seqno{JOB_SEL}, 0) <= 2")

    def applied(chain):
        # the literal pins which guard applies; $chain empties the branch of the other one
        return f"rate(ton_applied_ext_messages_total{sel(**JOB, chain=[chain, CHAIN])}[{over}])"

    master = f"({applied('master')} and on (job, instance) ({fresh}))"
    shard = (f"({applied('shard')} and on (job, instance) ({fresh})"
             f" and on (job, instance) ({caught_up}))")
    return f"quantile(0.5, {master} or {shard})"


def accepted(over):
    """Externals the mempool took in, averaged per node so fleet size does not inflate it."""
    admissions = sel(**NODE, outcome="~accepted|reprioritized")
    return summed(None, summed("job, instance",
                               f"rate(ton_mempool_ext_admission_total{admissions}[{over}])"),
                  agg="avg")


def collated_externals(over=RATE, **labels):
    """Externals a collation attempt offered, included or rejected."""
    return f"rate(ton_collation_ext_messages_total{sel(**JOB, chain=CHAIN, **labels)}[{over}])"


def validation_total(clock):
    """One validator's seconds per validated block, on whichever validator is slowest."""
    by = "job, instance"
    return per_block(summed(by, stage("validate", node=True, phase="total", clock=clock,
                                     result="ok")),
                     by=by, kind="validated")


# The round in the order it happens, so a stack of these reads as the slot's timeline. Means are
# what may be stacked: they add, quantiles do not - a stack of p95s sums to a round nobody had.
ROUND_STAGES = ("collate", "publish", "validate_wait", "validate", "notarize_vote",
                "notarize_cert", "finalize_vote", "finalize_cert", "apply")
# collate is drawn from the collator's own elapsed timers instead, split into the deliberate wait
# and the block building; the rest of the round keeps coming from the consensus Flow marks.
FLOW_STAGES = tuple(name for name in ROUND_STAGES if name != "collate")


def stage_observations(suffix, by=None, **extra):
    """One side of the consensus stage histogram - its `sum` or its `count` - as a rate."""
    reporters = NODE if by and "instance" in by else JOB
    counter = f"ton_consensus_stage_seconds_{suffix}{sel(**reporters, chain=CHAIN, **extra)}"
    return summed(by, f"rate({counter}[{RATE}])")


def round_stage_mean(stage):
    """Mean seconds a stage costs per round that observed it.

    Each stage is averaged over its own observations, because they are not the same population:
    collate and publish are seen only by that slot's collator, the rest by everyone who took part.
    A round total is therefore the sum of those means - dividing the fleet's total seconds by any
    single stage's count would mix populations and can land below the largest band.
    """
    return ratio(stage_observations("sum", stage=stage),
                 stage_observations("count", stage=stage))


def round_stages_mean(stages):
    """Those means added up over a set of stages: what a stack of exactly them tops out at."""
    selector = "~" + "|".join(stages)
    return summed(None, ratio(stage_observations("sum", by="stage", stage=selector),
                              stage_observations("count", by="stage", stage=selector)))


def collate_wait_mean():
    """Elapsed seconds a successful collation spent waiting for externals rather than building."""
    return per_block(collated_seconds("elapsed", "wait_externals"))


def collate_blocked_mean():
    """Elapsed seconds blocked on everything else: state reads, disk, scheduling - not building."""
    return clamped_gap(f"{collated_seconds('elapsed', 'total')}"
                       f" - {collated_seconds('elapsed', 'wait_externals')}",
                       collated_seconds("real", "total"))


def collate_work_mean():
    """Attributed real work: the block actually being built."""
    return per_block(collated_seconds("real", "total"))


def round_total_mean():
    """The line that tops the stack above zero: every in-slot band, added up. The pre-roll is
    excluded - it hangs below zero, before the slot even starts."""
    return (f"{collate_blocked_mean()} + {collate_work_mean()}"
            f" + {round_stages_mean(FLOW_STAGES)}")


def round_stage_node_mean():
    """The same mean kept per node: which node is slow in which step of the round."""
    by = "stage, job, instance"
    return ratio(stage_observations("sum", by=by), stage_observations("count", by=by))


def handoff_quantile(side, q):
    """A quantile of one side of the handoff, chain-wide."""
    return histogram_quantile(q, f"ton_consensus_{side}_seconds", **JOB, chain=CHAIN)


def consensus_mean(family):
    """Seconds per observation of a chain-wide consensus duration histogram."""
    def part(name):
        counter = f"ton_consensus_{family}_seconds_{name}{sel(**JOB, chain=CHAIN)}"
        return summed(None, f"rate({counter}[{RATE}])")

    return ratio(part("sum"), part("count"))


def handoff_mean(side):
    """Seconds per handoff on one side of it: that side's seconds over the handoffs observed.

    The sides are slot_gap - dead time after the accept - and slot_lead, the head start the next
    collation already had at it. Every handoff observes both and exactly one of them is zero, so
    the two means are directly comparable and their difference is the mean signed handoff.
    """
    return consensus_mean(side)


def collate_finish_mean():
    """Where a collation actually ended, in seconds past the start of the slot it targets.

    The one wall-clock moment a slot-anchored stack of durations cannot show: the stack has to draw
    all the work above zero, this says how much of it really happened there. Finishing before the
    slot start is observed as zero, so the line sits on zero while the pre-roll still absorbs the
    whole collation and lifts off it exactly when that stops being true.
    """
    return consensus_mean("collate_finish_offset")


def below_zero(expr):
    """The same seconds drawn under the zero line: time before the accept, not after it."""
    return f"-1 * ({expr})"


def round_outcomes():
    """Rounds per second by outcome, averaged over the validators that took part in rounds.

    Every exporter emits all six outcome cells from boot, zeros included, so a plain average over
    nodes is divided by the whole fleet: a fullnode that never sees a round, or a validator of the
    other chain, would silently pull the rate down as it joins. Only nodes actually observing
    rounds for this chain are averaged over.
    """
    body = f"rate(ton_consensus_rounds_total{sel(**JOB, chain=CHAIN)}[{RATE}])"
    taking_part = f"{summed('job, instance', body)} > 0"
    return summed("outcome", f"{summed('outcome, job, instance', body)}"
                             f" and on (job, instance) ({taking_part})", agg="avg")


def fleet_spread(inner):
    """The same reading four ways, so one bad node reads differently from a chain-wide move."""
    return [attributed("worst (max)", inner),
            line("p95", f"quantile(0.95, {inner})"),
            line("average", f"avg({inner})"),
            line("minimum", f"min({inner})")]


SPREAD_STYLES = [
    series_style("worst (max)", width=3, color="purple"),
    series_style("p95", color="blue"),
    series_style("average", color="light-blue"),
    series_style("minimum", width=1, fill=0, dash=(6, 4), color="green"),
]
HISTORY_LEGEND = table_legend("lastNotNull", "min", "max")
SOURCE_LEGEND = table_legend("lastNotNull", "mean", "max", sort="Mean", placement="right")

def validation_phase(phase):
    """One validation phase's seconds per validated block, chain-wide."""
    return share_of_block(summed(None, stage("validate", clock="real", result="ok", phase=phase)),
                          kind="validated")

MASTERCHAIN_AGE = f"clamp_min(ton_masterchain_block_age_seconds{SEL}, 0)"
SHARD_LAG = f"clamp_min(ton_masterchain_seqno{SEL} - ton_shardclient_seqno{SEL}, 0)"

VARIABLES = [
    *standard_variables(),
    agg_variable(),
    slot_variable(),
    variable_custom(
        "chain", label="Chain", choices=[("Masterchain", "master|-1"), ("Shardchain", "shard|0")],
        selected="Shardchain",
        description=(
            "Select exactly one chain family. The value maps masterchain to "
            "chain=master/workchain=-1 and shardchain to chain=shard/workchain=0 so the two never "
            "share a graph."
        ),
    ),
]

ROWS = [
    row("Chain state", id=100, panels=[
        plain_stat(
            "Masterchain block rate (of target)", f"({masterchain_rate('1m')}) * {SLOT}",
            id=1, scope="the whole chain", unit="percentunit", decimals=2, w=4,
            query_scope="job",
            thresholds=of_target_bands(),
            description=(
                "Canonical masterchain-head advance over the last minute, evaluated now: the "
                "highest applied seqno observed across the selected jobs is compared with the "
                "highest head one minute earlier. This is one chain-level value, intentionally "
                "independent of Instance and validator count. During a mixed-version rollout, it "
                "uses this head only when every applied-block reporter also exports it; otherwise "
                "it falls back to the median duplicate applied-block stream. The measured rate is "
                "objective chain state; Slot (s) supplies only configured target context (target = "
                "1 / slot). Shown as fraction of the configured target (1/$slot_seconds). Raw "
                "blk/s = value ÷ $slot_seconds; absolute rate lives on the ton-blockchain history "
                "row."
            ),
        ),
        worst_node_stat(
            "Masterchain age", summed("job, instance", MASTERCHAIN_AGE, agg="max"),
            id=2, drill=SELF, unit="s", decimals=1, w=4,
            thresholds=thresholds(("yellow", 30), ("red", 120)),
            description=(
                "Worst positive age of the last applied masterchain block across nodes (worst "
                "node). A synced node tracks block time closely; a climbing value means a stalled "
                "or syncing node. Yellow at 30 s and red at 120 s are conservative "
                "deployment-neutral guides; tighten them for faster networks. Negative/future "
                "clock skew is clamped to zero, so this is a staleness signal rather than a "
                "clock-skew alarm."
            ),
        ),
        worst_node_stat(
            "Shard lag", summed("job, instance", SHARD_LAG, agg="max"),
            id=4, drill=SELF, unit="short", w=4,
            thresholds=thresholds(("yellow", 5), ("red", 20)),
            description=(
                "How many masterchain blocks the shard client trails the masterchain by "
                "(ton_masterchain_seqno - ton_shardclient_seqno, worst node). This is basechain "
                "processing lag: 0-2 is normal transient; sustained growth means shard blocks are "
                "applied slower than masterchain progresses, and basechain state (accounts, "
                "liteserver answers) goes stale even while MC block age looks healthy. Shard "
                "topology and this node's validator-group membership are exposed separately by "
                "ton_active_shards and ton_validator_groups."
            ),
        ),
        plain_stat(
            "Shard block rate per shard (of target)",
            f"({shard_rate('1m')}) * {SLOT}"
            f" / clamp_min(avg(avg_over_time(ton_active_shards{JOB_SEL}[1m])), 1)",
            id=20, scope="the median node", unit="percentunit", decimals=0, w=4,
            query_scope="job",
            thresholds=of_target_bands(),
            description=(
                "Canonical shard blocks applied over the last minute, divided across the active "
                "shards and shown as each shard's share of its configured slot rate — the same "
                "of-target reading as the masterchain tile, so red means shards run below "
                "target. There is no single shardchain seqno, so each healthy node supplies the "
                "same canonical applied-block stream and the median reconciles those duplicate "
                "observations; the aggregate is then normalized by the active-shard count. Raw "
                "blocks/s stay on the history panel below. This chain-level value intentionally "
                "ignores Instance and is never summed or normalized by validator count."
            ),
        ),
        plain_stat(
            "Shard collation budget", collation_budget("1m"),
            id=21, scope="every collator in the fleet", unit="percentunit", decimals=0, w=4,
            query_scope="job",
            thresholds=thresholds(("yellow", 0.75), ("red", 1.0)),
            description=(
                "Elapsed collation time per produced shard block over the last minute, evaluated "
                "now and divided by the configured Slot (s). Numerator and denominator are fleet "
                "sums because exactly one node collates each block. This chain-wide signal follows "
                "Job but intentionally ignores Instance because collators rotate. At 100%, "
                "collation alone exhausts the configured slot. Excludes wait_externals: time "
                "awaiting the external-message queue, including deliberate slot pacing and queue "
                "fetches. It is idle wait rather than measured collation work; on a fast build it "
                "can dominate elapsed time and fake a full budget. No successful collation in the "
                "window renders No data."
            ),
        ),
        plain_stat(
            "Shard candidates discarded (10m)", discarded_share("10m"),
            id=22, scope="the whole chain", unit="percentunit", decimals=0, w=4,
            query_scope="job",
            thresholds=thresholds(("yellow", 0.15), ("red", 0.3)),
            description=(
                "Fleet-wide 10-minute estimate of successfully collated shard candidates that did "
                "not become applied blocks. Applied rate is the median across reporting nodes; "
                "successful collations are summed across rotating collators. This signal follows "
                "the job selector but intentionally ignores the instance selector, because "
                "selecting only part of the rotating collator set makes the comparison invalid. No "
                "successful collation or incomplete collated-block coverage during a rolling "
                "upgrade renders No data, not a false 0%."
            ),
        ),
    ]),
    row("Chain state history", id=104, panels=[
        chain_timeseries(
            "Masterchain block rate — history",
            line("chain", masterchain_rate("1m")),
            line("configured target", f"vector(1 / {SLOT})"),
            scope="the whole chain", unit="ops", id=31, decimals=2,
            query_scope="job",
            axis_label="blocks/s", legend=HISTORY_LEGEND,
            thresholds=thresholds(base="blue"), styles=[reference_line("configured target")],
            description=(
                "Canonical masterchain-head advance over a rolling one-minute window: first take "
                "the highest applied seqno observed across the selected jobs, then calculate its "
                "change. This is one chain-level series, intentionally independent of Instance and "
                "validator count. During a mixed-version rollout, it uses this head only when "
                "every applied-block reporter also exports it; otherwise it falls back to the "
                "median duplicate applied-block stream. The dashed guide is the configured target "
                "(1 / Slot (s)); it does not alter the measured rate. The card above shows the "
                "same measured value at now."
            ),
        ),
        fleet_timeseries(
            "Masterchain age — history", *fleet_spread(MASTERCHAIN_AGE),
            unit="s", id=32, decimals=1,
            axis_label="age", legend=HISTORY_LEGEND, styles=SPREAD_STYLES,
            thresholds=threshold_lines(30, 120),
            description=(
                "Positive age of the last applied masterchain block across selected reporting "
                "targets: worst (max), p95, average, and minimum at each point. A max-only rise "
                "isolates a lagging node; p95/average rising with it points to a fleet-wide stall. "
                "Missing targets are excluded, and with a small selection p95 nearly follows max. "
                "An offline target disappears; check the Overview offline-target card alongside "
                "this panel. Negative/future clock skew is clamped to zero, so minimum is not a "
                "clock-skew alarm. Yellow at 30 s and red at 120 s are conservative "
                "deployment-neutral guides; tighten them for faster networks. The card above "
                "remains the worst value at now."
            ),
        ),
        chain_timeseries(
            "Shardchain aggregate block rate — history", line("chain", shard_rate("1m")),
            scope="the median node", unit="ops", id=33, decimals=2,
            query_scope="job",
            axis_label="blocks/s", legend=HISTORY_LEGEND, thresholds=thresholds(base="blue"),
            description=(
                "Canonical shard blocks applied over a rolling one-minute window, aggregated "
                "across active shards. There is no single shardchain seqno, so the median only "
                "reconciles duplicate observations from healthy nodes; it does not average "
                "different chains. This chain-level series intentionally ignores Instance and "
                "validator count. The card above shows the same value at now."
            ),
        ),
        fleet_timeseries(
            "Shard lag — history", *fleet_spread(SHARD_LAG),
            unit="short", id=34, decimals=0,
            axis_label="MC blocks", legend=HISTORY_LEGEND, styles=SPREAD_STYLES,
            thresholds=threshold_lines(5, 20),
            description=(
                "Masterchain blocks by which the shard client trails, shown as worst (max), p95, "
                "average, and minimum across selected reporting targets at each point. A max-only "
                "rise isolates one lagging node; p95/average rising with it means basechain "
                "processing is broadly behind. Missing targets and targets lacking either gauge "
                "are excluded; with a small selection p95 nearly follows max. An offline target "
                "disappears; check the Overview offline-target card alongside this panel. "
                "Sustained growth makes basechain state stale even when masterchain age is "
                "healthy. The card above remains the worst value at now."
            ),
        ),
        chain_timeseries(
            "Shard collation budget — history", line("value", collation_budget("1m")),
            scope="every collator in the fleet", unit="percentunit", id=35, decimals=0,
            query_scope="job",
            axis_label="slot budget", legend=HISTORY_LEGEND, color_mode="thresholds",
            thresholds=threshold_lines(0.75, 1),
            description=(
                "Elapsed collation time per produced shard block over a rolling one-minute window, "
                "divided by the configured Slot (s). Numerator and denominator are fleet sums "
                "because exactly one node collates each block. This chain-wide signal follows Job "
                "but intentionally ignores Instance because collators rotate. At 100%, collation "
                "alone exhausts the configured slot. The card above is the value at now; this "
                "panel shows the same signal over the selected dashboard range. Excludes "
                "wait_externals: time awaiting the external-message queue, including deliberate "
                "slot pacing and queue fetches. It is idle wait rather than measured collation "
                "work; on a fast build it can dominate elapsed time and fake a full budget. No "
                "successful collation in the window renders No data."
            ),
        ),
        chain_timeseries(
            "Shard candidates discarded (10m) — history", line("value", discarded_share("10m")),
            scope="the whole chain", unit="percentunit", id=36, decimals=0,
            query_scope="job",
            axis_label="discarded share", legend=HISTORY_LEGEND, color_mode="thresholds",
            thresholds=threshold_lines(0.15, 0.3),
            description=(
                "Fleet-wide 10-minute estimate of successfully collated shard candidates that did "
                "not become applied blocks. Applied rate is the median across reporting nodes; "
                "successful collations are summed across rotating collators. This signal follows "
                "the job selector but intentionally ignores the instance selector, because "
                "selecting only part of the rotating collator set makes the comparison invalid. No "
                "successful collation or incomplete collated-block coverage during a rolling "
                "upgrade renders No data, not a false 0%. The card above is the value at now; this "
                "panel shows the same signal over the selected dashboard range."
            ),
        ),
    ]),
    row("Block activity", id=101, panels=[
        chain_timeseries(
            "Block flow (chain-wide) — ${chain:text}",
            line("node-applied (replica median)",
                 f"quantile(0.5, sum by (job, instance) (rate(ton_first_received_total"
                 f"{sel(**JOB, workchain=CHAIN)}[{RATE}])))"),
            line("collated {{result}}", summed("result", blocks())),
            line("validated {{result}} / validator",
                 f"{summed('result', blocks('validated'))} / scalar(clamp_min(count("
                 f"max by (job, instance) (ton_validator_groups"
                 f"{sel(**JOB, chain=CHAIN)} > 0)), 1))"),
            scope="every reporter in the selected job", unit="ops", id=5, h=9,
            query_scope="job",
            axis_label="blocks/s (events/s for validated)",
            styles=[series_style("node-applied (replica median)", color="blue"),
                    series_style("collated ok", color="green"),
                    series_style("validated ok / validator", color="purple"),
                    series_style("collated error", color="red"),
                    series_style("validated error / validator", color="orange")],
            description=(
                "Chain-wide production flow for the selected jobs; this panel intentionally "
                "ignores Instance because collators rotate. The node-applied line uses a median "
                "only to reconcile duplicate observer streams; unlike the primary masterchain rate "
                "above, it can expose local apply timing during lag or catch-up. Collations are "
                "summed across rotating collators, and validations are divided by active "
                "validators so the line stays comparable when validator count changes. A "
                "persistent collated-ok gap above node-applied estimates discarded candidates."
            ),
        ),
        fleet_timeseries(
            "Production problems (% of blocks) — ${chain:text}",
            attributed("collation errors", error_share("collated", "job, instance"),
                       shown=error_share("collated")),
            attributed("validation errors", error_share("validated", "job, instance"),
                       shown=error_share("validated")),
            line("overload: {{reason}}",
                 f"{summed('reason', collation_rate('ton_collation_overload_total'))}"
                 f" / on () group_left () ({summed(None, blocks(result='ok'))} > 0) > 0"),
            line("want_split",
                 f"{per_block(summed(None, collation_rate('ton_collation_want_split_total')))}"
                 f" > 0"),
            unit="percentunit", id=6, h=9, max=1,
            axis_label="events/s", thresholds=failure_bands(),
            styles=[series_style("collation errors", color="red"),
                    series_style("validation errors", color="orange")],
            description=(
                "Problems as a share of blocks — not durations and not raw event rates. "
                "Collation/validation errors are failed shares of attempts, drawn chain-wide "
                "because one rotating collator produces each block; their hidden attribution row "
                "names the node whose own error share dominated the visible range. overload: "
                "long_collation marks blocks that hit the collator deadline. want_split is a "
                "weighted-history decision; overload reasons are only the current block's "
                "contribution, not a one-to-one cause. Durations are below. Scope: chain-wide sums "
                "across the selected jobs; Instance is intentionally ignored because collators "
                "rotate."
            ),
        ),
    ]),
    # This row reads in columns - collation down the left, validation down the right - which no
    # left-to-right packer produces, so every panel here states its own coordinates.
    row("Block production — where the time goes", id=102, panels=[
        chain_timeseries(
            "Collation time per block vs slot — ${chain:text}",
            line("{{job}} / {{instance}}", collating("job, instance")),
            line("any collator (chain)", collating(None)),
            line("slot budget", f"vector({SLOT})"),
            scope="each collator, and the fleet as one", unit="s", id=7, h=9, x=0, y=41,
            query_scope="mixed",
            axis_label="seconds / block",
            styles=[reference_line("slot budget"),
                    series_style("any collator (chain)", width=2, fill=0, color="light-blue")],
            description=(
                "Elapsed collation time per produced block. Per-validator series show only windows "
                "where that node held the collation slot — sparse dots during rotation or low load "
                "are normal, and gaps after restarts are real. The solid \"any collator (chain)\" "
                "line is the continuous chain-wide value over ALL collators — it deliberately "
                "ignores the instance filter (per-validator dots respect it), so a filtered view "
                "cannot fake a chain outage; if that line stops while blocks flow, something is "
                "actually wrong. Dashed red = the configured Slot (s): any collator above it "
                "cannot sustain that target block rate. Excludes wait_externals: time awaiting the "
                "external-message queue, including deliberate slot pacing and queue fetches. It is "
                "idle wait rather than measured collation work; on a fast build it can dominate "
                "elapsed time and fake a full budget."
            ),
        ),
        stacked_timeseries(
            "Collation pipeline, zero is slot start — ${chain:text}",
            line("pre-roll (before slot start)", below_zero(collate_wait_mean())),
            *[line(phase, share_of_block(summed(None, stage(
                "collate", clock="real", result="ok", phase=phase))))
              for phase in PIPELINE_ORDER],
            line("active other",
                 clamped_gap(collated_seconds("real", "total"),
                             collated_seconds("real", PIPELINE))),
            line("waiting (in slot)", collate_blocked_mean()),
            line("total (real)", per_block(collated_seconds("real", "total"))),
            line("in-slot elapsed",
                 clamped_gap(collated_seconds("elapsed", "total"),
                             collated_seconds("elapsed", "wait_externals"))),
            line("collation finished (offset past slot start)", collate_finish_mean()),
            line("slot budget", f"vector({SLOT})"),
            scope="every collator in the fleet", unit="s", id=8, x=0, y=50, min=None,
            query_scope="job",
            axis_label="seconds from slot start",
            legend=table_legend("lastNotNull", "max", sort=None, placement="right"),
            styles=[unstacked_total("in-slot elapsed", "dark-red"),
                    unstacked_total("total (real)", "dark-orange"),
                    unstacked_marker("collation finished (offset past slot start)", "cyan"),
                    reference_line("slot budget")],
            description=(
                "One collation drawn against its own slot: zero is the slot start. Below zero "
                "hangs the pre-roll — the wait_externals idle before the slot begins, a whole "
                "slot wide on a shard by construction (window-producer.cpp launches shard "
                "collations one target_rate early; the masterchain uses 0 and shows no band "
                "below zero). Above zero the collator's phases stack in the order they run, so "
                "the stack reads bottom-to-top as the block being built; the phases are mutually "
                "exclusive, active other is attributed real work outside those timers, and "
                "waiting (in slot) is elapsed time inside the slot attributed to neither — state "
                "reads, disk, scheduling. The thick in-slot elapsed line tops the stack above "
                "zero and reads directly against the dashed slot budget; total (real) marks the "
                "active-work boundary. The bands are durations, not a timeline: below zero is "
                "exactly the idle portion (its deadline is the slot start), while all work "
                "is drawn above zero even when, under load, part of it ran during the "
                "pre-roll window — so the stack alone reads conservatively against the budget. "
                "The solid cyan collation finished line is the timeline the stack cannot draw: "
                "the mean moment collation actually ended, in seconds past the slot start "
                "(ton_consensus_collate_finish_offset_seconds, one observation per finished "
                "collation). Read the stack as the work decomposition and that line as the real "
                "finish; it is not part of the stack and must never be added to it. It rests on "
                "zero while collations still finish inside their pre-roll, so everything stacked "
                "above it already happened before the slot began, and it lifts off zero exactly "
                "when collation stops fitting in that head start — the point where the "
                "conservative stack and the real timeline start to agree. The "
                "slot handoff panel gives the wall-clock view anchored "
                "at the previous accept instead. Nested transaction and preliminary-storage "
                "timers are deliberately kept in the neighboring panel so they are not "
                "double-counted here. No successful collation in the window renders No data."
            ),
        ),
        fleet_timeseries(
            "Validation time per block — ${chain:text}",
            attributed("total (elapsed)", validation_total("elapsed")),
            attributed("total (real)", validation_total("real")),
            *[line(phase, validation_phase(phase)) for phase in VALIDATION_ORDER],
            line("slot budget", f"vector({SLOT})"),
            unit="s", id=9, h=9, x=12, y=41,
            fill=0, line_width=1, axis_label="seconds / validation",
            legend=table_legend("lastNotNull", "max", sort=None, placement="right"),
            styles=[unstacked_total("total (elapsed)", "dark-red"),
                    unstacked_total("total (real)", "dark-orange"),
                    reference_line("slot budget")],
            description=(
                "Time per successful validation for the selected chain. Every validator validates "
                "every block, so the two totals are the slowest validator's seconds per block and "
                "name it: 'total (elapsed)' is end-to-end wall time including waiting, 'total "
                "(real)' is attributed work time. The phase lines follow in the order "
                "validate-query runs them, chain-wide, ending with the per-transaction timers and "
                "the final state check. They are deliberately lines, not a stack: validation work "
                "can run in parallel contexts, so the phases do not add up to the totals. No "
                "successful validation in the window renders No data."
            ),
        ),
        stacked_timeseries(
            "Collation nested work (per block) — ${chain:text}",
            line("{{phase}}", share_of_block(summed("phase", stage(
                "collate", clock="real", result="ok", phase=TRANSACTIONS)))),
            line("transaction total", per_block(collated_seconds("real", TRANSACTIONS))),
            line("preliminary storage",
                 per_block(collated_seconds("real", "prelim_storage_stat"))),
            scope="every collator in the fleet", unit="s", id=37, x=12, y=50,
            query_scope="job",
            axis_label="seconds / block",
            styles=[unstacked_total("transaction total", "dark-red"),
                    unstacked_total("preliminary storage", "light-blue", dash=(6, 4))],
            description=(
                "Nested collation work that must not be added to the outer pipeline stack. The "
                "transaction TVM, storage-stat, and other timers form an additive transaction "
                "breakdown; transaction total is its top boundary. Preliminary storage is an "
                "independently nested hotspot and is drawn as a dashed line rather than stacked. "
                "No successful collation in the window renders No data."
            ),
        ),
        agg_timeseries(
            "Collation phases by node — ${chain:text}",
            agg_line(phase_per_node("collate", PIPELINE, "collated"), key="phase"),
            unit="s", id=47, h=9, x=0, y=59,
            axis_label="seconds / block", fill=0, line_width=1,
            legend=table_legend("lastNotNull", "max", sort="Max", placement="right"),
            description=(
                "Which collator is slowest in which phase: each node's own seconds in a phase per "
                "block it collated, collapsed across nodes by the Node aggregation switch — worst "
                "by default, so a line is the slowest collator's cost for that phase and the "
                "hidden ⇒ row names it. The stacked pipeline beside this one is the same "
                "decomposition pooled over the whole fleet; that says where a block's time goes, "
                "this says on whom. Only one node collates each block, so a node contributes only "
                "while it holds the slot and the series are sparse during rotation — a phase with "
                "no successful collation on any node in the window renders no line. Deliberately "
                "not stacked: these are separate nodes' readings and do not add."
            ),
        ),
        agg_timeseries(
            "Validation phases by node — ${chain:text}",
            agg_line(phase_per_node("validate", VALIDATION, "validated"), key="phase"),
            unit="s", id=48, h=9, x=12, y=59,
            axis_label="seconds / validation", fill=0, line_width=1,
            legend=table_legend("lastNotNull", "max", sort="Max", placement="right"),
            description=(
                "Which validator is slowest in which phase: each node's own seconds in a phase per "
                "block it validated, collapsed across nodes by the Node aggregation switch — worst "
                "by default, with the hidden ⇒ row naming that node. Every validator validates "
                "every block, so unlike the collation twin this population is dense and the "
                "spread between worst and median is a real per-node comparison rather than an "
                "artefact of who held the slot. Validation phases can run in parallel contexts, so "
                "they do not add up to the per-block total on the panel above and are never "
                "stacked."
            ),
        ),
        chain_timeseries(
            "Work per block — ${chain:text}",
            line("transactions / block",
                 per_block(summed(None, collation_rate("ton_collation_transactions_total")))),
            line("externals offered / block",
                 per_block(summed(None,
                                  collation_rate("ton_collation_ext_messages_offered_total")))),
            line("gas / block",
                 per_block(summed(None, collation_rate("ton_collation_gas_total")))),
            scope="every collator in the fleet", unit="short", id=23, h=9, x=0, y=68,
            query_scope="job",
            axis_label="per block",
            styles=[series_style("gas / block", axis="right", axis_label="gas / block")],
            description=(
                "Work carried by an average successfully collated block for the selected chain. "
                "Transactions and externals offered use the left axis; gas uses the right. Offered "
                "means presented to the collator, not necessarily included. Flat work with a "
                "falling block rate points to time or coordination rather than block load. No "
                "successful collation in the window renders No data."
            ),
        ),
        chain_timeseries(
            "Bytes per block — ${chain:text}",
            line("block bytes",
                 per_block(summed(None, collation_rate("ton_collation_block_bytes_total")))),
            line("collated data bytes",
                 per_block(summed(None,
                                  collation_rate("ton_collation_collated_data_bytes_total")))),
            scope="every collator in the fleet", unit="bytes", id=24, h=9, x=12, y=68,
            query_scope="job",
            axis_label="bytes / block",
            description=(
                "Average serialized block and collated-data size for the selected chain. If "
                "collated data grows, correlate it with create_collated_data in the phase panel. "
                "No successful collation in the window renders No data."
            ),
        ),
        agg_timeseries(
            "Block/state/storage perf load",
            agg_line(rate("ton_perf_op_ticks_total", "op, job, instance",
                          per_tick=True, op=STORAGE_OPS), key="op", name="{{op}}"),
            unit="short", id=38, w=24, h=10, x=0, y=77,
            axis_label="elapsed s/s", fill=0, line_width=1,
            legend=table_legend("lastNotNull", "max", sort="Max", placement="right"),
            description=(
                "Per-node TD_PERF_COUNTER elapsed load, collapsed with Node aggregation, for "
                "consensus-signature and low-level block, state, cell, CellDB, RocksDB commit, "
                "and file-sync operations relevant to "
                "production stalls. One unit means one scope-equivalent continuously elapsed on a "
                "node; blocking and descheduling count, so this is not OS CPU load. Up to 17 "
                "registered matching operations are shown without top-k truncation; untouched "
                "sites have no series. Scopes may be nested and also cover work outside "
                "collation/validation, so do not add the lines and correlate them with the phase "
                "panels above."
            ),
        ),
    ]),
    row("Consensus round — where the slot goes", id=106, panels=[
        stacked_timeseries(
            "Round stages, zero is slot start — ${chain:text}",
            line("collate pre-roll (before slot start)", below_zero(collate_wait_mean())),
            line("collate other blocking", collate_blocked_mean()),
            line("collate real work", collate_work_mean()),
            *[line(stage, round_stage_mean(stage)) for stage in FLOW_STAGES],
            line("in-slot work total", round_total_mean()),
            line("collation finished (offset past slot start)", collate_finish_mean()),
            line("slot budget", f"vector({SLOT})"),
            scope="every node that observes the stage", unit="s", id=41, w=24, h=10,
            query_scope="job",
            axis_label="seconds from slot start", min=None,
            # Unsorted: the legend reads in round order - the pre-roll below zero, then upward.
            legend=table_legend("lastNotNull", "max", sort=None, placement="right"),
            styles=[unstacked_total("in-slot work total", "dark-orange"),
                    unstacked_marker("collation finished (offset past slot start)", "cyan"),
                    reference_line("slot budget")],
            description=(
                "One round drawn against its own slot: zero is the slot start. Below zero hangs "
                "the "
                "collate pre-roll — on a shard, collation is launched one full slot early by "
                "construction (window-producer.cpp: start_collate_before = target_rate; the "
                "masterchain uses 0 and has no band below zero) and idles gathering externals "
                "until the slot begins, so that band is head start, not cost, and it shrinks "
                "into real work as load arrives. Above zero the round's work stacks in the order "
                "it runs: collate other blocking (state reads, disk, scheduling), collate real "
                "work (actually building the block), then publish, validate_wait, validate, the "
                "notarize and finalize vote/certificate exchanges, and apply — writing and "
                "applying the finalized block. The in-slot work total line adds up exactly the "
                "bands above zero, and reading it against the dashed slot budget answers the "
                "panel's question directly: work under budget means the chain keeps up. The "
                "bands are durations, not a timeline — below zero is exactly the idle "
                "pre-roll, while work is drawn above zero even when, under load, part of "
                "it ran before the slot started, so the stack alone reads conservatively. The "
                "solid cyan collation finished line supplies the timeline it cannot: the mean "
                "moment collation actually ended, in seconds past the slot start "
                "(ton_consensus_collate_finish_offset_seconds). It rests on zero while "
                "collations still finish inside the pre-roll — everything stacked above it "
                "already happened before the slot began — and lifts off zero exactly when they "
                "stop fitting in that head start. It is a moment, not a duration: never add it "
                "to the stack, and note it is observed once per finished collation, including "
                "collations whose candidate was never accepted, while the stage bands above it "
                "come from accepted rounds only. Each "
                "band is one pooled mean over every observation of that stage in the window; "
                "the populations differ structurally — collate bands and publish are observed "
                "by that slot's collator alone, the vote, certificate and apply stages by every "
                "participant — so a thin population carries more variance and the picture is a "
                "typical round, not any one round. A stage running backwards (a certificate "
                "seen before this node voted) counts as zero, publish is the collator's "
                "sign-and-publish step rather than network propagation, and lost candidates "
                "leave no sample at all. The handoff panel below gives the wall-clock view of "
                "the same pipelining, anchored at the previous accept instead of the slot start."
            ),
        ),
        agg_timeseries(
            "Round stage per node — ${chain:text}",
            agg_line(round_stage_node_mean(), key="stage"),
            line("slot budget", f"vector({SLOT})"),
            unit="s", id=46, w=24, h=8,
            axis_label="seconds / round", fill=0, line_width=1,
            legend=table_legend("lastNotNull", "max", sort="Max", placement="right"),
            styles=[reference_line("slot budget")],
            description=(
                "Which node is slow in which step: each node's own mean seconds for a stage, per "
                "round that node observed it, collapsed across nodes by the Node aggregation "
                "switch — worst by default, so a line is the slowest node's typical cost for that "
                "stage and the hidden ⇒ row names it. This replaces a chain-wide bucket p95: per "
                "node, a rate window holds too few observations for a bucket tail to mean "
                "anything, while worst- and p95-over-nodes of a per-node mean is exactly the "
                "\"which node\" reading. This one keeps collate as the single Flow stage, which "
                "is elapsed time and therefore mostly the deliberate wait for the slot boundary "
                "and for externals; the wait/work split is only worth drawing chain-wide, on the "
                "stack above. Populations differ by stage as on that stack — "
                "collate and publish come from that slot's collator alone. Deliberately not "
                "stacked: these are separate nodes' readings and do not add. Read beside the "
                "stack, which is where a typical round's time goes chain-wide."
            ),
        ),
        chain_timeseries(
            "Slot handoff: dead time vs head start — ${chain:text}",
            line("dead time (mean per handoff)", handoff_mean("slot_gap")),
            line("dead time p50", handoff_quantile("slot_gap", 0.5)),
            line("dead time p95", handoff_quantile("slot_gap", 0.95)),
            line("dead time p99", handoff_quantile("slot_gap", 0.99)),
            line("head start (mean per handoff)", below_zero(handoff_mean("slot_lead"))),
            line("head start p95", below_zero(handoff_quantile("slot_lead", 0.95))),
            line("slot budget", f"vector({SLOT})"),
            scope="every collator in the fleet", unit="s", id=42, h=9, min=None,
            query_scope="job",
            axis_label="seconds",
            styles=[reference_line("slot budget"),
                    series_style("dead time (mean per handoff)", width=3, color="purple"),
                    series_style("dead time p50", color="light-blue"),
                    series_style("head start (mean per handoff)", width=3, color="green"),
                    series_style("head start p95", color="light-green")],
            description=(
                "The handoff around one accept, drawn from both sides of that moment. Zero is the "
                "accept. Above it is dead time: how long after accepting one block a collator "
                "started collating the next — the part of the slot the chain spends producing "
                "nothing, which block rate alone cannot separate from slow collation or slow "
                "validation. Two things land there, both idle: slack left when a round finished "
                "well inside its wall-clock-paced slot, and the real wait at a leader-window "
                "handoff, where the incoming leader cannot start until the previous leader's "
                "block arrives. Below zero is the head start: the collation of the next slot was "
                "already running that long when the accept happened, so the chain was pipelining "
                "rather than waiting. Healthy pipelining sits below zero; dead time sits above. "
                "Every handoff contributes to both, one of them as an explicit zero, so the two "
                "means are comparable and their difference is the mean signed handoff. On the "
                "masterchain a large dead time is NORMAL on a healthy fast chain: MC collation "
                "has no pre-roll (start_collate_before = 0), so when the round finishes early "
                "the rest of the slot is unused budget, not a stall — an idle Linux net shows "
                "~355 ms dead time at exactly the target block rate. Dead time shrinks toward "
                "zero as the chain saturates while the head start grows — read them beside the "
                "stage waterfall, not as larger-is-worse gauges, and note that a large head "
                "start is also what fills the collate pre-roll band on the stack above. Compare "
                "the mean with the dashed slot budget for the share of the slot "
                "left unused. Only the node collating around that accept observes a handoff, so "
                "this is per-collator evidence summed across the rotating collators; it "
                "intentionally ignores the instance selector."
            ),
        ),
        chain_timeseries(
            "Round outcomes /s — ${chain:text}",
            line("{{outcome}}", round_outcomes()),
            scope="the average reporting validator", unit="ops", id=43, h=9,
            query_scope="job",
            axis_label="rounds/s",
            styles=[series_style("accepted", color="green"),
                    series_style("empty", color="orange"),
                    series_style("skipped", color="red")],
            description=(
                "How slots ended, per second, averaged over the validators that reported them "
                "because every validator counts the same round. accepted carried a block; empty "
                "was accepted with no block, the other half of the handoff-stall signature; "
                "skipped is a slot the network certified as skipped, so no candidate was ever "
                "accepted for it. A rising empty or skipped share with a healthy stage waterfall "
                "means the time went to the handoff, not to producing or checking a block."
            ),
        ),
    ]),
    row("Block propagation — source races", id=105, panels=[
        chain_timeseries(
            "First-arrival winner / applied blocks (recent) — ${chain:text}",
            line("{{source}}", by_source("ton_first_received_total")),
            scope="all selected nodes", unit="percentunit", id=39, w=24, h=10,
            decimals=1, max=1, axis_label="share of applied blocks", fill=5,
            legend=SOURCE_LEGEND,
            description=(
                "Which source reached each selected node first for blocks that later became "
                "applied. Each node contributes one winner per applied block; the query uses "
                "Grafana's scrape-safe recent rate window and then averages nodes, so changing "
                "validator count does not inflate it. The window is normally about 20 seconds for "
                "a 5-second scrape and one minute for a 15-second scrape. The legend is sorted by "
                "mean: the first source usually won the same-block race. This is not latency in "
                "seconds, and candidate receipt can naturally win before finality. Download, local "
                "acceptance, and unknown remain visible as fallback paths."
            ),
        ),
        chain_timeseries(
            "Source arrivals / applied blocks (recent) — ${chain:text}",
            line("{{source}}", by_source("ton_received_total")),
            scope="all selected nodes", unit="percentunit", id=40, w=24, h=10,
            decimals=1, axis_label="arrivals / applied block", fill=5,
            legend=SOURCE_LEGEND,
            description=(
                "How often each distinct source was observed per applied block over Grafana's "
                "scrape-safe recent rate window, computed per node and then averaged. The window "
                "is normally about 20 seconds for a 5-second scrape and one minute for a 15-second "
                "scrape. 100% means a node usually saw that source for every applied block. "
                "Sources overlap, so the lines need not sum to 100%. Late arrivals count only "
                "while the block remains in the 1000-entry receive-stat LRU, and window boundaries "
                "can briefly push a source above 100%. High coverage with a low first-arrival "
                "share means the source usually loses the race."
            ),
        ),
    ]),
    row("External messages — admission, execution, removal", id=103, panels=[
        plain_stat(
            "Accepted /s (global)", accepted("1m"),
            id=25, scope="all selected nodes", unit="ops", decimals=1, w=5,
            thresholds=thresholds(base="blue"),
            description=(
                "Accepted external-submission rate over the last minute, evaluated now and "
                "averaged across nodes. It combines new pool entries with priority upgrades, "
                "preserving the pre-split meaning during a rolling upgrade. Admission has no chain "
                "label, so compare it with selected-chain execution only as context."
            ),
        ),
        plain_stat(
            "Applied /s (synced) — ${chain:text}", synced_applied("1m"),
            id=26, scope="the median synced node", unit="ops", decimals=1, w=5,
            query_scope="job",
            thresholds=thresholds(base="blue"),
            description=(
                "External messages observed in applied blocks for the selected chain over the last "
                "minute. The median excludes reporters whose absolute masterchain age is at least "
                "120 seconds; shardchain additionally requires shard lag of at most two blocks. "
                "This limits replay spikes from syncing nodes and excludes future-skewed chain "
                "clocks. The counter is still a replicated node observation and includes catch-up "
                "replay; it is not an objective protocol-wide chain counter."
            ),
        ),
        worst_node_stat(
            "Mempool backlog",
            summed("job, instance", f"ton_mempool_ext_messages{SEL}", agg="max"),
            id=27, drill=SELF, unit="short", w=4,
            thresholds=thresholds(("yellow", 1000), ("red", 5000)),
            description=(
                "External messages pending in the busiest selected mempool. Green below 1k, yellow "
                "at 1k, red at 5k; tune thresholds to the deployment. Use the rejection and "
                "removal panels below to explain growth."
            ),
        ),
        worst_node_stat(
            "Oldest pending external",
            summed("job, instance", f"ton_mempool_oldest_ext_message_age_seconds{SEL}", agg="max"),
            id=28, drill=SELF, unit="s", decimals=0, w=5,
            thresholds=thresholds(("yellow", 60), ("red", 300)),
            description=(
                "Age of the oldest pending external message (worst node). Messages carry a 600s "
                "TTL: red (300s and beyond) means messages are about to expire unserved; values "
                "past 600s are already-dead entries waiting for the periodic sweep (roughly every "
                "250s), which produces cliff-drops. Reprioritization resets an entry's age."
            ),
        ),
        plain_stat(
            "External work in failed attempts (10m)",
            f"{summed(None, collated_externals('10m', outcome='included', result='error'))}"
            f" / ({summed(None, collated_externals('10m', outcome='included'))} > 0)",
            id=29, scope="every collator in the fleet", unit="percentunit", decimals=0, w=5,
            query_scope="job",
            thresholds=thresholds(("yellow", 0.15), ("red", 0.3)),
            description=(
                "10-minute share of selected-chain external executions that occurred in failed "
                "collation attempts. This measures work discarded by automatic retries; successful "
                "candidates later rejected by consensus are not included. No external execution in "
                "the window renders No data."
            ),
        ),
        chain_timeseries(
            "External flow /s — ${chain:text}",
            line("accepted (per node avg)", accepted(RATE)),
            line("included in candidate (ok attempts)",
                 summed(None, collated_externals(outcome="included", result="ok"))),
            line("applied observation (synced median)", synced_applied(RATE)),
            scope="the mempool and collators of every selected node", unit="ops", id=10, h=9,
            query_scope="mixed",
            axis_label="messages/s",
            styles=[series_style("accepted (per node avg)", color="blue"),
                    series_style("included in candidate (ok attempts)", color="yellow"),
                    series_style("applied observation (synced median)", color="green")],
            description=(
                "Correlated stages, not a conservation funnel. Accepted is global admission "
                "averaged across nodes. Included is selected-chain work in successful candidates; "
                "failed-attempt execution is shown next door. Applied is the median replicated "
                "observation from reporters whose absolute masterchain age is under 120 seconds; "
                "shardchain additionally requires shard lag of at most two blocks. It still "
                "includes catch-up replay and is not an objective chain counter. Use backlog and "
                "local removals to distinguish waiting from eviction."
            ),
        ),
        chain_timeseries(
            "External admission & collation outcomes /s — ${chain:text}",
            line("admission/storage: {{outcome}}",
                 f"{summed('outcome', rejections(), agg='avg')} > 0"),
            line("collation: {{outcome}}",
                 f"{summed('outcome', collated_externals(outcome='!included'))} > 0"),
            line("collation: included in failed attempt",
                 f"{summed(None, collated_externals(outcome='included', result='error'))} > 0"),
            scope="every selected node", unit="ops", id=11, h=9, axis_label="messages/s",
            query_scope="mixed",
            description=(
                "Admission/storage outcomes are global per-node averages and respect Instance; "
                "pool_full and address_full passed validation but were not stored locally. "
                "Collation outcomes are selected-chain sums across all collators in the selected "
                "jobs and intentionally ignore Instance: rejected did not make it into the "
                "candidate (normally a TVM rejection or an attempt-aborting processing failure), "
                "filtered failed registration, skipped_backpressure stayed pending, and included "
                "in failed attempt is discarded execution work. Zero-valued series are hidden."
            ),
        ),
        agg_timeseries(
            "Local mempool evictions /s (5m, per reason)",
            agg_line(evictions(), key="reason", name="{{reason}}"),
            unit="ops", id=30, h=9,
            axis_label="messages/s", styles=[series_style("expired", color="red")],
            description=(
                "Why entries left selected pools without an applied cleanup: expired hit the 600s "
                "TTL; rejected_final exhausted its ~3 retry postpones; pool_pressure was evicted "
                "while its priority level was at the soft limit; filtered could not be registered "
                "by collation (for example, duplicate or wrong shard). Averaged over 5m windows "
                "because evictions are batch events — the TTL sweep runs only every 250s per "
                "chain, so shorter windows render each sweep as an isolated spike whose height "
                "depends on window length, not on the loss rate. Sustained expired means at least "
                "one selected pool held messages past TTL without observing them applied; "
                "correlate with applied throughput and other nodes before calling it network-wide "
                "loss. Scope: worst selected node independently per reason; the lines need not "
                "come from one pool."
            ),
        ),
        agg_timeseries(
            "External mempool backlog",
            agg_line(gauge("ton_mempool_ext_messages", "job, instance", agg="max"),
                     name="backlog"),
            agg_line(gauge("ton_mempool_oldest_ext_message_age_seconds",
                           "job, instance", agg="max"),
                     name="oldest age"),
            unit="short", id=12, h=9,
            axis_label="messages",
            styles=[series_style("oldest age", unit="s", axis="right", axis_label="age")],
            description=(
                "Worst selected node at each point. Backlog is all pending externals; oldest age "
                "uses the right axis. The TTL is 600s and cleanup runs periodically, so both lines "
                "can cliff-drop after a sweep. Reprioritization resets an entry's age."
            ),
        ),
    ]),
]


def build():
    return dashboard(SELF, "TON Blockchain", ["ton", "blockchain"],
                     VARIABLES, ROWS, refresh="10s", version=1)
