"""TON Blockchain: chain state, where block-production time goes, and external messages."""

from .lib import (
    FLEET_SPREAD_STYLES,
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
    fleet_spread,
    fleet_timeseries,
    gauge,
    histogram_quantile,
    line,
    of_target_bands,
    plain_stat,
    rate,
    ratio,
    reference_line,
    rename_by_regex,
    row,
    same_reporters,
    sel,
    series_style,
    slot_variable,
    stacked_timeseries,
    standard_variables,
    summary_column,
    summary_table,
    summed,
    table_legend,
    threshold_lines,
    thresholds,
    unstacked_total,
    variable_custom,
    worst_node_stat,
)

SELF = "ton-blockchain"
RATE = "$__rate_interval"
# $chain expands to "master|-1" or "shard|0", so one value filters both chain= and workchain=.
CHAIN = "~${chain:raw}"

# The collator's outer phases in the order it runs them (timer scopes in collator.cpp). Keep this
# single list as the selector and stable legend order for mean and retained-outlier panels. Nested
# transaction/preliminary-storage timers are deliberately separate so nobody adds them twice.
PIPELINE_ORDER = ("preinit", "queue_cleanup", "dispatch_queue", "import_internals",
                  "import_externals", "process_new_msgs", "enqueue_new_messages",
                  "final_storage_stat", "combine_account_transactions", "create_shard_state",
                  "create_block", "create_collated_data", "create_block_candidate")
PIPELINE = "~" + "|".join(PIPELINE_ORDER)
PIPELINE_LABELS = (
    ("preinit", "Pre-init"),
    ("queue_cleanup", "Queue cleanup"),
    ("dispatch_queue", "Dispatch queue"),
    ("import_internals", "Import internals"),
    ("import_externals", "Import externals"),
    ("process_new_msgs", "Process new messages"),
    ("enqueue_new_messages", "Enqueue new messages"),
    ("final_storage_stat", "Final storage stats"),
    ("combine_account_transactions", "Combine transactions"),
    ("create_shard_state", "Create shard state"),
    ("create_block", "Create block"),
    ("create_collated_data", "Create collated data"),
    ("create_block_candidate", "Create candidate"),
)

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
    """Real and CPU seconds one node spends in each phase, per block it processed itself.

    The chain-scope phase panels answer "where does a block's time go"; this is the same
    decomposition kept per node, which is what answers "and on which node".
    """
    spent = summed("job, instance, clock, phase",
                   stage(operation, node=True, clock="~real|cpu", result="ok", phase=phases))
    return per_block(spent, by="job, instance", kind=kind, group_left=True)


def processing_quantile(operation, clock, q):
    """A fixed-five-minute event quantile for successful whole-block processing."""
    return histogram_quantile(
        q,
        "ton_block_processing_duration_seconds",
        over="5m",
        **JOB,
        operation=operation,
        chain=CHAIN,
        result="ok",
        clock=clock,
    )


def processing_quantiles(operation, q):
    """A fixed-five-minute event quantile, returned as one row per clock."""
    return histogram_quantile(
        q,
        "ton_block_processing_duration_seconds",
        by="clock",
        over="5m",
        **JOB,
        operation=operation,
        chain=CHAIN,
        result="ok",
        clock="~elapsed|real|cpu",
    )


def processing_recent_max(operation, clock, result):
    """Each node's exact retained maximum whole-block observation."""
    return gauge(
        "ton_block_processing_duration_recent_max_seconds",
        "job, instance",
        agg="max",
        operation=operation,
        chain=CHAIN,
        result=result,
        clock=clock,
    )


def processing_recent_max_fleet(operation):
    """Exact recent successful maxima, retaining the owning node and clock.

    This intentionally ignores the Instance selector: the collator rotates, and the summary must
    not lose the event owner merely because a different node happens to be selected for drilldown.
    """
    metric = "ton_block_processing_duration_recent_max_seconds"
    scope = sel(**JOB, operation=operation, chain=CHAIN, result="ok",
                clock="~elapsed|real|cpu")
    return f"topk by (clock) (1, max by (clock, job, instance) ({metric}{scope}))"


def phase_recent_max(operation, phases):
    """Each node's retained maximum for every result/real-or-CPU processing phase."""
    return gauge(
        "ton_block_processing_phase_recent_max_seconds",
        "result, clock, phase, job, instance",
        agg="max",
        operation=operation,
        chain=CHAIN,
        result="~ok|error",
        phase=phases,
        clock="~real|cpu",
    )


def processing_cpu_load(operation):
    """CPU seconds per wall second, including successful and failed attempts."""
    return summed(
        "job, instance",
        stage(operation, node=True, phase="total", clock="cpu"),
    )


def collation_phase_mean(clock, phase):
    """Seconds in one outer collation phase per successful block, chain-wide."""
    return per_block(collated_seconds(clock, phase))


def collation_other_work(clock):
    """Measured active work not covered by the additive outer phase timers."""
    total = collated_seconds(clock, "total")
    outer = collated_seconds(clock, PIPELINE)
    return per_block(f"clamp_min(({total}) - ({outer}), 0)")


def collation_wait(phase):
    """One elapsed wait category per successful block."""
    return per_block(collated_seconds("elapsed", phase))


def collation_other_wait():
    """End-to-end time that is neither active real work nor the explicit external wait."""
    elapsed = collated_seconds("elapsed", "total")
    real = collated_seconds("real", "total")
    externals = collated_seconds("elapsed", "wait_externals")
    return per_block(f"clamp_min(({elapsed}) - ({real}) - ({externals}), 0)")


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


def stage_observations(suffix, by=None, **extra):
    """One side of the consensus stage histogram - its `sum` or its `count` - as a rate."""
    reporters = NODE if by and "instance" in by else JOB
    counter = f"ton_consensus_stage_seconds_{suffix}{sel(**reporters, chain=CHAIN, **extra)}"
    return summed(by, f"rate({counter}[{RATE}])")


def round_stage_node_mean():
    """The same mean kept per node: which node is slow in which step of the round."""
    by = "stage, job, instance"
    return ratio(stage_observations("sum", by=by), stage_observations("count", by=by))


def stage_quantile(q):
    """A fixed-five-minute quantile for every observed consensus stage."""
    return histogram_quantile(
        q,
        "ton_consensus_stage_seconds",
        by="stage",
        over="5m",
        **JOB,
        chain=CHAIN,
    )


def stage_recent_max():
    """Each node's exact retained maximum consensus-stage observation."""
    return gauge(
        "ton_consensus_stage_recent_max_seconds",
        "stage, job, instance",
        agg="max",
        chain=CHAIN,
    )


def slot_mark_observations(suffix, side, *, by="mark", over="5m"):
    """One side of the slot-relative event histogram as a grouped counter rate."""
    counter = f"ton_consensus_collator_slot_mark_seconds_{suffix}"
    return summed(
        by,
        f"rate({counter}{sel(**JOB, chain=CHAIN, side=side)}[{over}])",
    )


def slot_mark_mean():
    """Signed mean slot-relative position: after-slot mean minus before-slot mean."""
    after = ratio(slot_mark_observations("sum", "after"),
                  slot_mark_observations("count", "after"))
    before = ratio(slot_mark_observations("sum", "before"),
                   slot_mark_observations("count", "before"))
    return f"({after}) - ({before})"


def slot_mark_quantile(side, q, mark=None):
    """Fixed-five-minute quantile of one zero-padded side of slot zero."""
    labels = {**JOB, "chain": CHAIN, "side": side}
    if mark is not None:
        labels["mark"] = mark
    return histogram_quantile(
        q,
        "ton_consensus_collator_slot_mark_seconds",
        by="mark",
        over="5m",
        **labels,
    )


def slot_mark_median(mark=None):
    """Signed median from paired sides with identical populations and an exact zero bucket."""
    after = slot_mark_quantile("after", 0.5, mark)
    before = slot_mark_quantile("before", 0.5, mark)
    return f"({after}) - ({before})"


def slot_mark_recent_max(side):
    """Each collator's exact retained worst offset, over the same job scope as the tails."""
    metric = "ton_consensus_collator_slot_mark_recent_max_seconds"
    return summed(
        "mark, job, instance",
        f"{metric}{sel(**JOB, chain=CHAIN, side=side)}",
        agg="max",
    )


def handoff_quantile(side, q):
    """A fixed-five-minute quantile of one side of the handoff, chain-wide."""
    return histogram_quantile(q, f"ton_consensus_{side}_seconds", over="5m",
                              **JOB, chain=CHAIN)


def consensus_mean(family):
    """Five-minute mean per observation of a chain-wide consensus duration histogram."""
    def part(name):
        counter = f"ton_consensus_{family}_seconds_{name}{sel(**JOB, chain=CHAIN)}"
        return summed(None, f"rate({counter}[5m])")

    return ratio(part("sum"), part("count"))


def handoff_mean(side):
    """Seconds per handoff on one side of it: that side's seconds over the handoffs observed.

    The sides are slot_gap - dead time after prior-slot local completion - and slot_lead, the head
    start the next collation already had at that same moment. Full-block completion is local apply;
    empty/skip completion is the certificate. Every handoff observes both and exactly one of them
    is zero, so the two means are directly comparable and their difference is the signed mean.
    """
    return consensus_mean(side)


def handoff_recent_max(side):
    """Per-node retained worst handoff side, over the same job scope as the tails."""
    metric = f"ton_consensus_{side}_recent_max_seconds"
    return summed("job, instance", f"{metric}{sel(**JOB, chain=CHAIN)}", agg="max")


def below_zero(expr):
    """The same magnitude drawn below its panel's reference event."""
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


SPREAD_STYLES = FLEET_SPREAD_STYLES
HISTORY_LEGEND = table_legend("lastNotNull", "min", "max")
SOURCE_LEGEND = table_legend("lastNotNull", "mean", "max", sort="Mean", placement="right")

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
    row("Block production at a glance", id=107, panels=[
        summary_table(
            "Collation summary (5m) — ${chain:text}",
            "clock",
            [
                summary_column("p50", processing_quantiles("collate", 0.5), unit="s"),
                summary_column("p95", processing_quantiles("collate", 0.95), unit="s"),
                summary_column("recent max", processing_recent_max_fleet("collate"), unit="s"),
            ],
            id=60, w=24, h=5, key_name="Clock",
            key_mappings=(("elapsed", "End-to-end"), ("real", "Timed wall"), ("cpu", "CPU")),
            label_columns=(("instance", "max owner"),), query_scope="job",
            description=(
                "Successful collation latency in one compact view. p50 and p95 are event "
                "quantiles pooled across all rotating collators over a fixed five-minute window; "
                "they are not quantiles of node averages. Recent max is an exact per-attempt "
                "maximum retained for roughly 10–20 minutes, and max owner names the responsible "
                "node. End-to-end includes all pacing and waits, timed wall is measured active "
                "wall time, and CPU is process execution time."
            ),
        ),
        summary_table(
            "Validation summary (5m) — ${chain:text}",
            "clock",
            [
                summary_column("p50", processing_quantiles("validate", 0.5), unit="s"),
                summary_column("p95", processing_quantiles("validate", 0.95), unit="s"),
                summary_column("recent max", processing_recent_max_fleet("validate"), unit="s"),
            ],
            id=61, w=24, h=5, key_name="Clock",
            key_mappings=(("elapsed", "End-to-end"), ("real", "Timed wall"), ("cpu", "CPU")),
            label_columns=(("instance", "max owner"),), query_scope="job",
            description=(
                "Successful validation latency in the same shape as collation. p50 and p95 are "
                "event quantiles pooled across validators over a fixed five-minute window. Recent "
                "max is an exact retained observation and max owner names its validator. Compare "
                "end-to-end, timed wall and CPU to separate untimed waiting, blocking or "
                "descheduling, and computation. Validation phase timers can overlap, so their "
                "detailed diagnostic panel remains unstacked."
            ),
        ),
        stacked_timeseries(
            "Collate time stats — mean per block — ${chain:text}",
            *[line(label, collation_phase_mean("real", phase))
              for phase, label in PIPELINE_LABELS],
            line("Other work", collation_other_work("real")),
            line("Wait externals", below_zero(collation_wait("wait_externals"))),
            line("Other wait", below_zero(collation_other_wait())),
            scope="all successful collations in the selected job", unit="s", id=62,
            w=24, h=10, min=None, query_scope="job",
            axis_label="seconds / block (+ work, − waiting)",
            styles=[series_style("Other work", color="gray"),
                    series_style("Wait externals", color="purple"),
                    series_style("Other wait", color="#555555")],
            description=(
                "The devnet-style answer to where collation time goes. Each point is the mean "
                "for one successful block: additive outer work phases stack above slot zero; "
                "explicit external-message waiting and otherwise unattributed waiting stack "
                "below it. Other work is total measured real time minus the named outer phases, "
                "clamped at zero. Nested transaction and preliminary-storage timers are excluded "
                "because adding them here would double count their parent phase. Hover one "
                "timestamp for its complete breakdown. This pools rotating collators across the "
                "selected job and intentionally ignores Instance."
            ),
        ),
        stacked_timeseries(
            "Collate CPU stats — mean per block — ${chain:text}",
            *[line(label, collation_phase_mean("cpu", phase))
              for phase, label in PIPELINE_LABELS],
            line("Other CPU", collation_other_work("cpu")),
            scope="all successful collations in the selected job", unit="s", id=63,
            w=24, h=9, query_scope="job", axis_label="CPU seconds / block",
            styles=[series_style("Other CPU", color="gray")],
            description=(
                "Process CPU seconds spent on one successful collation, split across the same "
                "additive outer phases and colors as the wall-time chart above. Other CPU is the "
                "measured total minus named outer phases, clamped at zero. This is CPU cost per "
                "block, not host CPU utilization: compare it with real time above to distinguish "
                "computation from blocking or descheduling. Nested timers are deliberately "
                "excluded. The population is job-wide because collators rotate."
            ),
        ),
        chain_timeseries(
            "Slot timeline — zero is slot start — ${chain:text}",
            line("{{mark}}", slot_mark_median(
                "~collate_start|collate_finish|validation_finish|finalize_cert|apply")),
            line("slot start", "vector(0)"),
            line("slot end", f"vector({SLOT})"),
            scope="successful winning collations across the selected job", unit="s", id=64,
            w=24, h=8, min=None, query_scope="job",
            axis_label="median seconds from slot start", fill=0, line_width=2,
            styles=[series_style("slot start", width=1, dash=(3, 3), color="gray"),
                    reference_line("slot end")],
            transformations=[
                rename_by_regex(r"^collate_start$", "Collation starts"),
                rename_by_regex(r"^collate_finish$", "Collation finishes"),
                rename_by_regex(r"^validation_finish$", "Validation finishes"),
                rename_by_regex(r"^finalize_cert$", "Certificate finalizes"),
                rename_by_regex(r"^apply$", "Block applies"),
            ],
            description=(
                "The median local winning-block path on one common clock. Zero is the scheduled "
                "start of the slot being collated: negative means pipeline pre-roll, positive "
                "means after slot start, and slot end is the configured budget. The five marks "
                "tell the story from collation start through local apply without p95, mean and "
                "retained-max overlays. Expand the detailed consensus row for tails and exact "
                "outliers. This pools the rotating collator population and ignores Instance."
            ),
        ),
    ]),
    row("Chain state", id=100, collapsed=True, panels=[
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
    row("Chain state history", id=104, collapsed=True, panels=[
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
                "targets: worst (max), p95, median, average, and best (minimum) at each point. A "
                "max-only rise isolates a lagging node; p95/median rising with it points to a "
                "fleet-wide stall. "
                "Missing targets are excluded, and with a small selection p95 nearly follows max. "
                "An offline target disappears; check the Overview offline-target card alongside "
                "this panel. Negative/future clock skew is clamped to zero, so best is not a "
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
                "median, average, and best (minimum) across selected reporting targets at each "
                "point. A max-only rise isolates one lagging node; p95/median rising with it means basechain "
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
    row("Block activity", id=101, collapsed=True, panels=[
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
    row("Block production — detailed attribution", id=102, collapsed=True, panels=[
        chain_timeseries(
            "Collation time per block vs slot — ${chain:text}",
            line("{{job}} / {{instance}}", collating("job, instance")),
            line("any collator (chain)", collating(None)),
            line("slot budget", f"vector({SLOT})"),
            scope="each collator, and the fleet as one", unit="s", id=7, h=9,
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
        chain_timeseries(
            "Collation event tails (5m) — ${chain:text}",
            *[line(f"{clock} p{int(q * 100)}", processing_quantile("collate", clock, q))
              for clock in ("elapsed", "real", "cpu") for q in (0.5, 0.95)],
            line("slot budget", f"vector({SLOT})"),
            scope="successful collations across every collator", unit="s", id=8,
            query_scope="job", axis_label="seconds / collation",
            fill=0, line_width=2,
            legend=table_legend("lastNotNull", "max", sort="Max", placement="right"),
            styles=[reference_line("slot budget")],
            description=(
                "Actual event distributions over a fixed five-minute window, pooled across the "
                "rotating collators: median and p95 end-to-end elapsed, attributed real work, and "
                "process CPU time for one successful collation. These are six independent "
                "quantiles and are never stacked or added. Elapsed includes wait_externals; real "
                "measures instrumented wall time and CPU measures execution cost. A widening "
                "elapsed-to-real gap points to waits outside the timed work. Real rising while "
                "CPU stays flat identifies blocking or descheduling inside timed scopes (on macOS, "
                "fsync is a common cause); CPU rising with real points to computation. The dashed line is the "
                "configured slot budget, not a measured sample. Use the retained-max and phase "
                "panels below to identify the node and cause behind a p95 excursion. Failed "
                "attempts, including discarded internal retries, are excluded from these success "
                "tails but included in the CPU-load panel below; error CPU is best-effort when a "
                "timer scope is still active at failure reporting."
            ),
        ),
        fleet_timeseries(
            "Validation mean totals per block — ${chain:text}",
            *[attributed(f"{clock} mean", validation_total(clock))
              for clock in ("elapsed", "real", "cpu")],
            line("slot budget", f"vector({SLOT})"),
            unit="s", id=9, h=9,
            fill=0, line_width=1, axis_label="seconds / validation",
            legend=table_legend("lastNotNull", "max", sort=None, placement="right"),
            styles=[reference_line("slot budget")],
            description=(
                "Worst validator's mean time per successful validation, with stable node "
                "attribution for end-to-end elapsed, attributed real work and process CPU. The "
                "three worst lines can belong to different nodes. Elapsed minus real exposes "
                "untimed waits; real rising without CPU exposes blocking or descheduling, while "
                "real and CPU rising together points to computation. Use the event-tail and retained-max "
                "panels below for p50, p95 and a single worst event. No successful validation in "
                "the window renders No data."
            ),
        ),
        stacked_timeseries(
            "Collation nested work (per block) — ${chain:text}",
            line("{{phase}}", share_of_block(summed("phase", stage(
                "collate", clock="real", result="ok", phase=TRANSACTIONS)))),
            line("transaction total", per_block(collated_seconds("real", TRANSACTIONS))),
            line("preliminary storage",
                 per_block(collated_seconds("real", "prelim_storage_stat"))),
            scope="every collator in the fleet", unit="s", id=37,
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
        chain_timeseries(
            "Validation event tails (5m) — ${chain:text}",
            *[line(f"{clock} p{int(q * 100)}", processing_quantile("validate", clock, q))
              for clock in ("elapsed", "real", "cpu") for q in (0.5, 0.95)],
            line("slot budget", f"vector({SLOT})"),
            scope="successful validations across every validator", unit="s", id=56,
            query_scope="job", axis_label="seconds / validation",
            fill=0, line_width=2,
            legend=table_legend("lastNotNull", "max", sort="Max", placement="right"),
            styles=[reference_line("slot budget")],
            description=(
                "Actual validation event distributions over a fixed five-minute window, pooled "
                "across validators: median and p95 end-to-end elapsed, attributed real work and "
                "process CPU time. These are independent quantiles and are never stacked or "
                "added. A widening elapsed-to-real gap points to waits outside timed work; real "
                "rising while CPU stays flat points to blocking or descheduling inside timed "
                "scopes; CPU rising with real points to computation. Use the retained-max and phase panels "
                "below to identify the node and cause behind a p95 excursion."
            ),
        ),
        agg_timeseries(
            "Collation real/CPU phases by node — ${chain:text}",
            agg_line(phase_per_node("collate", PIPELINE, "collated"), key="clock, phase"),
            unit="s", id=47, h=9,
            axis_label="seconds / block", fill=0, line_width=1,
            legend=table_legend("lastNotNull", "max", sort="Max", placement="right"),
            description=(
                "Which collator is slowest in which real or CPU phase: each node's own seconds in a phase per "
                "block it collated, collapsed across nodes by the Node aggregation switch — worst "
                "by default, so a line is the slowest collator's cost for that phase and the "
                "hidden ⇒ row names it. The total-tail and retained-max panels show how bad a "
                "collation was; this says where its real or CPU cost landed and on whom. Only one "
                "node collates each block, so a node contributes only "
                "while it holds the slot and the series are sparse during rotation — a phase with "
                "no successful collation on any node in the window renders no line. Deliberately "
                "not stacked: these are separate nodes' readings and do not add."
            ),
        ),
        agg_timeseries(
            "Validation real/CPU phases by node — ${chain:text}",
            agg_line(phase_per_node("validate", VALIDATION, "validated"), key="clock, phase"),
            unit="s", id=48, h=9,
            axis_label="seconds / validation", fill=0, line_width=1,
            legend=table_legend("lastNotNull", "max", sort="Max", placement="right"),
            description=(
                "Which validator is slowest in which real or CPU phase: each node's own seconds in a phase per "
                "block it validated, collapsed across nodes by the Node aggregation switch — worst "
                "by default, with the hidden ⇒ row naming that node. Every validator validates "
                "every block, so unlike the collation twin this population is dense and the "
                "spread between worst and median is a real per-node comparison rather than an "
                "artefact of who held the slot. CPU distinguishes computation from wall-time "
                "blocking. Validation phases can run in parallel contexts, so "
                "they do not add up to the per-block total on the panel above and are never "
                "stacked."
            ),
        ),
        fleet_timeseries(
            "Collation CPU load across nodes — ${chain:text}",
            *fleet_spread(processing_cpu_load("collate")),
            unit="short", id=49, h=9,
            axis_label="CPU s/s", fill=0, line_width=2,
            legend=table_legend("lastNotNull", "max", sort="Max", placement="right"),
            styles=SPREAD_STYLES,
            description=(
                "CPU seconds spent collating per wall second, shown as worst, p95, median, average, "
                "and best across selected nodes. One means one CPU core continuously consumed; "
                "values can exceed one when work runs in parallel. A worst-only rise identifies a "
                "hot collator and the hidden attribution row names it; a fleet-wide rise moves the "
                "median too. This is CPU cost, not elapsed time, and therefore excludes pure fsync "
                "or scheduling waits. Successful, failed, and discarded retry attempts all "
                "contribute; an error scope still active during reporting can be omitted."
            ),
        ),
        fleet_timeseries(
            "Validation CPU load across nodes — ${chain:text}",
            *fleet_spread(processing_cpu_load("validate")),
            unit="short", id=50, h=9,
            axis_label="CPU s/s", fill=0, line_width=2,
            legend=table_legend("lastNotNull", "max", sort="Max", placement="right"),
            styles=SPREAD_STYLES,
            description=(
                "CPU seconds spent validating per wall second, shown as worst, p95, median, "
                "average, and best across selected validators. One means one CPU core continuously "
                "consumed. The worst line's hidden row names the range-dominant node. Compare CPU "
                "with elapsed and real tails: real rising without CPU indicates blocking or "
                "descheduling, while elapsed rising without real indicates untimed waits. CPU "
                "rising with real indicates expensive validation work."
            ),
        ),
        fleet_timeseries(
            "Collation exact recent maxima — ${chain:text}",
            *[attributed(f"{clock} {label} retained max",
                         processing_recent_max("collate", clock, result))
              for result, label in (("ok", "success"), ("error", "failed/retry"))
              for clock in ("elapsed", "real", "cpu")],
            unit="s", id=51, h=9,
            axis_label="seconds / collation", fill=0,
            legend=table_legend("lastNotNull", "max", sort="Max", placement="right"),
            description=(
                "Exact per-attempt maxima retained by each node for roughly 10–20 minutes, then "
                "collapsed to the fleet worst with stable node attribution. Success and "
                "failed/retry attempts stay separate, so an expensive discarded internal retry "
                "cannot disappear from the success-only p50/p95 above. Elapsed, real, and CPU "
                "maxima may belong to different nodes and attempts; the hidden rows name their "
                "range owners. Error real/CPU are best-effort when a timer scope was still active "
                "at failure reporting. Retention expires in generation-boundary cliffs."
            ),
        ),
        fleet_timeseries(
            "Validation exact recent maxima — ${chain:text}",
            *[attributed(f"{clock} {label} retained max",
                         processing_recent_max("validate", clock, result))
              for result, label in (("ok", "success"), ("error", "failed"))
              for clock in ("elapsed", "real", "cpu")],
            unit="s", id=52, h=9,
            axis_label="seconds / validation", fill=0,
            legend=table_legend("lastNotNull", "max", sort="Max", placement="right"),
            description=(
                "Exact per-attempt validation maxima retained per node for roughly 10–20 minutes, "
                "with successful and failed validations kept as separate lines. The visible lines "
                "are the fleet worst and the hidden rows name the nodes that owned them over the "
                "visible range. This catches a single pathological success or failure that a mean "
                "or p95 may hide; compare elapsed, real and CPU to separate untimed waits, blocking, "
                "and computation. Error real/CPU are best-effort when a timer scope was still active. "
                "Retention expires in generation-boundary cliffs."
            ),
        ),
        agg_timeseries(
            "Collation phase outliers — ${chain:text}",
            agg_line(phase_recent_max("collate", "~" + "|".join(PIPELINE_ORDER)),
                     key="result, clock, phase"),
            unit="s", id=53, h=10,
            axis_label="retained max seconds", fill=0, line_width=1,
            legend=table_legend("lastNotNull", "max", sort="Max", placement="right"),
            description=(
                "Retained exact maximum for every outer collation phase, split by success/error "
                "and real/CPU clock, then collapsed across nodes by Node aggregation. Failed "
                "includes discarded internal retries. Worst is the default and the hidden row "
                "names the collator. This is the causal companion to the total retained maximum, "
                "but each phase maximum may come from a different attempt and must not be read as "
                "a decomposition of that worst total event. Error phases are best-effort when a "
                "timer scope was still active at reporting. A large "
                "real-but-not-CPU phase suggests blocking, while both rising suggests computation. "
                "The outer phases are additive per attempt; nested transaction "
                "and preliminary-storage timers remain excluded."
            ),
        ),
        agg_timeseries(
            "Validation phase outliers — ${chain:text}",
            agg_line(phase_recent_max("validate", VALIDATION), key="result, clock, phase"),
            unit="s", id=54, h=10,
            axis_label="retained max seconds", fill=0, line_width=1,
            legend=table_legend("lastNotNull", "max", sort="Max", placement="right"),
            description=(
                "Retained exact maximum for every validation phase, split by success/error and "
                "real/CPU clock, then collapsed across nodes by Node aggregation. Worst is the "
                "default and the hidden row names the validator. Each phase maximum may come from "
                "a different validation, and phase timers can overlap or run in parallel; these "
                "are therefore independent outlier signals, never a stack or an additive "
                "decomposition of the worst total event. Error phases are best-effort when a "
                "timer scope was still active at reporting."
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
            scope="every collator in the fleet", unit="short", id=23, h=9,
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
            scope="every collator in the fleet", unit="bytes", id=24, h=9,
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
            unit="short", id=38, w=24, h=10,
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
    row("Consensus round — detailed slot analysis", id=106, collapsed=True, panels=[
        fleet_timeseries(
            "Collator-view timeline: zero is target slot start — ${chain:text}",
            line("{{mark}} median", slot_mark_median()),
            line("{{mark}} mean", slot_mark_mean()),
            line("{{mark}} after-zero p95", slot_mark_quantile("after", 0.95)),
            line("{{mark}} before-zero p95", below_zero(slot_mark_quantile("before", 0.95))),
            attributed("{{mark}} worst late", slot_mark_recent_max("after"), key="mark"),
            attributed("{{mark}} worst early", slot_mark_recent_max("before"), key="mark",
                       shown=below_zero(summed("mark", slot_mark_recent_max("before"), agg="max"))),
            line("zero", "vector(0)"),
            line("slot budget", f"vector({SLOT})"),
            unit="s", id=41, w=24, h=11, fill=0, line_width=2,
            axis_label="seconds from slot start", min=None,
            legend=table_legend("lastNotNull", "min", "max", sort=None, placement="right"),
            styles=[reference_line("slot budget"),
                    series_style("zero", width=1, fill=0, dash=(3, 3), color="gray"),
                    series_style(".* p95", regex=True, width=1, dash=(6, 4))],
            description=(
                "Actual event positions relative to the scheduled start of the slot being "
                "collated: zero is that target slot start, negative means the event occurred in "
                "the pre-roll, and positive means it occurred after the slot began. This is the "
                "local collator's path for winning full-block candidates only — empty, losing and "
                "abandoned candidates are not in this latency population. It must not be read as "
                "a cross-validator timeline, "
                "because remote validators do not carry the collator's authoritative slot zero. "
                "Median is signed: because both sides contain the identical population, only one "
                "side can have a positive median; their difference is valid. The mean is the "
                "after-side mean minus the before-side mean. The "
                "paired histograms cannot contain negative samples, so both sides receive every "
                "event with the opposite side explicitly zero-padded: 'after-zero p95' is the p95 "
                "lateness with early events entered as zero; 'before-zero p95' is drawn negative "
                "and is the p95 earliness with late events entered as zero. They are independent "
                "one-sided quantiles, never subtracted, stacked, or added. The worst late/early "
                "lines are exact per-event retained extrema for roughly 10–20 minutes; hidden "
                "tooltip rows identify their range-dominant collators, and opposite sides may "
                "belong to different events. Marks progress from collation start/finish "
                "through local candidate receipt and validation, votes/certificates, then local "
                "apply. Missing local marks simply have no sample. Every series pools the same "
                "rotating-collator population across the selected jobs and intentionally ignores "
                "the Instance selector; exact extremes retain job/instance labels only for "
                "attribution. The signed mean and both p95 sides use the same fixed five-minute "
                "window so zooming cannot redefine them."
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
                "stage and the hidden ⇒ row names it. The fixed-five-minute panel below gives the "
                "event p50/p95; this panel answers the different attribution question using "
                "worst- or p95-over-nodes of each node's mean. This one keeps collate as the single Flow stage, which "
                "is elapsed time and therefore mostly the deliberate wait for the slot boundary "
                "and for externals; the block-processing panels split its wall and CPU cost. "
                "Only winning full-block candidates enter this population. Populations differ by stage — "
                "collate and publish come from that slot's collator alone. Deliberately not "
                "stacked: these are separate nodes' readings and do not add."
            ),
        ),
        chain_timeseries(
            "Consensus stage tails (5m) — ${chain:text}",
            line("{{stage}} p50", stage_quantile(0.5)),
            line("{{stage}} p95", stage_quantile(0.95)),
            line("slot budget", f"vector({SLOT})"),
            scope="every node that observed each stage", unit="s", id=55, w=24, h=9,
            query_scope="job", axis_label="seconds / observed stage", fill=0, line_width=2,
            legend=table_legend("lastNotNull", "max", sort="Max", placement="right"),
            styles=[reference_line("slot budget"),
                    series_style(".* p95", regex=True, width=3)],
            description=(
                "Median and p95 of each independently observed consensus-stage duration over a "
                "fixed five-minute window, pooled across validators before quantile calculation. "
                "Quantiles are never stacked: adding stage p95s constructs a round that no node "
                "observed. Populations differ by stage — collate and publish occur only on the "
                "local collator; later marks occur on participating validators, and a node lacking "
                "either endpoint contributes no sample. Use the per-node mean panel above for "
                "attribution and the collator-view timeline for actual positions against slot zero."
            ),
        ),
        fleet_timeseries(
            "Consensus stage exact recent maxima — ${chain:text}",
            attributed("{{stage}} retained max", stage_recent_max(), key="stage"),
            unit="s", id=57, w=24, h=9,
            axis_label="retained max seconds", fill=0, line_width=2,
            legend=table_legend("lastNotNull", "max", sort="Max", placement="right"),
            description=(
                "Exact maximum observation for each consensus stage retained by every node for "
                "roughly 10–20 minutes, then collapsed to the fleet worst. The hidden row names "
                "the node that owned each stage's range-dominant maximum. This is the single-event "
                "worst-case companion to the fixed-five-minute p50/p95 panel: one pathological "
                "stage remains visible even when p95 does not move. Retention expires in "
                "generation-boundary cliffs."
            ),
        ),
        fleet_timeseries(
            "Slot handoff: dead time vs head start — ${chain:text}",
            line("dead time (mean per handoff)", handoff_mean("slot_gap")),
            line("dead time p50", handoff_quantile("slot_gap", 0.5)),
            line("dead time p95", handoff_quantile("slot_gap", 0.95)),
            line("dead time p99", handoff_quantile("slot_gap", 0.99)),
            line("head start (mean per handoff)", below_zero(handoff_mean("slot_lead"))),
            line("head start p50", below_zero(handoff_quantile("slot_lead", 0.5))),
            line("head start p95", below_zero(handoff_quantile("slot_lead", 0.95))),
            line("head start p99", below_zero(handoff_quantile("slot_lead", 0.99))),
            attributed("worst dead time", handoff_recent_max("slot_gap")),
            attributed("worst head start", handoff_recent_max("slot_lead"),
                       shown=below_zero(summed(None, handoff_recent_max("slot_lead"), agg="max"))),
            line("slot budget", f"vector({SLOT})"),
            unit="s", id=42, h=9, min=None,
            axis_label="seconds",
            styles=[reference_line("slot budget"),
                    series_style("dead time (mean per handoff)", width=3, color="purple"),
                    series_style("dead time p50", color="light-blue"),
                    series_style("head start (mean per handoff)", width=3, color="green"),
                    series_style("head start p95", color="light-green")],
            description=(
                "The handoff around prior-slot local completion, drawn from both sides of that "
                "moment. For a full block zero is local accept_block/apply finishing, so storage "
                "and fsync remain inside the prior round; for empty or skipped slots zero is the "
                "certificate. Above it is dead time: how long after that completion a collator "
                "started collating the next — the part of the slot the chain spends producing "
                "nothing, which block rate alone cannot separate from slow collation or slow "
                "validation. Two things land there, both idle: slack left when a round finished "
                "well inside its wall-clock-paced slot, and the real wait at a leader-window "
                "handoff, where the incoming leader cannot start until the previous leader's "
                "block arrives. Below zero is the head start: the collation of the next slot was "
                "already running that long when the completion happened, so the chain was pipelining "
                "rather than waiting. Healthy pipelining sits below zero; dead time sits above. "
                "Every handoff contributes to both, one of them as an explicit zero, so the two "
                "means are comparable and their difference is the mean signed handoff. The "
                "exact retained worst on each side stays visible for roughly 10–20 minutes; "
                "its hidden tooltip row names the range-dominant collator. The two extrema may "
                "come from different handoffs and are not subtracted. On the "
                "masterchain a large dead time is NORMAL on a healthy fast chain: MC collation "
                "has no pre-roll (start_collate_before = 0), so when the round finishes early "
                "the rest of the slot is unused budget, not a stall — an idle Linux net shows "
                "~355 ms dead time at exactly the target block rate. Dead time shrinks toward "
                "zero as the chain saturates while the head start grows — read them beside the "
                "stage tails and slot timeline, not as larger-is-worse gauges. Compare "
                "the mean with the dashed slot budget for the share of the slot "
                "left unused. Only the node collating around that completion observes a handoff. "
                "Means and quantiles pool all rotating collators; retained extremes preserve node "
                "attribution. All intentionally ignore the instance selector."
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
                "accepted for it. A rising empty or skipped share with healthy stage tails "
                "means the time went to the handoff, not to producing or checking a block."
            ),
        ),
    ]),
    row("Block propagation — source races", id=105, collapsed=True, panels=[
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
    row("External messages — admission, execution, removal", id=103, collapsed=True, panels=[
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
