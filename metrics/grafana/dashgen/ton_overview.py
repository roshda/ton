"""TON Overview: is the fleet healthy, and which board explains the answer."""

from .lib import (
    LIST_LEGEND,
    NODE,
    SEL,
    SLOT,
    agg_line,
    agg_timeseries,
    agg_variable,
    alerts_table,
    attributed,
    breach_timeline,
    chain_timeseries,
    column,
    condition,
    dashboard,
    failure_bands,
    fleet_timeseries,
    line,
    node_severity,
    node_severity_timeline,
    of_target_bands,
    plain_stat,
    rate,
    ratio,
    row,
    scorecard,
    sel,
    series_style,
    slot_variable,
    standard_variables,
    summed,
    table_legend,
    thresholds,
    top_keys,
    top_total,
    worker_occupancy,
    worst_node_stat,
)

ACTORS, BLOCKCHAIN, NETWORK = "ton-actors", "ton-blockchain", "ton-network"
RATE = "$__rate_interval"


def both_transports(metric, order, **labels):
    """One per-node series covering adnl and quic, each side tagged with the transport it came
    from. `order` is per panel: the two families were written in whichever order came to hand."""
    def tagged(transport):
        counter = f"ton_{transport}_{metric}_total{sel(**NODE, **labels)}"
        return f'label_replace(rate({counter}[{RATE}]), "transport", "{transport}", "", "")'

    return summed("job, instance", " or ".join(tagged(t) for t in order))


def masterchain_rate(over):
    """Masterchain blocks/s: the seqno delta when every node reports arrivals, else their median."""
    seqno = f"ton_masterchain_seqno{SEL}"
    arrivals = f"ton_first_received_total{sel(**NODE, workchain='-1')}"
    delta = f"clamp_min((max({seqno}) - max({seqno} offset 1m)) / 60, 0)"
    everyone_reports = (f"count(max by (job, instance) ({seqno}))"
                        f" == count(max by (job, instance) ({arrivals}))")
    median = f"quantile(0.5, sum by (job, instance) (rate({arrivals}[{over}])))"
    return f"({delta} and on () ({everyone_reports})) or {median}"


def mc_age_floor():
    """The freshest node's masterchain age per job: the chain-versus-node stall discriminator.

    Job-scoped, never narrowed by $instance — a chain stall is a property of the whole job, so the
    floor climbing means the fleet is behind together and no single node is to blame.
    """
    return (f"min by (job) (clamp_min(ton_masterchain_block_age_seconds"
            f"{sel(job='~$job')}, 0))")


def shard_rate(over):
    """Shardchain blocks/s as the median node's first-arrival rate."""
    arrivals = f"ton_first_received_total{sel(**NODE, workchain='0')}"
    return f"quantile(0.5, sum by (job, instance) (rate({arrivals}[{over}])))"


def shard_collations(over):
    """Shard blocks this fleet collated successfully - the denominator of the shard-rate ratios."""
    return summed(None, f"rate(ton_collated_blocks_total"
                        f"{sel(**NODE, chain='shard', result='ok')}[{over}])")


def collation_budget(over):
    """Collation seconds per produced block, minus waiting, as a share of the configured slot."""
    def phase(name):
        spent = sel(**NODE, operation="collate", chain="shard", phase=name,
                    clock="elapsed", result="ok")
        return summed(None, f"rate(ton_block_processing_seconds_total{spent}[{over}])")

    return (f"({phase('total')} - {phase('wait_externals')})"
            f" / ({shard_collations(over)} > 0) / {SLOT}")


def discarded_share(over):
    """Candidates collated but never applied - trustworthy only while every node reports both."""
    counted = f"ton_collated_blocks_total{sel(**NODE, chain='shard', result='ok')}"
    arrivals = f"ton_first_received_total{sel(**NODE, workchain='0')}"
    both_report = (f"count(max by (job, instance) ({counted}))"
                   f" == count(max by (job, instance) ({arrivals}))")
    return (f"clamp_min(1 - {shard_rate(over)} / {shard_collations(over)}, 0)"
            f" and on () ({shard_collations(over)} > 0) and on () ({both_report})")


def error_share(metric, over):
    """Failed attempts over all attempts for one block-production stage."""
    attempts = f"ton_{metric}_blocks_total{sel(**NODE, chain='shard')}"
    errors = f"ton_{metric}_blocks_total{sel(**NODE, chain='shard', result='error')}"
    return (f"sum(rate({errors}[{over}]))"
            f" / (sum(rate({attempts}[{over}])) > 0)")


def failure_ratio(name, failed, attempted, **labels):
    """One node's failures over its attempts; the > 0 hides transports that never fail."""
    by = "job, instance"
    guarded = ratio(rate(failed, by, **labels), rate(attempted, by, **labels))
    return agg_line(f"{guarded} > 0", name=name)


def synced_applied(over):
    """Applied externals per second, counting only nodes whose view of the chain is current."""
    fresh = f"abs(ton_masterchain_block_age_seconds{SEL}) < 120"
    caught_up = (f"clamp_min(ton_masterchain_seqno{SEL}"
                 f" - ton_shardclient_seqno{SEL}, 0) <= 2")
    applied = f"rate(ton_applied_ext_messages_total{sel(**NODE, chain='shard')}[{over}])"
    return (f"quantile(0.5, {applied} and on (job, instance) ({fresh})"
            f" and on (job, instance) ({caught_up}))")


def chain_activity(title, chain, block_rate, *, id, description):
    """Blocks the chain applied, plus what this fleet collated and validated for it."""
    def outcome(verb, metric, extra=""):
        return line(f"{verb} {{{{result}}}}{extra}",
                    summed("result", f"rate(ton_{metric}_blocks_total"
                                     f"{sel(**NODE, chain=chain)}[{RATE}])"))

    validators = summed("job, instance", f"ton_validator_groups{sel(**NODE, chain=chain)} > 0",
                        agg="max")
    per_validator = f" / scalar(clamp_min(count({validators}), 1))"
    validated = outcome("validated", "validated", " / validator")
    return chain_timeseries(
        title,
        line("chain block rate", block_rate),
        outcome("collated", "collated"),
        line(validated.name, validated.expr + per_validator),
        scope="every selected node", unit="ops", id=id, w=6, h=9,
        styles=[series_style("chain block rate", color="green"),
                series_style("collated ok", color="blue"),
                series_style("validated ok / validator", color="purple"),
                series_style("collated error", color="red"),
                series_style("validated error / validator", color="orange")],
        description=description,
    )


def validator_count(**chain):
    """Nodes holding at least one validator group; without a chain, of any kind."""
    groups = f"ton_validator_groups{sel(**NODE, **chain)}"
    return f"count(max by (job, instance) ({groups}{' > 0' if chain else ''})) or vector(0)"


def top_traffic(direction):
    """The busiest payload types per transport, ranked by total volume over the visible range."""
    def per_transport(transport):
        metric = f"ton_{transport}_app_messages_total"
        scope = sel(**NODE, direction=direction)
        total = summed("tl", summed("job, instance, tl",
                                    f"increase({metric}{scope}[$__range] @ end())"), agg="max")
        return agg_line(summed("job, instance, tl", f"rate({metric}{scope}[{RATE}])"),
                        key="tl", name=f"{transport} {{{{tl}}}}",
                        top=top_keys("tl", total, n=5))

    return [per_transport("adnl"), per_transport("quic")]


# Triage conditions registry — one inline red/warn bool per condition over base ton_* metrics, the
# single source of truth every triage panel derives from (severity, breach, scorecard sev column,
# node timeline, alerts table). Node conditions (keyed (job, instance)) feed severity; chain ones
# (keyed (job)/fleet) feed breach and the alerts table only. Thresholds are metrics/prometheus's
# README table, so a red cell, a red breach band and the paging rule all agree. max by (job,
# instance) normalises every node bool so a stray target label cannot leak into the severity sum.
UP = f"max by (job, instance) (up{SEL})"
EXPORT_AGE = (f"max by (job, instance) "
              f"(time() - ton_exporter_last_collection_timestamp_seconds{SEL})")
MC_AGE = f"max by (job, instance) (clamp_min(ton_masterchain_block_age_seconds{SEL}, 0))"
SHARD_LAG = (f"max by (job, instance) (clamp_min(ton_masterchain_seqno{SEL}"
             f" - ton_shardclient_seqno{SEL}, 0))")
WEDGE = f"max by (job, instance) (ton_actor_scheduler_current_execute_seconds{SEL})"
MEMPOOL_AGE = f"max by (job, instance) (ton_mempool_oldest_ext_message_age_seconds{SEL})"
RX_RATE = both_transports("wire_dropped", ("quic", "adnl"), direction="in", reason="limited")
CPU_OCC, IO_OCC = worker_occupancy("cpu"), worker_occupancy("io")

# Red when over 120 s, OR up with no age sample yet — still syncing is red, not no-data.
# Red when the head is old, or when a node that was reporting it stopped: the second arm is what
# catches a wedged or resyncing node whose gauge simply vanishes. It is gated on having reported
# within the hour, because "never reported" is a different animal — a liteserver, a node_exporter,
# Prometheus itself — and calling those masterchain-stale forever is noise, not a finding.
MC_REPORTED = (f"count by (job, instance) (max_over_time("
               f"ton_masterchain_block_age_seconds{SEL}[1h])) > bool 0")
MC_STALE_RED = (f"({MC_AGE} > bool 120) or (({MC_REPORTED})"
                f" unless max by (job, instance) (ton_masterchain_block_age_seconds{SEL}))")

TRIAGE_CONDITIONS = [
    condition("unreachable", "unreachable", severity="critical", scope="node",
              red=f"{UP} == bool 0", for_s=120, alertname="TonTargetDown"),
    condition("exporter_stale", "exporter stale", severity="warning", scope="node",
              warn=f"({EXPORT_AGE} > bool 60) * ({UP} == bool 1)",
              red=f"({EXPORT_AGE} > bool 120) * ({UP} == bool 1)",
              for_s=120, alertname="TonExporterCollectionStale"),
    condition("mc_stale", "mc stale", severity="warning", scope="node",
              warn=f"{MC_AGE} > bool 30", red=MC_STALE_RED,
              for_s=120, alertname="TonMasterchainStale"),
    condition("shard_lag", "shard lag", severity="warning", scope="node",
              warn=f"{SHARD_LAG} > bool 5", red=f"{SHARD_LAG} > bool 20",
              for_s=300, alertname="TonShardClientLagging"),
    condition("cpu_saturated", "cpu saturated", severity="warning", scope="node",
              warn=f"({CPU_OCC}) > bool 0.8", red=f"({CPU_OCC}) > bool 0.95",
              for_s=600, alertname="TonCpuWorkersSaturated"),
    condition("io_saturated", "io saturated", severity="warning", scope="node",
              warn=f"({IO_OCC}) > bool 0.8", red=f"({IO_OCC}) > bool 0.95",
              for_s=600, alertname="TonIoWorkerSaturated"),
    condition("wedged_worker", "wedged worker", severity="critical", scope="node",
              warn=f"{WEDGE} > bool 5", red=f"{WEDGE} > bool 30",
              for_s=60, alertname="TonWorkerWedged"),
    condition("rx_overflow", "rx overflow", severity="warning", scope="node",
              warn=f"({RX_RATE}) > bool 10", red=f"({RX_RATE}) > bool 1000",
              for_s=300, alertname="TonKernelRxOverflowSevere"),
    # Red already means past the 600 s TTL, so the debounce only has to outlast a scrape or two:
    # a further five minutes of that would be detecting a stalled sweeper, not mempool pressure.
    condition("mempool_rot", "mempool rot", severity="warning", scope="node",
              warn=f"{MEMPOOL_AGE} > bool 300", red=f"{MEMPOOL_AGE} > bool 600",
              for_s=60, alertname="TonMempoolOldestNearTTL"),
    condition("mc_rate_low", "mc rate low", severity="critical", scope="chain",
              warn=f"({masterchain_rate('1m')}) < bool (0.8 / {SLOT})",
              red=f"({masterchain_rate('1m')}) < bool (0.5 / {SLOT})",
              for_s=120, alertname="TonMasterchainBlockRateCritical"),
    condition("chain_stalled", "chain stalled", severity="critical", scope="chain",
              red=f"({mc_age_floor()}) > bool 120",
              for_s=120, alertname="TonMasterchainStalled"),
    condition("shard_discard", "shard discard", severity="warning", scope="chain",
              red=f"({discarded_share('10m')}) > bool 0.3",
              for_s=600, alertname="TonShardDiscardRatioHigh"),
    condition("collation_slow", "collation slow", severity="warning", scope="chain",
              red=f"({collation_budget('1m')}) > bool 1",
              for_s=300, alertname="TonCollationBudgetOverrun"),
]

# The inline composite the severity tiles, scorecard sev column and node timeline all read.
NODE_SEVERITY = node_severity(TRIAGE_CONDITIONS)

# The scorecard columns: inline severity leads (hidden, sorts worst-first), then one health
# dimension per column. Occupancy and rx overflow are inline (worker_occupancy, both transports);
# mc age, shard lag, wedge and mempool oldest are the raw gauges their conditions threshold.
TRIAGE_COLUMNS = [
    column("sev", NODE_SEVERITY, thresholds=thresholds(("yellow", 1), ("red", 2))),
    column("mc age", MC_AGE,
           unit="s", thresholds=thresholds(("yellow", 30), ("red", 120)), drill=BLOCKCHAIN),
    column("shard lag", SHARD_LAG,
           unit="short", thresholds=thresholds(("yellow", 5), ("red", 20)), drill=BLOCKCHAIN),
    column("cpu occ", CPU_OCC, unit="percentunit",
           thresholds=thresholds(("yellow", 0.8), ("red", 0.95)), drill=ACTORS),
    column("io occ", IO_OCC, unit="percentunit",
           thresholds=thresholds(("yellow", 0.8), ("red", 0.95)), drill=ACTORS),
    column("wedge s", WEDGE,
           unit="s", thresholds=thresholds(("yellow", 5), ("red", 30)), drill=ACTORS),
    column("rx overflow", RX_RATE,
           unit="pps", thresholds=thresholds(("yellow", 10), ("red", 1000)), drill=NETWORK),
    column("mempool oldest", MEMPOOL_AGE,
           unit="s", thresholds=thresholds(("yellow", 300), ("red", 600)), drill=BLOCKCHAIN),
]

VARIABLES = [
    *standard_variables(),
    agg_variable(),
    slot_variable(),
]

ROWS = [
    row("Triage", id=199, panels=[
        alerts_table(
            "Firing alerts", TRIAGE_CONDITIONS, id=39, w=24, h=6,
            description=(
                "The triage conditions firing right now, recomputed inline from the base ton_* "
                "metrics — no recording rules or ALERTS series — so it populates on any Prometheus "
                "(devnet included), a threshold change re-evaluates across history. Each row is a "
                "condition whose red bool held past its debounce window. Critical sorts above "
                "warning above info; the severity cell carries the colour and the panel body "
                "stays neutral. The instance cell links to that node; a chain condition has no "
                "instance, so its cell is blank. This is the TRIAGE condition set (portable), not "
                "the full 32-rule paging set — that lives in ton-alerts.yml for Alertmanager. An "
                "empty table means nothing is firing."
            ),
        ),
        plain_stat(
            "Nodes bad now", f"count(({NODE_SEVERITY}) >= 2) or on () vector(0)",
            id=40, scope="all selected nodes", unit="short", w=8, h=5,
            thresholds=thresholds(("red", 1)),
            description=(
                "Selected nodes at severity red or worse right now — count(node_severity >= 2), "
                "the composite computed inline from the per-node red conditions (unreachable, "
                "masterchain stale, shard lag, worker saturation, wedged worker, RX overflow, "
                "mempool rot). A down node is counted once. Zero is green; any bad node turns it "
                "red. The scorecard below names them worst-first."
            ),
        ),
        worst_node_stat(
            "Node severity", NODE_SEVERITY, id=41, drill=None, unit="short", decimals=0,
            sparkline=False, name_labels=("instance",), w=8, h=5,
            thresholds=thresholds(("yellow", 1), ("red", 2)),
            description=(
                "The single worst node by inline node_severity (0 ok, 1 warn, 2 red, 3 warn+red), "
                "named. It is the top row of the scorecard, surfaced as a tile so the worst node "
                "has a name before you read the table. Warn (yellow) is a threshold crossed, red a "
                "hard one; 3 means both tiers are lit on the same node."
            ),
        ),
        plain_stat(
            "Chain stalled?", f"max({mc_age_floor()}) or on () vector(0)",
            id=42, scope="the freshest node per selected chain", unit="s", decimals=0, w=8, h=5,
            thresholds=thresholds(("yellow", 30), ("red", 120)),
            description=(
                "The masterchain age of the freshest node in each selected job — inline "
                "min by (job) (clamp_min(ton_masterchain_block_age_seconds, 0)), the "
                "chain-versus-node discriminator. If this grows the whole fleet is behind together "
                "and no single node is to blame: the chain has stalled or this Prometheus lost "
                "every node. A node stale while this floor stays low is that node's problem, shown "
                "as its mc-age cell in the scorecard. Red at 120 s mirrors TonMasterchainStalled."
            ),
        ),
        scorecard(
            "What is bad, where", TRIAGE_COLUMNS, id=43, w=24, h=8,
            description=(
                "One row per selected node, worst severity first, so the first screen is the "
                "worst nodes at any fleet size. Each cell paints its own threshold — the same "
                "numbers the inline triage conditions and the alert rules use — and links to the "
                "board that explains it: masterchain and mempool cells to TON Blockchain, worker "
                "and wedge cells to TON Actors, RX overflow to TON Network, the node name to its "
                "own overview. The leading severity column (inline node_severity) drives the sort "
                "and is hidden. Instant vectors only: it loads at four hundred targets. Occupancy "
                "colours at 0.8/0.95 (the saturation condition), tighter than the 0.5/0.8 "
                "Fleet-health tiles, which watch a gentler slope."
            ),
        ),
        node_severity_timeline(
            "Nodes that went bad — history", TRIAGE_CONDITIONS, id=45, w=24, h=8,
            description=(
                "A row for each node that was unhealthy at some point in the window, banded by "
                "inline node_severity: yellow warn, red bad, gaps healthy. This is the 'where' the "
                "scorecard loses once a breach recovers — it names which node was bad and when. "
                "Healthy nodes are not drawn, so the panel stays legible on a large fleet and an "
                "empty one means everything stayed healthy. Pair it with the breach history below "
                "(which condition) and the scorecard above (which condition, now)."
            ),
        ),
        breach_timeline(
            "Breach history", TRIAGE_CONDITIONS, id=44, w=24, h=7,
            description=(
                "One band per condition — the count breaching it, count(<red> == 1) computed "
                "inline over the visible range — so a band shows when a condition started and how "
                "widespread it is. Covers node-level conditions (the count is nodes breaching) "
                "and the chain-level ones below them — mc rate low, chain stalled, shard discard, "
                "collation slow (the count is jobs, and each mirrors the matching alert), so every "
                "firing condition here has a row that turns red with it. Green ok, red with the "
                "count once anything breaches. Height is fixed at the condition count, so this "
                "reads the same at eight nodes and four hundred; the two panels above say which "
                "node."
            ),
        ),
    ]),
    row("Fleet health", id=200, panels=[
        worst_node_stat(
            "Masterchain age",
            summed("job, instance", f"clamp_min(ton_masterchain_block_age_seconds{SEL}, 0)",
                   agg="max"),
            id=8, drill=BLOCKCHAIN, unit="s", decimals=1,
            thresholds=thresholds(("yellow", 30), ("red", 120)),
            description=(
                "Worst positive age of the last applied masterchain block across selected nodes "
                "(max — 'is any node stale'). A synced node tracks block time by a few seconds; a "
                "stalled or syncing node climbs. Negative/future clock skew is clamped to zero, so "
                "this is a staleness signal rather than a clock-skew alarm. Yellow at 30 s and red "
                "at 120 s are conservative deployment-neutral guides; tighten them for faster "
                "networks."
            ),
        ),
        worst_node_stat(
            "Shard lag",
            summed("job, instance", f"clamp_min(ton_masterchain_seqno{SEL}"
                                    f" - ton_shardclient_seqno{SEL}, 0)", agg="max"),
            id=10, drill=BLOCKCHAIN, unit="short",
            thresholds=thresholds(("yellow", 5), ("red", 20)),
            description=(
                "How many masterchain blocks the shard client trails the masterchain by "
                "(ton_masterchain_seqno - ton_shardclient_seqno, worst node). This is basechain "
                "processing lag: 0-2 is normal transient; sustained growth means shard blocks are "
                "applied slower than masterchain progresses, and basechain state (accounts, "
                "liteserver answers) goes stale even while MC block age looks healthy. Active "
                "shard count and validator-group membership live in the Workload row."
            ),
        ),
        worst_node_stat(
            "Actor CPU busy", worker_occupancy("cpu"), id=1, drill=ACTORS,
            unit="percentunit", decimals=1,
            thresholds=thresholds(("yellow", 0.5), ("red", 0.8)),
            description=(
                "Outer actor/coroutine dispatch time on cpu workers, including elapsed time in the "
                "current dispatch, divided by their thread count — worst node (max over the fleet; "
                "per-node and per-type breakdowns live on TON Actors). Signal-only work, gaps "
                "between handlers and finish bookkeeping are included. This is scheduler "
                "occupancy, not OS CPU: blocking and descheduling inside actor code are included. "
                "Sustained saturation can be relieved with more threads or less actor work."
            ),
        ),
        worst_node_stat(
            "Actor IO busy", worker_occupancy("io"), id=2, drill=ACTORS,
            unit="percentunit", decimals=1,
            thresholds=thresholds(("yellow", 0.5), ("red", 0.8)),
            description=(
                "Outer actor dispatch time on io workers, including elapsed time in the current "
                "dispatch, divided by their thread count — worst node (max over the fleet). "
                "Signal-only work, gaps between handlers and finish bookkeeping are included. This "
                "is scheduler occupancy, not OS CPU: blocking and descheduling inside actor code "
                "are included. Each scheduler has one io worker, so sustained saturation means "
                "moving work off polling actors."
            ),
        ),
        worst_node_stat(
            "Export age",
            summed("job, instance",
                   f"clamp_min(time() - ton_exporter_last_collection_timestamp_seconds{SEL}, 0)",
                   agg="max"),
            id=6, drill=None, unit="s", decimals=0,
            thresholds=thresholds(("yellow", 60), ("red", 120)),
            description=(
                "Worst time since a selected exporter began its latest collection attempt. If this "
                "rises while Prometheus is reachable, collection is stale or wedged; a failed "
                "gather still advances this timestamp, so use Targets down to detect that failure."
            ),
        ),
        worst_node_stat(
            "Longest running handler",
            summed("job, instance, actor",
                   f"ton_actor_scheduler_current_execute_seconds{SEL}", agg="max"),
            id=18, drill=ACTORS, name_labels=("instance", "actor"), unit="s", decimals=2,
            sparkline=False, thresholds=thresholds(("yellow", 1), ("red", 5)),
            description=(
                "Longest actor or coroutine dispatch currently in flight on any node (max over the "
                "fleet); the collecting worker is excluded. This is a gauge sampled at each "
                "scrape, so short wedges between scrapes can be missed. Yellow starts at 1 s and "
                "red at 5 s. Treat red as a wedge only when it persists for several scrapes "
                "because a short spike can be a legitimate large batch. Per-type attribution lives "
                "on TON Actors. The tile names the worst node and the actor currently holding its "
                "worker."
            ),
        ),
        plain_stat(
            "Targets down", f"count(up{SEL} == 0) or on() vector(0)",
            id=19, scope="all selected targets", unit="short",
            thresholds=thresholds(("red", 1)),
            description=(
                "Configured Prometheus targets currently down for jobs matching the TON scrape job "
                "variable. Set it to your scrape_config name or regex. Export age covers a "
                "responsive but wedged collector; this covers an endpoint that no longer answers. "
                "Renders 0 when no matching up series exist at all (job absent from Prometheus), "
                "so pair with an absent(up) alert for total-pipeline loss."
            ),
        ),
        worst_node_stat(
            "Kernel RX overflow", both_transports("wire_dropped", ("quic", "adnl"),
                                                  direction="in", reason="limited"),
            id=7, drill=NETWORK, unit="pps", decimals=None, sparkline=False,
            thresholds=thresholds(("yellow", 10), ("red", 1000)),
            description=(
                "Worst-node datagrams/s dropped at socket receive queues across ADNL and QUIC "
                "(SO_RXQ_OVFL). Sustained nonzero means ingress outruns that node's readers. Reads "
                "0 structurally on macOS/local nets where SO_RXQ_OVFL is unavailable — 0 there is "
                "'no signal', not 'no drops'. The tile names the worst node. Aggregates all "
                "ton_scope values; ton-network filters by $scope, so numbers can differ."
            ),
        ),
    ]),
    row("Workload", id=201, panels=[
        plain_stat(
            "Masterchain block rate (of target)", f"({masterchain_rate('1m')}) * {SLOT}",
            id=23, scope="the whole chain", unit="percentunit", decimals=1, w=4,
            thresholds=of_target_bands(),
            description=(
                "Canonical masterchain blocks applied per second over the last minute, evaluated "
                "now. The rate is derived from advance of the highest applied seqno across the "
                "selected jobs; during a mixed-version rollout it uses that head only when every "
                "applied-block reporter exports it, otherwise falling back to the median duplicate "
                "applied-block stream. This chain-level value intentionally ignores Instance and "
                "validator count. It is measured chain state; Slot (s) supplies only configured "
                "target context (target = 1 / slot). Shown as fraction of the configured target "
                "(1/$slot_seconds). Raw blk/s = value ÷ $slot_seconds; absolute rate lives on the "
                "ton-blockchain history row."
            ),
        ),
        plain_stat(
            "Shard block rate / active shard (of target)",
            f"(quantile(0.5, sum by (job, instance) (rate(ton_first_received_total"
            f"{sel(**NODE, workchain='0')}[1m])) / on (job, instance) clamp_min(avg_over_time("
            f"ton_active_shards{SEL}[1m]), 1))) * {SLOT}",
            id=20, scope="the median node", unit="percentunit", decimals=1, w=4,
            thresholds=of_target_bands(),
            description=(
                "Canonical shard blocks applied per second per active shard over the last minute, "
                "evaluated now. Each duplicate node observation is divided by its average "
                "active-shard count over the same minute before the median reconciles reporters, "
                "so a split or merge does not pair a one-minute numerator with only the latest "
                "topology. This chain-level value intentionally ignores Instance and validator "
                "count. It is measured chain state; Slot (s) supplies only configured target "
                "context. Shown as fraction of the configured target (1/$slot_seconds). Raw blk/s "
                "= value ÷ $slot_seconds; absolute rate lives on the ton-blockchain history row."
            ),
        ),
        plain_stat(
            "Active shards", f"max(ton_active_shards{SEL})",
            id=21, scope="the best-informed node", unit="short", w=4,
            thresholds=thresholds(base="blue"),
            description=(
                "Active non-masterchain leaf shards in the latest applied masterchain state. This "
                "is chain-level network topology, not the number of validator groups on one node, "
                "so the value intentionally ignores Instance."
            ),
        ),
        worst_node_stat(
            "Mempool backlog", summed("job, instance", f"ton_mempool_ext_messages{SEL}",
                                      agg="max"),
            id=9, drill=BLOCKCHAIN, unit="short",
            x=6, y=14,  # this tile sits on the second band, between the two 6-wide tiles
            thresholds=thresholds(("yellow", 1000), ("red", 5000)),
            description=(
                "Pending external messages on the busiest node. A fleet sum scales with fleet size "
                "and can hide which node is actually falling behind. Green <1k, yellow >=1k, red "
                ">=5k. Growing = input exceeds chain capacity; see TON Blockchain -> External "
                "messages."
            ),
        ),
        plain_stat(
            "Actor messages/s (per node)",
            f"sum(rate(ton_actor_messages_total{SEL}[{RATE}])) / clamp_min(count("
            f"max by (job, instance) (ton_actor_stats_enabled{SEL} == 1)), 1)",
            id=3, scope="the nodes that export actor stats", unit="ops", decimals=0, w=4,
            thresholds=thresholds(base="blue"),
            description=(
                "Mean actor messages plus bare coroutine resumptions completed per second per "
                "selected node with enabled actor statistics. The value remains comparable when "
                "the selected fleet size changes. Shows No data when no selected node has actor "
                "statistics enabled."
            ),
        ),
        plain_stat(
            "RX/node", f"avg({both_transports('wire_bytes', ('adnl', 'quic'), direction='in')})",
            id=4, scope="all selected nodes", unit="Bps", decimals=None, w=4,
            thresholds=thresholds(),
            description=(
                "Mean UDP payload bytes/s received per selected reporting node, summed locally "
                "across ADNL and QUIC sockets before averaging the fleet."
            ),
        ),
        plain_stat(
            "TX/node", f"avg({both_transports('wire_bytes', ('adnl', 'quic'), direction='out')})",
            id=5, scope="all selected nodes", unit="Bps", decimals=None, w=4,
            thresholds=thresholds(),
            description=(
                "Mean UDP payload bytes/s sent per selected reporting node, summed locally across "
                "ADNL and QUIC sockets before averaging the fleet."
            ),
        ),
        plain_stat(
            "Monitored validators (mc/shard/total)",
            line("mc", validator_count(chain="master")),
            line("shard", validator_count(chain="shard")),
            line("total", validator_count()),
            id=22, scope="all selected nodes", unit="short", sparkline=False,
            thresholds=thresholds(base="blue"),
            description=(
                "Monitored fleet counts, not the protocol-wide validator set: selected targets "
                "currently in at least one masterchain group (mc), in at least one shardchain "
                "group (shard), and all targets exporting validator-group state (total). The "
                "mc/shard counts reflect group membership at this instant and can flap with group "
                "rotation on small nets — that is rotation, not node loss."
            ),
        ),
        plain_stat(
            "Applied external TPS (shard, synced)", synced_applied("1m"),
            id=28, scope="the median synced node", unit="ops", decimals=1,
            x=12,  # skip past the mempool tile the packer already placed on this band
            thresholds=thresholds(base="blue"),
            description=(
                "External messages observed in applied shardchain blocks per second over the last "
                "minute. The median includes only reporters whose absolute masterchain age is "
                "under 120 seconds and shard lag is at most two blocks, limiting replay spikes "
                "from syncing nodes and excluding future-skewed chain clocks. This counter is "
                "still a replicated node observation and includes catch-up replay; it is not an "
                "objective protocol-wide chain counter. Global admission is only context: other "
                "chains and local removal or expiry can absorb a gap. Hardcodes chain=\"shard\"; "
                "the ton-blockchain twin follows $chain and may include master."
            ),
        ),
        worst_node_stat(
            "Oldest pending external",
            summed("job, instance", f"ton_mempool_oldest_ext_message_age_seconds{SEL}",
                   agg="max"),
            id=29, drill=BLOCKCHAIN, unit="s", decimals=0,
            thresholds=thresholds(("yellow", 60), ("red", 300)),
            description=(
                "Age of the oldest external message still waiting in the pool, worst node (max — "
                "every node holds the same broadcast stream). Messages expire after 600 s, so red "
                "(>=300 s) means messages are about to expire unserved: the chain is not keeping "
                "up with input. Yellow >=60 s."
            ),
        ),
    ]),
    row("Chain & reliability", id=202, panels=[
        chain_activity("Masterchain activity / s", "master", masterchain_rate(RATE), id=16,
            description=(
                "Masterchain only, over rolling one-minute windows across the selected jobs; this "
                "chain-wide panel intentionally ignores Instance because collators rotate. Block "
                "rate is derived from advance of the highest applied masterchain seqno; during a "
                "mixed-version rollout it uses that head only when every applied-block reporter "
                "exports it, otherwise falling back to the replica-median stream. Collations are "
                "summed because one rotating collator produces each candidate, and validations are "
                "divided by active masterchain validators so the rate stays comparable when "
                "validator count changes. A persistent collated-ok gap above block rate estimates "
                "discarded candidates."
            ),
        ),
        chain_activity("Shardchain activity / s", "shard", shard_rate(RATE), id=25,
            description=(
                "Shardchain only, across the selected jobs; this chain-wide panel intentionally "
                "ignores Instance because collators rotate. The median reconciles duplicate "
                "observations of the canonical applied-block stream, collations are summed because "
                "one rotating collator produces each candidate, and validations are divided by "
                "active shard validators so the rate stays comparable when the validator count "
                "changes. A persistent collated-ok gap above block rate estimates discarded "
                "candidates."
            ),
        ),
        chain_timeseries(
            "Collation budget used (5m)", line("budget used", collation_budget("5m")),
            scope="every collator in the fleet", unit="percentunit", id=30, h=9,
            thresholds=thresholds(("yellow", 0.75), ("red", 1), style="line+area"),
            description=(
                "Elapsed collation wall time per produced shard block over a rolling five-minute "
                "window, divided by the configured Slot (s) (chain-wide: fleet sum of collation "
                "seconds over fleet sum of ok collations — one collator per block, so this is the "
                "chain truth). This backbone follows Job but intentionally ignores Instance "
                "because collators rotate. Above 100% collation alone overruns the configured slot "
                "and block rate must fall — the 'what takes so long' pointer; drill into TON "
                "Blockchain -> Block production for the phase breakdown. Yellow >=75%, red >=100%. "
                "Excludes wait_externals: time awaiting the external-message queue, including "
                "deliberate slot pacing and queue fetches. It is idle wait rather than measured "
                "collation work; on a fast build it can dominate elapsed time and fake a full "
                "budget. No successful collation in the window renders No data."
            ),
        ),
        fleet_timeseries(
            "Shard production & external issues",
            line("collation errors", error_share("collated", "5m")),
            line("validation errors", error_share("validated", "5m")),
            attributed("admission/storage issues",
                       ratio(rate("ton_mempool_ext_admission_total", "job, instance", over="5m",
                                  outcome="!~accepted|duplicate|reprioritized"),
                             rate("ton_mempool_ext_admission_total", "job, instance", over="5m",
                                  outcome="!duplicate"))),
            unit="percentunit", id=17, thresholds=failure_bands(),
            description=(
                "Shardchain collation and validation error shares across the selected jobs; those "
                "two chain-wide signals intentionally ignore Instance because collators rotate. "
                "External admission/storage issues have no chain label, so that line is the worst "
                "selected node's share and names it; duplicates are excluded as normal broadcast "
                "traffic. A family with no attempts in the window renders No data. Local pool "
                "removals are detailed on TON Blockchain."
            ),
        ),
        agg_timeseries(
            "Transport failure ratios",
            failure_ratio("quic delivery", "ton_quic_message_delivery_failed_total",
                          "ton_quic_message_delivery_seconds_count"),
            failure_ratio("quic roundtrip", "ton_quic_query_roundtrip_failed_total",
                          "ton_quic_query_roundtrip_seconds_count"),
            failure_ratio("adnl roundtrip", "ton_adnl_query_roundtrip_failed_total",
                          "ton_adnl_query_roundtrip_seconds_count"),
            failure_ratio("inbound queries", "ton_adnl_query_failed_total",
                          "ton_adnl_query_duration_seconds_count", tl=r"!~dht\\..*"),
            failure_ratio("rldp2 delivery", "ton_rldp2_message_delivery_failed_total",
                          "ton_rldp2_message_delivery_seconds_count"),
            failure_ratio("rldp2 roundtrip", "ton_rldp2_query_roundtrip_failed_total",
                          "ton_rldp2_query_roundtrip_seconds_count"),
            unit="percentunit", id=31, h=8, legend=LIST_LEGEND, thresholds=failure_bands(),
            description=(
                "Each line is one node's failure share for that transport, collapsed across nodes "
                "by the Node aggregation switch — worst by default, so a single bad node is not "
                "diluted by the fleet, and the hidden ⇒ row names it. Delivery ratios cover "
                "fire-and-forget messages whose confirmation never came; roundtrip ratios cover "
                "queries that errored or timed out. Inbound failures include explicit errors and "
                "abandoned answer promises; DHT is excluded because client-mode nodes "
                "intentionally reject inbound DHT requests. Every series carries a > 0 guard so "
                "flatlined-at-zero series (rldp2 on nets that don't use it, idle transports) "
                "don't clutter the legend — an empty panel means no transport failures at all, and "
                "at median or best the switch hides any transport most nodes never fail on. "
                "Steady small percentages are normal; steps are not. Aggregates all ton_scope "
                "values; ton-network filters by $scope, so numbers can differ."
            ),
        ),
    ]),
    row("Quick attribution", id=203, collapsed=True, panels=[
        agg_timeseries(
            "Actor handler load",
            agg_line(rate("ton_actor_busy_ticks_total", "type, job, instance", per_tick=True),
                     key="type",
                     top=top_total("type", "ton_actor_busy_ticks_total", n=5, per_tick=True)),
            unit="percentunit", id=11, w=24, h=8,
            legend=table_legend("lastNotNull"), fill=0, line_width=1,
            description=(
                "Busiest actor/coroutine types: handler or resumption seconds per second — the "
                "fraction of one core — collapsed across the nodes running that type by the Node "
                "aggregation switch, worst by default, with the hidden ⇒ row naming that node. "
                "Actor and coroutine samples enter when the handler or resumption returns; live "
                "outer-dispatch time remains visible in worker occupancy. Top 5 types are ranked "
                "by total busy time over the visible window, so the series set stays stable while "
                "you scroll. Blocking and descheduling inside a handler count; signal-only work, "
                "gaps and dispatch bookkeeping don't. Values above 100% mean several instances of "
                "the type run concurrently on one node. Queues and tail latencies live on TON "
                "Actors."
            ),
        ),
        agg_timeseries(
            "Top per-node traffic by type, in", *top_traffic("in"),
            unit="ops", id=12, h=8, legend=table_legend("lastNotNull"),
            description=(
                "One node's rate for each inbound TL type, with ADNL and QUIC separate and top 5 "
                "per transport over the visible window; the Node aggregation switch picks which "
                "node, worst by default. This does not grow merely because more validators are "
                "selected. Per-query detail lives on TON Network."
            ),
        ),
        agg_timeseries(
            "Top per-node traffic by type, out", *top_traffic("out"),
            unit="ops", id=13, h=8, legend=table_legend("lastNotNull"),
            description=(
                "One node's rate for each outbound TL type, with messages, queries, and answers "
                "combined and top 5 per transport over the visible window; the Node aggregation "
                "switch picks which node, worst by default."
            ),
        ),
    ]),
]


def build():
    return dashboard("ton-overview", "TON Overview", ["ton", "overview"],
                     VARIABLES, ROWS, refresh="10s", version=1)
