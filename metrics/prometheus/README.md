# TON Prometheus rules

Recording and alerting rules for the metrics in `metrics/METRICS.md`, shipped next to the
dashboards that read the same signals.

```
rules/ton-recording.yml       25 rules — one definition shared by the panels and the alerts
rules/ton-triage-alerts.yml   13 rules — GENERATED from the dashboards' triage registry
rules/ton-alerts.yml          16 rules in 6 groups — everything the registry does not define
rules/ton-deployment.yml       1 rule  — DEPLOYMENT-OWNED constants (ton:slot_seconds)
generate_rules.py             writes ton-triage-alerts.yml; --check fails on drift
tests/ton-alerts.test.yml     promtool unit tests for the semantics that are easy to get wrong
```

## Wiring

```yaml
# prometheus.yml
rule_files:
  - /path/to/ton/metrics/prometheus/rules/*.yml
```

`ton-recording.yml`, `ton-triage-alerts.yml` and `ton-alerts.yml` are canonical: the same bytes load
on the local demo stack and on every fleet Prometheus, because a Prometheus rule file names no
datasource. `ton-deployment.yml` is the one file a deployment edits — see *Deployment constants*
below.

Reload with `SIGHUP` (or `POST /-/reload` if the server was started with `--web.enable-lifecycle`),
then confirm every group loaded and evaluates cleanly:

```sh
curl -s localhost:9090/api/v1/rules | jq -r '
  .data.groups[] | "\(.name) rules=\(.rules|length) eval=\(.evaluationTime)s errors=\(
    [.rules[] | select(.lastError)] | length)"'
```

## Gates

```sh
python3 metrics/prometheus/generate_rules.py --check
promtool check rules metrics/prometheus/rules/*.yml
promtool test rules metrics/prometheus/tests/ton-alerts.test.yml
```

All three belong beside the `jq` datasource-UID checks in `metrics/grafana/README.md` and the
`python3 -m metrics.grafana.dashgen.build check` drift gate.

The unit tests cover the reasoning, not the rule count: the min-over-fleet stall reading (one
lagging node must not page the chain), the exporter-staleness → `up == 0` handoff, sustained-
versus-blip TTL expiry, the `for:` clause that makes a point-sample gauge alertable, growth instead
of level, absence as a signal, the two kernel-overflow transports summed into one node reading, and
the `ton:slot_seconds` join. Both alert files load, because several of those semantics span a
generated rule and a hand-written one.

## Group interval

Every group declares `interval: 15s`. This is deliberately slower than the local demo stack's 5 s
scrape: rules evaluated as fast as they are scraped buy nothing (a 1 m window still has 12 samples
at 5 s) while costing a full re-evaluation of every rule three times more often — and the actor
group is the expensive one, since it joins per-target tick calibration onto every series.

Raise it to `30s` on a fleet that scrapes at 15 s or slower, and check the numbers hold: **every
window in these rules must stay at or above 4 × the slowest scrape interval**. `[1m]` is the
tightest window here, so 15 s is the slowest scrape it supports. Past that, widen the `:1m` rules
to `:2m` rather than leaving `rate()` with three samples.

Alert `for:` clauses are written in the same currency — the shortest is `1m`, four evaluations at
15 s.

## Deployment constants

Alert expressions cannot read the dashboards' **Slot (s)** textbox, so the constant it holds is
recorded instead:

```yaml
- record: ton:slot_seconds
  expr: vector(0.4)
```

Set it from the chain configuration of the network this Prometheus scrapes; `0.4` matches the
dashgen default. Consumers join it with `on () group_left ()`, which requires exactly one
unlabelled series — a single `vector(N)`. If the file is not loaded the two slot-relative alerts
simply never fire; nothing else depends on it.

## Generated from the triage registry

Thirteen of the alerts are not written here at all. They are **generated** from the same conditions
registry the dashboards' Triage strip computes inline — `TRIAGE_CONDITIONS` in
`metrics/grafana/dashgen/ton_overview.py`, one `condition()` per failure mode carrying its red
expression, its warn expression, its `for_s`, its severity and the alert name:

```
TRIAGE_CONDITIONS ─┬─ inline in the panels  (Condition.red, with $job/$instance/${slot_seconds:raw})
                   └─ generate_rules.py ──▶ rules/ton-triage-alerts.yml  (Condition.rule_expr)
```

```sh
python3 metrics/prometheus/generate_rules.py           # rewrite the file
python3 metrics/prometheus/generate_rules.py --check    # CI: fail if it has drifted
```

A threshold therefore exists once. Move `> 30` to `> 45` in the registry and the scorecard cell,
the breach band, the inline firing table and the page all move with it; the `--check` gate fails
until the file is regenerated.

**Why two renderings and not one string.** A panel may read dashboard variables and a rule may not
— Prometheus has no such substitution — so `Condition.rule_expr`
(`metrics/grafana/dashgen/lib/conventions.py`) rewrites the panel form mechanically. It never
restates the metric or the number:

| Panel form | Rule form | Why |
|---|---|---|
| `{job=~"$job",instance=~"$instance"}` | *(dropped)* | a rule sees everything scraped; the alert's own labels say where |
| `sum(...)`, `quantile(0.5, ...)` | `sum by (job) (...)`, `quantile by (job) (0.5, ...)` | one job is one chain: a Prometheus scraping two must alert on each, not on their mixture |
| `and on ()` | `and on (job)` / `on (job, instance)` | follows that grouping |
| `[$__rate_interval]` | `[1m]` | ≥ 4 samples at the 15 s group interval |
| `< bool (0.5 / ${slot_seconds:raw})` | `< on () group_left () (0.5 / ton:slot_seconds)` | the recorded constant is a one-series vector, and `0.5 * on () group_left () ton:slot_seconds` does not parse — the whole threshold has to move to the right of the operator |
| `X > bool 120` | `X > 120` | `bool` yields 0 **or** 1, so an alert on it fires always; the filtering form also leaves the measurement in `{{ $value }}` |

The rewrite refuses to emit an expression that still contains a `$`, so a new variable in a
condition fails the generator instead of shipping an unparseable rule. It also refuses to emit an
alert name that `ton-alerts.yml` still defines: a condition belongs to the registry or to the hand
file, never to both.

The generated annotations are derived, not written: the summary names the node (`{{ $labels.instance
}}`) or the chain (`{{ $labels.job }}`), the condition's own label and its threshold read back out
of the expression, and the description adds the scope reading and points at the Triage row. Only
the red tier pages — the warn tier of a condition colours the dashboard yellow and is deliberately
not a second alert.

What is generated, and what each one means (thresholds, `for:` and severity: read the registry, or
the file it writes):

| Alert | Scope | Condition |
|---|---|---|
| `TonTargetDown` | node | the target answers no scrapes |
| `TonExporterCollectionStale` | node | it answers, but its collection loop stopped advancing |
| `TonMasterchainStale` | node | this node's masterchain view is old, or it has no age sample at all |
| `TonShardClientLagging` | node | its shard client trails the masterchain seqno |
| `TonCpuWorkersSaturated` | node | cpu-worker scheduler occupancy |
| `TonIoWorkerSaturated` | node | io-worker scheduler occupancy (one thread, cannot be widened) |
| `TonWorkerWedged` | node | one dispatch has not returned |
| `TonKernelRxOverflowSevere` | node | `SO_RXQ_OVFL` drops, quic and adnl summed |
| `TonMempoolOldestNearTTL` | node | the oldest pending external is aging out |
| `TonMasterchainBlockRateCritical` | chain | block rate against `1 / ton:slot_seconds` |
| `TonMasterchainStalled` | chain | even the freshest node in the job sees no new block |
| `TonShardDiscardRatioHigh` | chain | collated shard candidates that never became blocks |
| `TonCollationBudgetOverrun` | chain | collation seconds per shard block against the slot |

Adopting the registry moved the paging surface where the two had drifted, and the registry wins:
`TonKernelRxOverflowSevere` and `TonCollationBudgetOverrun` are `warning` rather than `critical`,
`TonMempoolOldestNearTTL` fires at the TTL rather than at half of it, the saturation alerts fire on
occupancy alone (the run-queue conjunction is gone with the lower-bound gauge it read), and
`TonMasterchainStale` is new — the per-node arm of a stall, next to the chain-wide
`TonMasterchainStalled`. Three warning tiers stopped paging because they were the warn tier of a
condition whose red tier is the alert: `TonWorkerSlowDispatch`, `TonKernelRxOverflow` and
`TonMasterchainBlockRateLow`. They still colour the Triage strip yellow. Reinstating any of them is
one optional `warn_alertname=` on the condition plus a second `rule()` in the generator — not a
copy of the number.

## Thresholds — the hand-written rules

The registry-covered numbers are **not** repeated here; the registry is their only copy. What
remains below are the alerts in `ton-alerts.yml`, whose thresholds do live in two places (panel
colour in dashgen, alert threshold in YAML) and are kept in sync against this table: change it
here first, then the dashgen board and the rule.

| Condition | Panel yellow / red | Alert | Fires at | for |
|---|---|---|---|---|
| Masterchain age | 30 / 120 s | `TonNodeBehindChain` | node > 120 s while `min` ≤ 30 s | 5m |
| Validator groups | (none — absence) | `TonValidatorGroupsLost` (info) | held in 2 h, absent 10 m | — |
| Scrape completeness | (none) | `TonScrapeGaps` | < 90 % of 15 m, still up | — |
| Nodes without actor stats | red ≥ 1 | `TonActorStatsMissing` (info) | ≥ 1 per job | 30m |
| Alive actors | (none) | `TonActorClassLeak` (info) | `deriv[1h]` > 0.1 /s | 2h |
| QUIC query fail ratio | 1 % / 5 % | `TonQuicQueryFailRatioHigh` | > 5 % | 10m |
| QUIC packet loss | 1 % / 5 % | `TonQuicPacketLossHigh` | > 5 % | 10m |
| Message delivery failures | 1 % / 5 % | `TonMessageDeliveryFailing` | > 5 % | 10m |
| RLDP2 transfer failures | 1 % / 5 % | `TonRldp2TransferFailures` | > 5 % | 10m |
| QUIC stream credit | (none) | `TonQuicStreamCreditExhausted` | any drop | 5m |
| Mempool backlog | 1000 / 5000 | `TonMempoolBacklogGrowing` | > 1000 **and** 15 m trend > 5000 in 30 min | 10m |
| Mempool TTL expiry | (none) | `TonMempoolExpiringMessages` | > 0.05 /s | 15m |
| Mempool pressure evictions | (none) | `TonMempoolPressureEvictions` (info) | > 0 | 15m |
| Mean fsync | (none) | `TonFsyncSlow` | > 50 ms | 10m |
| | | `TonFsyncVerySlow` (crit) | > 250 ms | 10m |
| fsync load | (none) | `TonFsyncLoadHigh` (info) | > 0.5 s/s | 15m |

Unlisted panel thresholds are deliberately not alerts. The actor queue-wait and executor-drain
maxima (0.1 / 1 s) are two-bucket retained maxima that expire in cliffs, so a threshold on them
alerts on history; the run-queue gauge is a documented lower bound (the shared MPMC and io queues
expose no size), which is why the CPU-saturation condition reads occupancy alone.

Alerts carry `summary` and `description` annotations, both templated with the labels that name
where the problem is. There is no `runbook_url`: `metrics/METRICS.md` has no explicit anchors, and
renderer-derived heading anchors break the moment a heading is reworded — the descriptions quote
the relevant METRICS.md caveat inline instead.

## Recorded names, and how they map onto the panels

Panels are **not** repointed at these series yet; that is a separate step. What the rules guarantee
today is that the inner shape is the same expression the dashboards already draw, so repointing is
a substitution and not a rewrite.

Two systematic differences, and they are the whole mapping:

1. **No dashboard variables.** A panel expression carries `{job=~"$job",instance=~"$instance"}`
   (and on ton-network `ton_scope=~"$scope"`, `trust=~"$trust"`). Rules cannot; they compute over
   everything scraped and keep the identifying labels so a consumer filters afterwards.
2. **Chain rules aggregate `by (job)`, not fleet-wide.** A panel collapses the *selected* jobs,
   which the operator is told to keep to one blockchain. A rule has no selection, so one job is
   taken to be one chain: `max by (job)`, `quantile by (job)`. This is also what gives every chain
   alert a `job` label naming the chain, and matches the spec's own `min by (job)` stall reading.

| Recorded series | Labels | Panel it mirrors (dashgen) |
|---|---|---|
| `ton:actor_worker_busy_seconds:rate1m` | job, instance, worker | numerator of `conventions.worker_occupancy` |
| `ton:actor_worker_occupancy:ratio1m` | job, instance, worker | `worker_occupancy(kind)`, `ton_actors.occupancy_by_kind` |
| `ton:actor_type_busy_seconds:rate1m` | job, instance, type | inner of "Actor handler load" |
| `ton:actor_type_messages:rate1m` | job, instance, type | inner of "Actor messages/s" |
| `ton:actor_max_message_seconds:recent` | job, instance, type | inner of "Max single message" |
| `ton:actor_max_execute_seconds:recent` | job, instance, type | inner of "Max executor drain" |
| `ton:actor_max_queue_seconds:recent` | job, instance, type | inner of "Max queue delay" |
| `ton:perf_op_seconds:rate1m` | job, instance, op | inner of "Perf elapsed load" |
| `ton:perf_ops:rate1m` | job, instance, op | inner of "Perf ops/s" |
| `ton:fd_sync_load:5m` | job, instance | `fd_sync` slice of the curated storage-perf panel |
| `ton:fd_sync_seconds_per_op:5m` | job, instance | `fd_sync` slice of "Perf time/op" |
| `ton:masterchain_block_rate:1m` | job | `masterchain_rate("1m")` (4 copies across two boards) |
| `ton:shard_block_rate:1m` | job | `shard_rate("1m")` |
| `ton:shard_block_rate_per_shard:1m` | job | "Shard block rate / active shard" |
| `ton:node_fresh` | job, instance | the `abs(age) < 120` guard (masterchain arm) |
| `ton:node_synced` | job, instance | that guard plus shard-client lag ≤ 2 (shardchain arm) |
| `ton:applied_ext_tps:1m` | job, chain | `synced_applied("1m")` |
| `ton:shard_collation_seconds_per_block:1m` | job | `collation_budget()` numerator, slot-free |
| `ton:shard_discard_ratio:10m` | job | `discarded_share("10m")` |
| `ton:wire_rx_overflow_packets:rate5m` | job, instance, transport | `ton_network.rx_overflow`, `ton_overview.both_transports` |
| `ton:app_bytes:rate5m` | job, transport, kind, direction, tl | METRICS.md's cross-transport union |
| `ton:quic_query_roundtrip_bucket:rate5m` | job, instance, le | inner of the QUIC RTT p95 tiles and panels |
| `ton:quic_query_fail_ratio:5m` | job, instance | "QUIC query failures" ratio |
| `ton:msg_delivery_fail_ratio:5m` | job, instance, transport | "Message delivery failures" ratio |
| `ton:mempool_removed:rate5m` | job, instance, reason | "Local mempool evictions /s" |

Per-rule notes where a rule is more than a copy:

- `ton:node_synced` is deliberately split from `ton:node_fresh`, because the panels apply two
  different filters: the masterchain arm of the applied-external median takes only freshness, the
  shardchain arm additionally requires shard-client lag ≤ 2. One conjunction cannot serve both.
- `ton:shard_collation_seconds_per_block:1m` stops before the slot division so the same series
  feeds a panel that divides by `$slot_seconds` and an alert that divides by `ton:slot_seconds`.
- `ton:app_bytes:rate5m` adds `job` to METRICS.md's `by (transport, kind, direction, tl)` — without
  it, one Prometheus scraping two fleets sums them — and deliberately does not add `instance`: `tl`
  is an open axis, and this rule exists for composition panels, not per-node attribution.
- `ton:quic_query_roundtrip_bucket:rate5m` keeps `le` and drops `tl` and `trust`, so both the
  per-node and the fleet p95 derive from it (sum the bucket rates again, then
  `histogram_quantile`). A p95 of per-node p95s is not a p95. Per-`tl` quantiles still need the raw
  buckets.
- The `label_replace(...) or label_replace(...)` unions are not stylistic: after `rate()` the ADNL
  and RLDP2 label sets are identical, so a bare `or` over the raw families fails the whole query
  with `vector cannot contain metrics with the same labelset`. Each `rate()` must be tagged before
  the union.
- Fixed `[1m]` / `[5m]` windows replace Grafana's `$__rate_interval`. A panel that repoints loses
  window auto-adaptation, which is why the tail and zoom-fidelity panels should keep their raw
  expressions.

## Triage: computed inline, not recorded

The ton-overview **Triage** row does **not** depend on any recording rule. Every triage panel —
node severity, the breach and severity timelines, the scorecard, the verdict tiles and the firing
table — computes its condition inline in the dashboard, over the base `ton_*` metrics plus the
`$slot_seconds` / `$job` / `$instance` dashboard variables. There is a single conditions registry in
the dashgen DSL (`metrics/grafana/dashgen/ton_overview.py`, `TRIAGE_CONDITIONS`): one inline red (and
optional warn) bool per condition, from which `lib.node_severity` builds the composite and every
panel is derived. This makes the strip **portable** — it populates on any Prometheus with the base
metrics, devnet included, with no rule deployment — and lets a threshold change re-evaluate across
history rather than freezing past values in a recorded series.

The old `ton.rec.triage` recording group (the `ton:sig_*` breach signals, `ton:node:severity`,
`ton:chain:mc_age_floor`) is therefore removed. The same registry is where the paging rules in
`ton-triage-alerts.yml` come from (*Generated from the triage registry* above), so the strip and
the pager cannot disagree by construction; `ton-alerts.yml` carries the alerts the registry does
not define. The inline firing table still shows only the **triage** condition set, not every alert
— a chain that is stalled has a red band and a page, but a slow fsync only has a page.

## Why Prometheus rule files and not Grafana-managed alerts

1. Grafana alert-rule provisioning requires a concrete `datasourceUid` per query, and this repo's
   own dashboard validation (`metrics/grafana/README.md`) deliberately rejects hard-coded
   Prometheus UIDs. A rule file names no datasource, so one copy works everywhere.
2. Recording rules only exist in Prometheus, and the point of the layer is one definition feeding
   both panels and alerts.
3. Evaluation stays next to the data: the fleet keeps alerting while Grafana is down, and alert
   state survives a Grafana database reset.
4. `promtool check rules` and `promtool test rules` are real CI gates. Grafana-managed rules have
   no equivalent.
5. Grafana still shows all of it read-only through the datasource's rules API, and every dashboard
   paints firing alerts onto its own panels from the `ALERTS` annotation query that
   `dashgen/lib/core.py` gives all four boards (`ALERTS{alertstate="firing", job=~"$job"}` —
   scoped by `$job` only, because chain-level alerts carry no `instance` label).

What stays deployment-side: Alertmanager routing, contact points and silences, plus
`ton-deployment.yml`.

## Metric gaps no expression can close

- **fsync tail latency.** There is no `fd_sync` histogram, only `ton_perf_op_ticks_total` /
  `ton_perf_ops_total`, so `TonFsyncSlow` is a mean and includes descheduling. A p99 needs an
  exporter-side histogram or slow-op counter.
- **ADNL local-id drops.** The inbound rate limiter, keyring decrypt failures and the per-IP peer
  cap increment no Prometheus counter, so the hole between `inbound_packets` and `decrypt_packets`
  is unalertable.
- **QUIC close reasons.** A closed connection is only a decrement of `connections_current`, so a
  mass-disconnect incident has no direct signal.
- **No internal scrape deadline.** `TonExporterCollectionStale` catches a wedged gather only
  because the timestamp stops advancing; an exporter-side gather timeout would turn hangs into
  visible HTTP 500s and let `TonTargetDown` catch them immediately.
