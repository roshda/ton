/*
 * Copyright (c) 2026, TON CORE TECHNOLOGIES CO. L.L.C
 *
 * SPDX-License-Identifier: LGPL-2.0-or-later
 */

#include "consensus/simplex/stats.h"
#include "metrics/collectors.h"
#include "td/utils/port/sleep.h"
#include "td/utils/tests.h"

namespace ton::validator::consensus::simplex::stats::test {
namespace {

std::string render(metrics::ConsensusMetrics value) {
  metrics::Sink sink;
  metrics::Context(sink).collect(value, "ton");
  return std::move(sink).build().render();
}

bool has_line(const std::string& output, const std::string& line) {
  return output.find(line + '\n') != std::string::npos;
}

CandidateId candidate_id(td::uint32 slot) {
  return CandidateId{slot, td::Bits256::zero()};
}

CandidateRef empty_candidate(td::uint32 slot) {
  CHECK(slot > 0);
  auto id = candidate_id(slot);
  ParentId parent = candidate_id(slot - 1);
  std::variant<BlockIdExt, BlockCandidate> block{BlockIdExt{}};
  return td::make_ref<Candidate>(id, parent, PeerValidatorId{0}, std::move(block), td::BufferSlice{});
}

CandidateRef full_candidate(td::uint32 slot) {
  auto id = candidate_id(slot);
  ParentId parent = slot == 0 ? std::nullopt : ParentId{candidate_id(slot - 1)};
  BlockCandidate candidate;
  candidate.id = BlockIdExt{};
  std::variant<BlockIdExt, BlockCandidate> block{std::move(candidate)};
  return td::make_ref<Candidate>(id, parent, PeerValidatorId{0}, std::move(block), td::BufferSlice{});
}

void collect_candidate(MetricCollector& collector, const CandidateRef& candidate, bool is_collator = false) {
  auto event = consensus::stats::CandidateReceived::create(candidate, is_collator);
  collector.collect_candidate_received(*event);
}

void collect_finalize(MetricCollector& collector, CandidateId id) {
  auto event = CertObserved::create(FinalizeVote{id});
  collector.collect_cert_observed(*event);
}

void collect_skip(MetricCollector& collector, td::uint32 slot) {
  auto event = CertObserved::create(SkipVote{slot});
  collector.collect_cert_observed(*event);
}

TEST(ConsensusMetricCollector, FinalCertificateCompletesEmptyRoundWithoutBlockAccepted) {
  MetricCollector collector(metrics::BlockChain::shard);
  auto candidate = empty_candidate(7);
  collect_candidate(collector, candidate);
  collect_finalize(collector, candidate->id);
  collect_finalize(collector, candidate->id);  // duplicate certificate

  auto output = render(collector.take_metrics());
  ASSERT_TRUE(has_line(output, "ton_consensus_rounds_total{chain=\"shard\",outcome=\"empty\"} 1.000000"));
  ASSERT_TRUE(has_line(output, "ton_consensus_rounds_total{chain=\"shard\",outcome=\"accepted\"} 0.000000"));
  ASSERT_TRUE(has_line(output, "ton_consensus_stage_seconds_count{chain=\"shard\",stage=\"apply\"} 0.000000"));
}

TEST(ConsensusMetricCollector, ReorderedFinalCertificateAndApplyAreCountedExactlyOnce) {
  MetricCollector collector(metrics::BlockChain::master);
  auto candidate = full_candidate(9);

  collect_finalize(collector, candidate->id);  // certificate can reach this subscriber first
  collect_candidate(collector, candidate);
  auto accepted = consensus::stats::BlockAccepted::create(candidate->id);
  collector.collect_block_accepted(*accepted);
  collector.collect_block_accepted(*accepted);  // duplicate manager notification

  auto output = render(collector.take_metrics());
  ASSERT_TRUE(has_line(output, "ton_consensus_rounds_total{chain=\"master\",outcome=\"accepted\"} 1.000000"));
  ASSERT_TRUE(has_line(output, "ton_consensus_stage_seconds_count{chain=\"master\",stage=\"apply\"} 1.000000"));
}

TEST(ConsensusMetricCollector, ApplyCompletesAcceptedRoundWhenCandidateTraceWasMissed) {
  MetricCollector collector(metrics::BlockChain::master);
  auto id = candidate_id(12);

  collect_finalize(collector, id);
  auto accepted = consensus::stats::BlockAccepted::create(id);
  collector.collect_block_accepted(*accepted);

  auto output = render(collector.take_metrics());
  ASSERT_TRUE(has_line(output, "ton_consensus_rounds_total{chain=\"master\",outcome=\"accepted\"} 1.000000"));
  ASSERT_TRUE(has_line(output, "ton_consensus_stage_seconds_count{chain=\"master\",stage=\"apply\"} 1.000000"));
}

TEST(ConsensusMetricCollector, StagesArrivingAfterFinalityAndFlushAreCountedExactlyOnce) {
  MetricCollector collector(metrics::BlockChain::shard);
  auto candidate = full_candidate(10);
  collect_candidate(collector, candidate);

  auto validation_started = consensus::stats::ValidationStarted::create(candidate->id);
  collector.collect_validation_started(*validation_started);
  collect_finalize(collector, candidate->id);

  // Finality closes the outcome, and the reporter may flush before this node's slower local path
  // finishes. The already-ready stage must not be replayed into the next delta.
  auto first_delta = render(collector.take_metrics());
  ASSERT_TRUE(
      has_line(first_delta, "ton_consensus_stage_seconds_count{chain=\"shard\",stage=\"validate_wait\"} 1.000000"));
  ASSERT_TRUE(has_line(first_delta, "ton_consensus_stage_seconds_count{chain=\"shard\",stage=\"validate\"} 0.000000"));

  auto validation_finished = consensus::stats::ValidationFinished::create(candidate->id);
  collector.collect_validation_finished(*validation_finished);
  auto notarize_vote = Voted::create(NotarizeVote{candidate->id});
  collector.collect_voted(*notarize_vote);
  auto notarize_cert = CertObserved::create(NotarizeVote{candidate->id});
  collector.collect_cert_observed(*notarize_cert);
  auto finalize_vote = Voted::create(FinalizeVote{candidate->id});
  collector.collect_voted(*finalize_vote);
  auto accepted = consensus::stats::BlockAccepted::create(candidate->id);
  collector.collect_block_accepted(*accepted);

  // Duplicate delivery must neither move a first-seen mark nor repeat a stage.
  collector.collect_validation_finished(*validation_finished);
  collector.collect_voted(*notarize_vote);
  collector.collect_cert_observed(*notarize_cert);
  collector.collect_voted(*finalize_vote);
  collector.collect_block_accepted(*accepted);

  auto late_delta = render(collector.take_metrics());
  ASSERT_TRUE(
      has_line(late_delta, "ton_consensus_stage_seconds_count{chain=\"shard\",stage=\"validate_wait\"} 0.000000"));
  for (auto stage : {"validate", "notarize_vote", "notarize_cert", "finalize_vote", "finalize_cert", "apply"}) {
    ASSERT_TRUE(has_line(late_delta, PSTRING() << "ton_consensus_stage_seconds_count{chain=\"shard\",stage=\"" << stage
                                               << "\"} 1.000000"));
  }
}

TEST(ConsensusMetricCollector, SkipCertificatesAreDeduplicatedAndOldDuplicatesStayPruned) {
  MetricCollector collector(metrics::BlockChain::shard);
  for (td::uint32 slot = 0; slot <= 1100; ++slot) {
    collect_skip(collector, slot);
  }
  collect_skip(collector, 0);
  collect_skip(collector, 1100);

  auto output = render(collector.take_metrics());
  ASSERT_TRUE(has_line(output, "ton_consensus_rounds_total{chain=\"shard\",outcome=\"skipped\"} 1101.000000"));
}

TEST(ConsensusMetricCollector, SlowCollationKeepsLaunchSlotAndUsesAssignedSlotZero) {
  MetricCollector collector(metrics::BlockChain::shard);
  auto started = consensus::stats::CollateStarted::create(10, td::Timestamp::now());
  const double assigned_slot_start = started->monotonic_ts() + 0.5;
  collector.collect_collate_started(*started);

  // Slot 10 completes while the same collation future is still running. The finish event below
  // assigns that future to slot 11 and must retroactively close the 10 -> 11 handoff.
  auto empty = empty_candidate(10);
  collect_candidate(collector, empty);
  collect_finalize(collector, empty->id);

  auto id = candidate_id(11);
  auto finished = consensus::stats::CollateFinished::create(10, td::Timestamp::at(assigned_slot_start), id,
                                                            started->monotonic_ts() + 0.25);
  collector.collect_collate_finished(*finished);
  auto candidate = full_candidate(11);
  collect_candidate(collector, candidate);
  collect_finalize(collector, candidate->id);

  auto output = render(collector.take_metrics());
  ASSERT_TRUE(has_line(output,
                       "ton_consensus_collator_slot_mark_seconds_sum{chain=\"shard\",mark=\"collate_start\","
                       "side=\"before\"} 0.500000"));
  ASSERT_TRUE(has_line(output,
                       "ton_consensus_collator_slot_mark_seconds_sum{chain=\"shard\",mark=\"collate_finish\","
                       "side=\"before\"} 0.250000"));
  ASSERT_TRUE(has_line(output,
                       "ton_consensus_collator_slot_mark_seconds_count{chain=\"shard\",mark=\"collate_finish\","
                       "side=\"after\"} 1.000000"));
  ASSERT_TRUE(has_line(output, "ton_consensus_slot_gap_seconds_count{chain=\"shard\"} 1.000000"));
  ASSERT_TRUE(has_line(output, "ton_consensus_slot_lead_seconds_count{chain=\"shard\"} 1.000000"));
}

TEST(ConsensusMetricCollector, SameSlotRestartUsesLatestLaunchAndPreservesWireSlot) {
  MetricCollector collector(metrics::BlockChain::shard);
  auto abandoned = consensus::stats::CollateStarted::create(30, td::Timestamp::now());
  ASSERT_EQ(abandoned->to_string(), "CollateStarted{target_slot=30}");
  collector.collect_collate_started(*abandoned);
  td::usleep_for(10'000);

  auto restarted = consensus::stats::CollateStarted::create(30, td::Timestamp::now());
  collector.collect_collate_started(*restarted);

  auto id = candidate_id(31);
  auto finished = consensus::stats::CollateFinished::create(30, td::Timestamp::at(restarted->monotonic_ts() + 0.5), id,
                                                            restarted->monotonic_ts() + 0.1);

  // Launch-slot tracking is private telemetry. The existing trace field must retain its legacy
  // meaning: the slot to which the candidate was assigned, not the earlier launch slot.
  auto wire_event = finished->to_tl();
  auto* wire_finished = static_cast<consensus::stats::tl::collateFinished*>(wire_event.get());
  ASSERT_EQ(wire_finished->target_slot_, 31);
  ASSERT_EQ(finished->to_string(), PSTRING() << "CollateFinished{target_slot=31, id=" << id << "}");

  collector.collect_collate_finished(*finished);
  auto candidate = full_candidate(31);
  collect_candidate(collector, candidate);
  collect_finalize(collector, candidate->id);

  auto output = render(collector.take_metrics());
  ASSERT_TRUE(has_line(output, "ton_consensus_stage_seconds_sum{chain=\"shard\",stage=\"collate\"} 0.100000"));
}

TEST(ConsensusMetricCollector, NeverFinishingCollationStillExposesCarriedSlotHandoff) {
  MetricCollector collector(metrics::BlockChain::shard);
  auto started = consensus::stats::CollateStarted::create(20, td::Timestamp::now());
  collector.collect_collate_started(*started);

  auto slot_20 = empty_candidate(20);
  auto timeout_20 = consensus::stats::CollatedEmpty::create(20, slot_20->id);
  collector.collect_collated_empty(*timeout_20);
  collect_candidate(collector, slot_20);
  collect_finalize(collector, slot_20->id);

  // The future times out again in slot 21 and never emits CollateFinished. The timeout itself must
  // associate the original start with slot 21 so the 20 -> 21 handoff is not lost.
  auto slot_21 = empty_candidate(21);
  auto timeout_21 = consensus::stats::CollatedEmpty::create(20, slot_21->id);
  ASSERT_EQ(timeout_21->to_string(), PSTRING() << "CollatedEmpty{id=" << slot_21->id << "}");
  collector.collect_collated_empty(*timeout_21);

  auto output = render(collector.take_metrics());
  ASSERT_TRUE(has_line(output, "ton_consensus_slot_gap_seconds_count{chain=\"shard\"} 1.000000"));
  ASSERT_TRUE(has_line(output, "ton_consensus_slot_lead_seconds_count{chain=\"shard\"} 1.000000"));
}

TEST(ConsensusMetricCollector, HandoffPairsOnlyConsecutiveSlots) {
  MetricCollector collector(metrics::BlockChain::master);
  auto start_11 = consensus::stats::CollateStarted::create(11, td::Timestamp::now());
  auto start_12 = consensus::stats::CollateStarted::create(12, td::Timestamp::now());
  collector.collect_collate_started(*start_11);
  collector.collect_collate_started(*start_12);

  auto candidate = full_candidate(10);
  collect_candidate(collector, candidate);
  collect_finalize(collector, candidate->id);

  // A full block's handoff boundary is local manager apply, not the earlier final certificate;
  // otherwise slow storage/fsync disappears from the gap.
  auto before_apply = render(collector.take_metrics());
  ASSERT_TRUE(has_line(before_apply, "ton_consensus_slot_lead_seconds_count{chain=\"master\"} 0.000000"));
  ASSERT_TRUE(has_line(before_apply, "ton_consensus_slot_gap_seconds_count{chain=\"master\"} 0.000000"));

  auto accepted = consensus::stats::BlockAccepted::create(candidate->id);
  collector.collect_block_accepted(*accepted);

  auto output = render(collector.take_metrics());
  ASSERT_TRUE(has_line(output, "ton_consensus_slot_lead_seconds_count{chain=\"master\"} 1.000000"));
  ASSERT_TRUE(has_line(output, "ton_consensus_slot_gap_seconds_count{chain=\"master\"} 1.000000"));
}

}  // namespace
}  // namespace ton::validator::consensus::simplex::stats::test
