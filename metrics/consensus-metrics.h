/*
 * Copyright (c) 2026, TON CORE TECHNOLOGIES CO. L.L.C
 *
 * SPDX-License-Identifier: LGPL-2.0-or-later
 */

#pragma once

#include <algorithm>
#include <array>
#include <optional>

#include "block-processing-metrics.h"
#include "collectors.h"

namespace ton::metrics {

// One stage per interval between two consecutive round marks (see ConsensusRoundMarks): the
// order here *is* the mark order, so stage i measures marks[i+1] - marks[i].
#define CONSENSUS_STAGE_LIST(F) \
  F(collate)                    \
  F(publish)                    \
  F(validate_wait)              \
  F(validate)                   \
  F(notarize_vote)              \
  F(notarize_cert)              \
  F(finalize_vote)              \
  F(finalize_cert)              \
  F(apply)
TON_METRIC_DEFINE_LABEL(ConsensusStage, "stage", CONSENSUS_STAGE_LIST)
#undef CONSENSUS_STAGE_LIST

// How a slot ended: a candidate carrying a block was accepted, an empty candidate was accepted,
// or the network certified a skip.
#define CONSENSUS_ROUND_OUTCOME_LIST(F) \
  F(accepted)                           \
  F(empty)                              \
  F(skipped)
TON_METRIC_DEFINE_LABEL(ConsensusRoundOutcome, "outcome", CONSENSUS_ROUND_OUTCOME_LIST)
#undef CONSENSUS_ROUND_OUTCOME_LIST

// collate started/finished, candidate received, validation started/finished, notarize voted,
// notarize cert observed, finalize voted, finalize cert observed, manager accepted. A mark this
// node never saw stays empty, and both stages touching it are simply not observed.
using ConsensusRoundMarks = std::array<std::optional<double>, LabelDomainOf<ConsensusStage>::size + 1>;

// The marks are wall-clock readings (td::Clocks::system), so an NTP step lands in whichever stage
// spans it. An hour is far past the top duration bucket and far past any real stage, so clamping
// there keeps a stepped clock out of the histogram sums without touching a single honest sample.
inline constexpr double kMaxConsensusSeconds = 3600.0;

// Per-round timings, folded at events consensus already fires. A validator group accumulates a
// delta and hands it to the validator manager, which owns the process-lifetime total: groups are
// created and destroyed constantly, counters must not restart with them.
class ConsensusMetrics {
 public:
  void observe_round(BlockChain chain, const ConsensusRoundMarks &marks) {
    for (size_t stage = 0; stage + 1 < marks.size(); ++stage) {
      if (marks[stage] && marks[stage + 1]) {
        observe_stage(chain, static_cast<ConsensusStage>(stage), *marks[stage + 1] - *marks[stage]);
      }
    }
  }

  // A node can learn of a certificate before it votes itself, so a stage can legitimately run
  // backwards; that is zero waiting, not a negative one.
  void observe_stage(BlockChain chain, ConsensusStage stage, double seconds) {
    stage_.at(chain, stage).observe(std::clamp(seconds, 0.0, kMaxConsensusSeconds));
  }

  // The two sides of one handoff: dead time after the accept, head start before it. Every handoff
  // observes both, and exactly one of them is zero.
  void observe_slot_gap(BlockChain chain, double seconds) {
    slot_gap_.at(chain).observe(std::clamp(seconds, 0.0, kMaxConsensusSeconds));
  }

  void observe_slot_lead(BlockChain chain, double seconds) {
    slot_lead_.at(chain).observe(std::clamp(seconds, 0.0, kMaxConsensusSeconds));
  }

  // Where the finished collation actually lands against its own slot start. A collation launched
  // a slot early can finish before that start; that is zero work past it, not a negative offset.
  void observe_collate_finish_offset(BlockChain chain, double seconds) {
    collate_finish_offset_.at(chain).observe(std::clamp(seconds, 0.0, kMaxConsensusSeconds));
  }

  void add_round(BlockChain chain, ConsensusRoundOutcome outcome) {
    rounds_.at(chain, outcome).inc();
  }

  ConsensusMetrics &operator+=(const ConsensusMetrics &other) {
    stage_ += other.stage_;
    slot_gap_ += other.slot_gap_;
    slot_lead_ += other.slot_lead_;
    collate_finish_offset_ += other.collate_finish_offset_;
    rounds_ += other.rounds_;
    return *this;
  }

  void collect(Context ctx) const {
    auto consensus = ctx.with_name("consensus");
    consensus.collect(stage_, "stage_seconds");
    consensus.collect(slot_gap_, "slot_gap_seconds");
    consensus.collect(slot_lead_, "slot_lead_seconds");
    consensus.collect(collate_finish_offset_, "collate_finish_offset_seconds");
    consensus.collect(rounds_, "rounds");
  }

 private:
  Labeled<Histogram<kDurationBuckets>, BlockChain, ConsensusStage> stage_;
  Labeled<Histogram<kDurationBuckets>, BlockChain> slot_gap_;
  Labeled<Histogram<kDurationBuckets>, BlockChain> slot_lead_;
  Labeled<Histogram<kDurationBuckets>, BlockChain> collate_finish_offset_;
  Labeled<Counter, BlockChain, ConsensusRoundOutcome> rounds_;
};

}  // namespace ton::metrics
