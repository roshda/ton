/*
 * Copyright (c) 2026, TON CORE TECHNOLOGIES CO. L.L.C
 *
 * SPDX-License-Identifier: LGPL-2.0-or-later
 */

#include "bus.h"
#include "stats.h"

namespace ton::validator::consensus::simplex::stats {

std::unique_ptr<Voted> Voted::create(Vote vote) {
  return std::unique_ptr<Voted>(new Voted(std::move(vote)));
}

consensus::stats::tl::EventRef Voted::to_tl() const {
  return create_tl_object<tl::voted>(vote_.to_tl());
}

std::string Voted::to_string() const {
  return PSTRING() << "Voted{vote=" << vote_ << "}";
}

void Voted::collect_to(MetricCollector& collector) const {
  collector.collect_voted(*this);
}

Voted::Voted(Vote vote) : vote_(std::move(vote)) {
}

std::unique_ptr<CertObserved> CertObserved::create(Vote vote) {
  return std::unique_ptr<CertObserved>(new CertObserved(std::move(vote)));
}

consensus::stats::tl::EventRef CertObserved::to_tl() const {
  return create_tl_object<tl::certObserved>(vote_.to_tl());
}

std::string CertObserved::to_string() const {
  return PSTRING() << "CertObserved{vote=" << vote_ << "}";
}

void CertObserved::collect_to(MetricCollector& collector) const {
  collector.collect_cert_observed(*this);
}

CertObserved::CertObserved(Vote vote) : vote_(std::move(vote)) {
}

bool Flow::is_normal() const {
  if (!(candidate_received && validation_started && validation_finished && notarize_voted && notarize_cert_observed &&
        finalize_voted && finalize_cert_observed && manager_accepted && block_id.has_value())) {
    return false;
  }
  if (is_collator) {
    return collate_started && collate_finished;
  }
  return true;
}

MetricCollector::MetricCollector(metrics::BlockChain chain) : chain_(chain) {
}

void MetricCollector::collect_collate_started(const consensus::stats::CollateStarted& event) {
  if (event.target_slot() < first_non_accepted_slot_) {
    return;
  }
  collate_started_by_slot_[event.target_slot()] = Collation{event.ts(), event.slot_start()};
  last_collate_started_ = CollateStart{event.target_slot(), event.ts()};
  // The handoff, seen from the waiting side: we could not start before the parent was accepted.
  if (last_accepted_ && event.target_slot() == first_non_accepted_slot_) {
    metrics_.observe_slot_gap(chain_, event.ts() - *last_accepted_);
    metrics_.observe_slot_lead(chain_, 0.0);  // started after the accept: no head start
  }
}

void MetricCollector::collect_collate_finished(const consensus::stats::CollateFinished& event) {
  if (event.id().slot < first_non_accepted_slot_) {
    return;
  }
  auto& flow = flows_[event.id()];
  flow.collate_finished = event.ts();

  auto it = collate_started_by_slot_.find(event.target_slot());
  if (it != collate_started_by_slot_.end()) {
    flow.collate_started = it->second.started;
    // How far past its own slot start this collation finished: the moment the slot-anchored stacks
    // draw their work against. A collation launched a slot early usually beats it and observes 0.
    metrics_.observe_collate_finish_offset(chain_, event.ts() - it->second.slot_start);
    collate_started_by_slot_.erase(it);
  }
}

void MetricCollector::collect_candidate_received(const consensus::stats::CandidateReceived& event) {
  if (event.id().slot < first_non_accepted_slot_) {
    return;
  }
  auto& flow = flows_[event.id()];
  flow.candidate_received = event.ts();
  flow.block_id = event.block_id();
  flow.is_collator = event.is_collator();
}

void MetricCollector::collect_validation_started(const consensus::stats::ValidationStarted& event) {
  if (event.id().slot < first_non_accepted_slot_) {
    return;
  }
  flows_[event.id()].validation_started = event.ts();
}

void MetricCollector::collect_validation_finished(const consensus::stats::ValidationFinished& event) {
  if (event.id().slot < first_non_accepted_slot_) {
    return;
  }
  flows_[event.id()].validation_finished = event.ts();
}

void MetricCollector::collect_block_accepted(const consensus::stats::BlockAccepted& event) {
  if (event.id().slot < first_non_accepted_slot_) {
    return;
  }
  auto& accepted = flows_[event.id()];
  accepted.manager_accepted = event.ts();
  fold(accepted);

  last_accepted_ = event.ts();
  first_non_accepted_slot_ = event.id().slot + 1;
  if (last_collate_started_ && last_collate_started_->slot >= first_non_accepted_slot_) {
    metrics_.observe_slot_gap(chain_, 0.0);  // collating ahead of the accept: no dead time
    metrics_.observe_slot_lead(chain_, event.ts() - last_collate_started_->ts);
  }

  while (!flows_.empty()) {
    auto it = flows_.begin();
    if (it->first.slot < first_non_accepted_slot_) {
      flows_.erase(it);
    } else {
      break;
    }
  }

  while (collate_started_by_slot_.begin() != collate_started_by_slot_.end()) {
    auto it = collate_started_by_slot_.begin();
    if (it->first < first_non_accepted_slot_) {
      collate_started_by_slot_.erase(it);
    } else {
      break;
    }
  }
}

void MetricCollector::collect_voted(const Voted& event) {
  std::visit(
      [&]<typename T>(const T& v) {
        if constexpr (std::is_same_v<T, SkipVote>) {
          return;
        } else {
          if (v.id.slot < first_non_accepted_slot_) {
            return;
          }
          auto& flow = flows_[v.id];
          double timestamp = event.ts();
          if constexpr (std::is_same_v<T, NotarizeVote>) {
            flow.notarize_voted = timestamp;
          } else if constexpr (std::is_same_v<T, FinalizeVote>) {
            flow.finalize_voted = timestamp;
          }
        }
      },
      event.vote().vote);
}

void MetricCollector::collect_cert_observed(const CertObserved& event) {
  std::visit(
      [&]<typename T>(const T& v) {
        if constexpr (std::is_same_v<T, SkipVote>) {
          if (v.slot >= first_non_accepted_slot_) {
            metrics_.add_round(chain_, metrics::ConsensusRoundOutcome::skipped);
          }
          return;
        } else {
          if (v.id.slot < first_non_accepted_slot_) {
            return;
          }
          auto& flow = flows_[v.id];
          double timestamp = event.ts();
          if constexpr (std::is_same_v<T, NotarizeVote>) {
            flow.notarize_cert_observed = timestamp;
          } else if constexpr (std::is_same_v<T, FinalizeVote>) {
            flow.finalize_cert_observed = timestamp;
          }
        }
      },
      event.vote().vote);
}

// The marks are listed in metrics::ConsensusStage order: stage i spans marks i and i + 1.
void MetricCollector::fold(const Flow& flow) {
  metrics_.observe_round(
      chain_, {flow.collate_started, flow.collate_finished, flow.candidate_received, flow.validation_started,
               flow.validation_finished, flow.notarize_voted, flow.notarize_cert_observed, flow.finalize_voted,
               flow.finalize_cert_observed, flow.manager_accepted});
  bool is_empty = flow.candidate_received && !flow.block_id;
  metrics_.add_round(chain_,
                     is_empty ? metrics::ConsensusRoundOutcome::empty : metrics::ConsensusRoundOutcome::accepted);
}

}  // namespace ton::validator::consensus::simplex::stats

namespace ton::validator::consensus::simplex {

namespace {

class MetricReporterImpl : public td::actor::SpawnsWith<Bus>, public td::actor::ConnectsTo<Bus> {
 public:
  TON_RUNTIME_DEFINE_EVENT_HANDLER();

  void start_up() override {
    const auto& bus = *owning_bus();
    manager_ = bus.manager;
    collector_.emplace(bus.shard.is_masterchain() ? metrics::BlockChain::master : metrics::BlockChain::shard);
  }

  template <>
  void handle(BusHandle, std::shared_ptr<const StopRequested>) {
    stop();
  }

  template <>
  void handle(BusHandle, std::shared_ptr<const TraceEvent> event) {
    using Base = consensus::stats::CollectibleEvent<consensus::stats::MetricCollector>;
    using Own = consensus::stats::CollectibleEvent<stats::MetricCollector>;
    if (auto* collectible = dynamic_cast<const Base*>(event->event.get())) {
      collectible->collect_to(*collector_);
    } else if (auto* collectible = dynamic_cast<const Own*>(event->event.get())) {
      collectible->collect_to(*collector_);
    }
    alarm_timestamp().relax(td::Timestamp::in(1.0));
  }

  void alarm() override {
    flush();
  }

  void tear_down() override {
    flush();
  }

 private:
  void flush() {
    td::actor::send_closure(manager_, &ManagerFacade::report_consensus_metrics, collector_->take_metrics());
  }

  td::actor::ActorId<ManagerFacade> manager_;
  std::optional<stats::MetricCollector> collector_;
};

}  // namespace

void MetricReporter::register_in(td::actor::Runtime& runtime) {
  runtime.register_actor<MetricReporterImpl>("MetricReporter");
}

}  // namespace ton::validator::consensus::simplex
