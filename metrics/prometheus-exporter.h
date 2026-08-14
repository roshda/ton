/*
 * Copyright (c) 2026, TON CORE TECHNOLOGIES CO. L.L.C
 *
 * SPDX-License-Identifier: LGPL-2.0-or-later
 */

#pragma once

#include <functional>
#include <optional>
#include <string>
#include <vector>

#include "http/http-server.h"
#include "td/actor/common.h"
#include "td/actor/coro_utils.h"

#include "actor-metrics.h"
#include "collectors.h"

namespace ton {

// A scrape must be answered exactly when the node runs out of spare CPU, which is when a fan-out
// through every collector actor cannot be relied on. So collection is detached from serving: the
// exporter re-renders the whole exposition on its own alarm every RENDER_PERIOD, and a scrape is
// answered from that snapshot without asking anyone. A starved node therefore keeps `up == 1` and
// reports its pressure as a growing snapshot age.
class PrometheusExporter final : public td::actor::Actor {
 public:
  // How often the exposition is re-rendered once listen() has been called, hence the best-case age
  // of what a scraper is served.
  static constexpr double RENDER_PERIOD = 2.0;

  static td::actor::ActorOwn<PrometheusExporter> create(std::string prefix = "ton");

  explicit PrometheusExporter(std::string prefix);

  // Register an actor whose `collect_fn` coroutine fills the shared Context.
  template <std::derived_from<td::actor::Actor> A>
  void add(td::actor::ActorId<A> actor, td::actor::Task<> (A::*collect_fn)(metrics::Context ctx)) {
    stats_.collectors.add(1);
    collectors_.push_back([actor, collect_fn](metrics::Context ctx) -> td::actor::Task<> {
      co_await td::actor::ask(actor, collect_fn, ctx);
      co_return {};
    });
  }

  void listen(td::IPAddress addr);

  td::actor::Task<> collect(metrics::Context ctx) {
    ctx.collect(stats_, "exporter");
    ctx.collect(perf_, "perf");
    ctx.collect(actors_, "actor");
    {
      auto server_ctx = ctx.with_label("server", "exporter");
      co_await td::actor::ask(http_.get(), &http::HttpServer::collect, server_ctx);
    }
    co_return {};
  }

 private:
  using RequestPtr = std::unique_ptr<http::HttpRequest>;
  using PayloadPtr = std::shared_ptr<http::HttpPayload>;

  class HttpCallback : public http::HttpServer::Callback {
   public:
    explicit HttpCallback(td::actor::ActorId<PrometheusExporter> exporter);

    void receive_request(RequestPtr request, PayloadPtr payload, http::ResponsePromise promise) override;

   private:
    td::actor::ActorId<PrometheusExporter> exporter_;
  };
  friend HttpCallback;

  void start_up() override;
  void alarm() override;

  void on_request(RequestPtr request, PayloadPtr payload, http::ResponsePromise promise);

  // Run every registered collector into a single Sink under the top prefix.
  td::actor::Task<metrics::MetricSet> gather();
  // Gather once and publish the rendering as the snapshot every scrape is answered from.
  td::actor::Task<> render();

  // The two samples that only exist at serve time — how stale the snapshot this scraper is getting
  // is, and how many scrapes have been answered from one — plus the exposition's terminator.
  std::string serve_time_tail(double age) const;

  struct Stats {
    metrics::Gauge<td::uint64> collectors;
    metrics::Counter collections;
    metrics::Gauge<td::UTCClock::duration> last_collection_duration;
    metrics::Gauge<td::UTCTime> last_collection_timestamp;

    void collect(metrics::Context ctx) const {
      ctx.collect(collectors, "collectors");
      ctx.collect(collections, "collections");
      ctx.collect(last_collection_duration, "last_collection_duration");
      ctx.collect(last_collection_timestamp, "last_collection_timestamp");
    }
  };

  Stats stats_;

  // TD_PERF_COUNTER sites, read straight from the process-global registry: it already keeps a
  // cumulative {count, duration} pair per site, so there is nothing to mirror. Duration is in rdtsc
  // ticks — machine-specific in absolute terms, but it makes rate(ticks)/rate(ops) a usable
  // average cost per operation.
  struct PerfCounters {
    void collect(metrics::Context ctx) const;
  };
  PerfCounters perf_;
  metrics::ActorMetrics actors_;
  std::vector<std::function<td::actor::Task<>(metrics::Context)>> collectors_;

  struct Snapshot {
    std::string body;
    double rendered_at_unix = 0;
  };
  // The exposition as of the last completed render; empty until the first one lands.
  std::optional<Snapshot> snapshot_;
  td::uint64 scrapes_served_ = 0;
  // True exactly while a gather is in flight, so a wedged collector cannot pile up one render per
  // period behind itself.
  bool rendering_ = false;

  std::string prefix_;
  td::actor::ActorOwn<http::HttpServer> http_ = {};
};

}  // namespace ton
