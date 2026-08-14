/*
 * Copyright (c) 2026, TON CORE TECHNOLOGIES CO. L.L.C
 *
 * SPDX-License-Identifier: LGPL-2.0-or-later
 */

#include <chrono>

#include "td/actor/coro_utils.h"
#include "td/utils/ThreadSafeCounter.h"
#include "td/utils/Time.h"
#include "td/utils/port/Clocks.h"

#include "prometheus-exporter.h"

namespace ton {

td::actor::ActorOwn<PrometheusExporter> PrometheusExporter::create(std::string prefix) {
  return td::actor::create_actor<PrometheusExporter>(PSTRING() << "PROM@" << prefix, std::move(prefix));
}

PrometheusExporter::PrometheusExporter(std::string prefix) : prefix_(std::move(prefix)) {
}

PrometheusExporter::HttpCallback::HttpCallback(td::actor::ActorId<PrometheusExporter> exporter)
    : exporter_(std::move(exporter)) {
}

void PrometheusExporter::HttpCallback::receive_request(RequestPtr request, PayloadPtr payload,
                                                       http::ResponsePromise promise) {
  td::actor::send_closure(exporter_, &PrometheusExporter::on_request, std::move(request), std::move(payload),
                          std::move(promise));
}

void PrometheusExporter::listen(td::IPAddress addr) {
  CHECK(http_.empty());
  auto callback = std::make_unique<HttpCallback>(actor_id(this));
  http_ = td::actor::create_actor<http::HttpServer>(PSTRING() << "HTTP@" << addr, addr, std::move(callback));
  // Rendering starts here, not in start_up(): a gather fans out over every peer pair, connection and
  // overlay, and an exporter that was never told to listen has nobody to render for.
  alarm_timestamp() = td::Timestamp::now();
}

void PrometheusExporter::start_up() {
  add(actor_id(this), &PrometheusExporter::collect);
}

void PrometheusExporter::alarm() {
  alarm_timestamp() = td::Timestamp::in(RENDER_PERIOD);
  if (rendering_) {
    return;  // the previous gather is still running; its delay is what the age gauge reports
  }
  rendering_ = true;
  render().start().detach("prometheus render");
}

td::actor::Task<metrics::MetricSet> PrometheusExporter::gather() {
  metrics::Sink sink;
  auto root = metrics::Context{sink}.with_name(prefix_);  // every metric gets the top prefix (e.g. ton_)
  auto collectors = collectors_;  // add() may run and reallocate collectors_ across a suspension
  for (auto &collector : collectors) {
    co_await collector(root);
  }
  co_return std::move(sink).build();
}

// The registry names each site's pair "<site>.count" / "<site>.duration"; split that back into an
// `op` label so one site is one series per family.
static void emit_perf_family(metrics::Context ctx, td::Slice field) {
  ctx.open_family("counter", "total");
  td::NamedPerfCounter::get_default().for_each([&](td::Slice name, td::int64 value) {
    auto dot = name.rfind('.');
    if (dot != td::Slice::npos && name.substr(dot + 1) == field) {
      ctx.with_label("op", std::string_view(name.substr(0, dot).data(), dot)).push(static_cast<double>(value));
    }
  });
}

void PrometheusExporter::PerfCounters::collect(metrics::Context ctx) const {
  emit_perf_family(ctx.with_name("ops"), "count");
  emit_perf_family(ctx.with_name("op_ticks"), "duration");
}

td::actor::Task<> PrometheusExporter::render() {
  auto started_at = td::UTCClock::now();
  stats_.collections.inc();
  stats_.last_collection_timestamp.set(started_at);
  // Wrapped, not propagated: a collector that fails must not leave the flight held, which would
  // freeze the published snapshot for good.
  auto r_set = co_await gather().wrap();
  rendering_ = false;

  if (r_set.is_error()) {
    LOG(ERROR) << "failed to collect metrics: " << r_set.error();
    co_return {};
  }
  // Stored without the exposition's terminator, so the serve-time samples can still go inside it.
  snapshot_ = Snapshot{.body = r_set.move_as_ok().render(), .rendered_at_unix = td::Clocks::system()};
  stats_.last_collection_duration.set(td::UTCClock::now() - started_at);
  co_return {};
}

std::string PrometheusExporter::serve_time_tail(double age) const {
  using Seconds = std::chrono::duration<double>;
  metrics::Sink sink;
  // Two statements on purpose: a stored chain of with_name temporaries leaves the second link's
  // parent pointing into a destroyed intermediate (append_name then walks freed stack memory).
  auto root = metrics::Context{sink}.with_name(prefix_);
  auto exporter = root.with_name("exporter");
  exporter.collect(metrics::Gauge<Seconds>{Seconds{age}}, "snapshot_age");
  exporter.collect(metrics::Counter{scrapes_served_}, "scrapes_served");
  return metrics::Exposition{.main_set = std::move(sink).build()}.render();
}

void PrometheusExporter::on_request(RequestPtr request, PayloadPtr payload, http::ResponsePromise promise) {
  if (request->url() != "/metrics") {
    http::answer_error(http::status_not_found, "", std::move(promise));
    return;
  }
  if (request->method() != "GET") {
    http::answer_error(http::status_method_not_allowed, "", std::move(promise));
    return;
  }
  if (!snapshot_.has_value()) {
    // Nothing has been rendered yet. Saying so at once is better than holding the scrape open.
    http::answer_error(http::status_service_unavailable, "", std::move(promise));
    return;
  }

  ++scrapes_served_;
  auto body = snapshot_->body + serve_time_tail(td::Clocks::system() - snapshot_->rendered_at_unix);

  // Built, filled and completed before the connection actor is handed it: the payload is never
  // shared while still mutable, so there is nothing for the two actors to race over.
  auto response = http::HttpResponse::create("HTTP/1.1", 200, "OK", false, false).move_as_ok();
  response->add_header({"Transfer-Encoding", "Chunked"});
  response->add_header({"Content-Type", "application/openmetrics-text; version=1.0.0; charset=utf-8"});
  response->complete_parse_header();
  auto response_payload = response->create_empty_payload().move_as_ok();
  response_payload->add_chunk(td::BufferSlice{body});
  response_payload->complete_parse();
  promise.set_value(std::pair{std::move(response), std::move(response_payload)});
}

}  // namespace ton
