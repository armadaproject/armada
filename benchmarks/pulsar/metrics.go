package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net/http"
	"os"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	dto "github.com/prometheus/client_model/go"
)

var latencyBuckets = []float64{.001, .0025, .005, .01, .025, .05, .1, .25, .5, 1, 2.5, 5, 10, 30, 60, 120}

type benchMetrics struct {
	registry *prometheus.Registry

	topicsCreated    prometheus.Counter
	topicsExisting   prometheus.Counter
	topicCreateError prometheus.Counter
	topicsDeleted    prometheus.Counter
	topicsMissing    prometheus.Counter
	topicDeleteError prometheus.Counter
	verifyErrors     prometheus.Counter

	messagesProduced prometheus.Counter
	produceErrors    prometheus.Counter
	messagesConsumed prometheus.Counter
	ackErrors        prometheus.Counter

	subscriptionsCreated prometheus.Counter
	subscriptionErrors   prometheus.Counter

	churnTotal  prometheus.Counter
	churnErrors prometheus.Counter

	createLatency    prometheus.Histogram
	deleteLatency    prometheus.Histogram
	produceLatency   prometheus.Histogram
	consumeLatency   prometheus.Histogram
	subscribeLatency prometheus.Histogram
	churnLatency     prometheus.Histogram

	activeHandles   prometheus.Gauge
	clientInstances prometheus.Gauge
	inFlight        prometheus.Gauge
}

func newBenchMetrics() *benchMetrics {
	reg := prometheus.NewRegistry()
	counter := func(name, help string) prometheus.Counter {
		c := prometheus.NewCounter(prometheus.CounterOpts{Name: name, Help: help})
		reg.MustRegister(c)
		return c
	}
	hist := func(name, help string) prometheus.Histogram {
		h := prometheus.NewHistogram(prometheus.HistogramOpts{Name: name, Help: help, Buckets: latencyBuckets})
		reg.MustRegister(h)
		return h
	}
	gauge := func(name, help string) prometheus.Gauge {
		g := prometheus.NewGauge(prometheus.GaugeOpts{Name: name, Help: help})
		reg.MustRegister(g)
		return g
	}
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))

	return &benchMetrics{
		registry:             reg,
		topicsCreated:        counter("pulsar_bench_topics_created_total", "Topics created"),
		topicsExisting:       counter("pulsar_bench_topics_existing_total", "Topics that already existed"),
		topicCreateError:     counter("pulsar_bench_topic_create_errors_total", "Topic create errors"),
		topicsDeleted:        counter("pulsar_bench_topics_deleted_total", "Topics deleted"),
		topicsMissing:        counter("pulsar_bench_topics_missing_total", "Topics already absent on delete"),
		topicDeleteError:     counter("pulsar_bench_topic_delete_errors_total", "Topic delete errors"),
		verifyErrors:         counter("pulsar_bench_verify_errors_total", "Topic verify errors"),
		messagesProduced:     counter("pulsar_bench_messages_produced_total", "Messages produced"),
		produceErrors:        counter("pulsar_bench_produce_errors_total", "Produce errors"),
		messagesConsumed:     counter("pulsar_bench_messages_consumed_total", "Messages consumed"),
		ackErrors:            counter("pulsar_bench_ack_errors_total", "Ack errors"),
		subscriptionsCreated: counter("pulsar_bench_subscriptions_created_total", "Subscriptions created"),
		subscriptionErrors:   counter("pulsar_bench_subscription_errors_total", "Subscription errors"),
		churnTotal:           counter("pulsar_bench_churn_total", "Churn iterations completed"),
		churnErrors:          counter("pulsar_bench_churn_errors_total", "Churn errors"),
		createLatency:        hist("pulsar_bench_topic_create_latency_seconds", "Topic create latency"),
		deleteLatency:        hist("pulsar_bench_topic_delete_latency_seconds", "Topic delete latency"),
		produceLatency:       hist("pulsar_bench_produce_latency_seconds", "Produce latency"),
		consumeLatency:       hist("pulsar_bench_consume_latency_seconds", "Publish-to-consume latency"),
		subscribeLatency:     hist("pulsar_bench_subscribe_latency_seconds", "Subscribe latency"),
		churnLatency:         hist("pulsar_bench_churn_latency_seconds", "Create-send-close churn latency"),
		activeHandles:        gauge("pulsar_bench_active_handles", "Open producers/consumers"),
		clientInstances:      gauge("pulsar_bench_client_instances", "Pulsar client instances in this process"),
		inFlight:             gauge("pulsar_bench_in_flight", "Operations currently in flight"),
	}
}

func (m *benchMetrics) serve(port int) *http.Server {
	if port <= 0 {
		return nil
	}
	mux := http.NewServeMux()
	mux.Handle("/metrics", promhttp.HandlerFor(m.registry, promhttp.HandlerOpts{}))
	mux.HandleFunc("/healthz", func(w http.ResponseWriter, _ *http.Request) {
		_, _ = w.Write([]byte("ok\n"))
	})
	srv := &http.Server{
		Addr:              fmt.Sprintf(":%d", port),
		Handler:           mux,
		ReadHeaderTimeout: 5 * time.Second,
	}
	go func() {
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			log.Printf("metrics server: %v", err)
		}
	}()
	log.Printf("metrics on :%d/metrics", port)
	return srv
}

func (m *benchMetrics) progress(ctx context.Context, every time.Duration) {
	if every <= 0 {
		return
	}
	ticker := time.NewTicker(every)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			log.Printf(
				"created=%d existing=%d create_err=%d deleted=%d produced=%d consumed=%d subscriptions=%d churn=%d",
				uint64(counterValue(m.topicsCreated)),
				uint64(counterValue(m.topicsExisting)),
				uint64(counterValue(m.topicCreateError)),
				uint64(counterValue(m.topicsDeleted)),
				uint64(counterValue(m.messagesProduced)),
				uint64(counterValue(m.messagesConsumed)),
				uint64(counterValue(m.subscriptionsCreated)),
				uint64(counterValue(m.churnTotal)),
			)
		}
	}
}

func counterValue(c prometheus.Counter) float64 {
	var metric dto.Metric
	if err := c.Write(&metric); err != nil || metric.Counter == nil {
		return 0
	}
	return metric.Counter.GetValue()
}

func writeReport(path string, cfg config, m *benchMetrics) error {
	families, err := m.registry.Gather()
	if err != nil {
		return err
	}
	report := struct {
		Config  config              `json:"config"`
		Metrics []*dto.MetricFamily `json:"metrics"`
	}{Config: cfg, Metrics: families}
	payload, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(path, append(payload, '\n'), 0o644)
}
