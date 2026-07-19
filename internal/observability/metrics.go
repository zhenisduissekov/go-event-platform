package observability

import (
	"net/http"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// NewRegistry returns a Prometheus registry with Go runtime + process collectors.
func NewRegistry() *prometheus.Registry {
	reg := prometheus.NewRegistry()
	reg.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	return reg
}

// MetricsHandler serves the given registry in Prometheus text format.
func MetricsHandler(reg *prometheus.Registry) http.Handler {
	return promhttp.HandlerFor(reg, promhttp.HandlerOpts{})
}

// APIMetrics holds HTTP + event-creation metrics (PLAN.md §15).
type APIMetrics struct {
	RequestsTotal   *prometheus.CounterVec
	RequestDuration *prometheus.HistogramVec
	EventsCreated   prometheus.Counter
	EventsFailed    prometheus.Counter
}

// NewAPIMetrics registers and returns the API metric set.
func NewAPIMetrics(reg prometheus.Registerer) *APIMetrics {
	m := &APIMetrics{
		RequestsTotal: prometheus.NewCounterVec(prometheus.CounterOpts{
			Name: "http_requests_total", Help: "Total HTTP requests.",
		}, []string{"method", "route", "status"}),
		RequestDuration: prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Name: "http_request_duration_seconds", Help: "HTTP request duration.",
			Buckets: prometheus.DefBuckets,
		}, []string{"method", "route"}),
		EventsCreated: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "events_created_total", Help: "Events successfully created.",
		}),
		EventsFailed: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "events_creation_failed_total", Help: "Failed event creations.",
		}),
	}
	reg.MustRegister(m.RequestsTotal, m.RequestDuration, m.EventsCreated, m.EventsFailed)
	return m
}

// PublisherMetrics holds scheduler/publisher metrics (PLAN.md §15).
type PublisherMetrics struct {
	ScansTotal         prometheus.Counter
	DueEventsTotal     prometheus.Counter
	PublishedTotal     prometheus.Counter
	PublishFailedTotal prometheus.Counter
	ScanDuration       prometheus.Histogram
}

// NewPublisherMetrics registers and returns the publisher metric set.
func NewPublisherMetrics(reg prometheus.Registerer) *PublisherMetrics {
	m := &PublisherMetrics{
		ScansTotal:         prometheus.NewCounter(prometheus.CounterOpts{Name: "scheduler_scans_total", Help: "Publisher scan cycles."}),
		DueEventsTotal:     prometheus.NewCounter(prometheus.CounterOpts{Name: "scheduler_due_events_total", Help: "Events found due."}),
		PublishedTotal:     prometheus.NewCounter(prometheus.CounterOpts{Name: "scheduler_published_total", Help: "Events published to Kafka."}),
		PublishFailedTotal: prometheus.NewCounter(prometheus.CounterOpts{Name: "scheduler_publish_failed_total", Help: "Publish failures."}),
		ScanDuration:       prometheus.NewHistogram(prometheus.HistogramOpts{Name: "scheduler_scan_duration_seconds", Help: "Publisher scan duration.", Buckets: prometheus.DefBuckets}),
	}
	reg.MustRegister(m.ScansTotal, m.DueEventsTotal, m.PublishedTotal, m.PublishFailedTotal, m.ScanDuration)
	return m
}

// WorkerMetrics holds worker processing metrics (PLAN.md §15).
type WorkerMetrics struct {
	ProcessedTotal  prometheus.Counter
	FailedTotal     prometheus.Counter
	RetriedTotal    prometheus.Counter
	DeadLetterTotal prometheus.Counter
	ProcessDuration prometheus.Histogram
	InflightEvents  prometheus.Gauge
	ConsumedTotal   prometheus.Counter
}

// NewWorkerMetrics registers and returns the worker metric set.
func NewWorkerMetrics(reg prometheus.Registerer) *WorkerMetrics {
	m := &WorkerMetrics{
		ProcessedTotal:  prometheus.NewCounter(prometheus.CounterOpts{Name: "events_processed_total", Help: "Events processed successfully."}),
		FailedTotal:     prometheus.NewCounter(prometheus.CounterOpts{Name: "events_processing_failed_total", Help: "Processing failures."}),
		RetriedTotal:    prometheus.NewCounter(prometheus.CounterOpts{Name: "events_retried_total", Help: "Retries scheduled."}),
		DeadLetterTotal: prometheus.NewCounter(prometheus.CounterOpts{Name: "events_dead_letter_total", Help: "Events dead-lettered."}),
		ProcessDuration: prometheus.NewHistogram(prometheus.HistogramOpts{Name: "event_processing_duration_seconds", Help: "Handler duration.", Buckets: prometheus.DefBuckets}),
		InflightEvents:  prometheus.NewGauge(prometheus.GaugeOpts{Name: "worker_inflight_events", Help: "In-flight events."}),
		ConsumedTotal:   prometheus.NewCounter(prometheus.CounterOpts{Name: "kafka_consume_total", Help: "Kafka records consumed."}),
	}
	reg.MustRegister(m.ProcessedTotal, m.FailedTotal, m.RetriedTotal, m.DeadLetterTotal, m.ProcessDuration, m.InflightEvents, m.ConsumedTotal)
	return m
}
