package observability

import (
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

type Metrics struct {
	EventsPublished    *prometheus.CounterVec
	EventsConsumed     *prometheus.CounterVec
	EventsProcessed    *prometheus.CounterVec
	EventsFailed       *prometheus.CounterVec
	ProcessingDuration *prometheus.HistogramVec
	DLQCount           *prometheus.GaugeVec
	DBQueryDuration    *prometheus.HistogramVec
}

func NewMetrics() *Metrics {
	return &Metrics{
		EventsPublished: promauto.NewCounterVec(
			prometheus.CounterOpts{
				Name: "events_published_total",
				Help: "Total number of events published",
			},
			[]string{"topic", "service"},
		),
		EventsConsumed: promauto.NewCounterVec(
			prometheus.CounterOpts{
				Name: "events_consumed_total",
				Help: "Total number of events consumed",
			},
			[]string{"topic", "service"},
		),
		EventsProcessed: promauto.NewCounterVec(
			prometheus.CounterOpts{
				Name: "events_processed_total",
				Help: "Total number of events processed successfully",
			},
			[]string{"topic", "service"},
		),
		EventsFailed: promauto.NewCounterVec(
			prometheus.CounterOpts{
				Name: "events_failed_total",
				Help: "Total number of events that failed processing",
			},
			[]string{"topic", "service", "error_type"},
		),
		ProcessingDuration: promauto.NewHistogramVec(
			prometheus.HistogramOpts{
				Name:    "event_processing_duration_seconds",
				Help:    "Time taken to process an event",
				Buckets: prometheus.DefBuckets,
			},
			[]string{"topic", "service"},
		),
		DLQCount: promauto.NewGaugeVec(
			prometheus.GaugeOpts{
				Name: "dlq_count",
				Help: "Number of events in Dead Letter Queue",
			},
			[]string{"topic"},
		),
		DBQueryDuration: promauto.NewHistogramVec(
			prometheus.HistogramOpts{
				Name:    "db_query_duration_seconds",
				Help:    "Database query duration",
				Buckets: []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10},
			},
			[]string{"operation", "table"},
		),
	}
}

func (m *Metrics) RecordEventPublished(topic, service string) {
	m.EventsPublished.WithLabelValues(topic, service).Inc()
}

func (m *Metrics) RecordEventConsumed(topic, service string) {
	m.EventsConsumed.WithLabelValues(topic, service).Inc()
}

func (m *Metrics) RecordEventProcessed(topic, service string, duration time.Duration) {
	m.EventsProcessed.WithLabelValues(topic, service).Inc()
	m.ProcessingDuration.WithLabelValues(topic, service).Observe(duration.Seconds())
}

func (m *Metrics) RecordEventFailed(topic, service, errorType string) {
	m.EventsFailed.WithLabelValues(topic, service, errorType).Inc()
}

func (m *Metrics) UpdateDLQCount(topic string, count float64) {
	m.DLQCount.WithLabelValues(topic).Set(count)
}

func (m *Metrics) RecordDBQuery(operation, table string, duration time.Duration) {
	m.DBQueryDuration.WithLabelValues(operation, table).Observe(duration.Seconds())
}

