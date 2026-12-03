package metrics

import (
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promauto"
)

var (
	// Ingestion metrics
	IngestRequestsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "vahak",
			Name:      "ingest_requests_total",
			Help:      "Total number of webhook ingest requests by ack_mode and HTTP status.",
		},
		[]string{"ack_mode", "status"},
	)

	IngestDurationSeconds = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: "vahak",
			Name:      "ingest_duration_seconds",
			Help:      "Duration of webhook ingestion handling in seconds.",
			Buckets:   []float64{0.0005, 0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5},
		},
		[]string{"ack_mode"},
	)

	IngestQueueDepth = promauto.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "vahak",
			Name:      "ingest_queue_depth",
			Help:      "Current number of items waiting in the ingest batch channel.",
		},
	)

	DeliveryQueueDepth = promauto.NewGauge(
		prometheus.GaugeOpts{
			Namespace: "vahak",
			Name:      "delivery_queue_depth",
			Help:      "Current number of jobs waiting in the fast-path delivery queue.",
		},
	)

	// Storage batching metrics
	BatchFlushDurationSeconds = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: "vahak",
			Name:      "batch_flush_duration_seconds",
			Help:      "Duration of atomic batch storage commits in seconds.",
			Buckets:   []float64{0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1},
		},
		[]string{"engine"},
	)

	BatchFlushSize = promauto.NewHistogramVec(
		prometheus.HistogramOpts{
			Namespace: "vahak",
			Name:      "batch_flush_size",
			Help:      "Number of items committed per storage batch.",
			Buckets:   []float64{1, 5, 10, 25, 50, 100, 250, 500},
		},
		[]string{"engine"},
	)

	BatchFlushErrorsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "vahak",
			Name:      "batch_flush_errors_total",
			Help:      "Total number of failed batch storage commits.",
		},
		[]string{"engine"},
	)

	// Delivery & resilience metrics
	DeliveryAttemptsTotal = promauto.NewCounterVec(
		prometheus.CounterOpts{
			Namespace: "vahak",
			Name:      "delivery_attempts_total",
			Help:      "Total number of webhook delivery outcomes.",
		},
		[]string{"outcome"},
	)

	DeliveryDurationSeconds = promauto.NewHistogram(
		prometheus.HistogramOpts{
			Namespace: "vahak",
			Name:      "delivery_duration_seconds",
			Help:      "Duration of outbound HTTP webhook delivery attempts in seconds.",
			Buckets:   []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10},
		},
	)

	CircuitBreakerTripsTotal = promauto.NewCounter(
		prometheus.CounterOpts{
			Namespace: "vahak",
			Name:      "circuit_breaker_trips_total",
			Help:      "Total number of times a per-target circuit breaker has tripped open.",
		},
	)
)

// RegisterQueueGauges registers scrape-time gauges for the in-memory ingest and delivery queues.
func RegisterQueueGauges(ingestLen, deliveryLen func() int) {
	promauto.NewGaugeFunc(
		prometheus.GaugeOpts{
			Namespace: "vahak",
			Name:      "ingest_queue_depth_live",
			Help:      "Current number of items waiting in the ingest batch channel.",
		},
		func() float64 {
			return float64(ingestLen())
		},
	)

	promauto.NewGaugeFunc(
		prometheus.GaugeOpts{
			Namespace: "vahak",
			Name:      "delivery_queue_depth_live",
			Help:      "Current number of jobs waiting in the fast-path delivery queue.",
		},
		func() float64 {
			return float64(deliveryLen())
		},
	)
}
