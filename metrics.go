package responder

import (
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"strings"
	"sync"

	"github.com/justinas/alice"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

//nolint:gochecknoglobals
var (
	// MetricsRegisterer is the registry that this service's metrics will be collected
	// by. Overwrite it to use a different registry.
	MetricsRegisterer = prometheus.DefaultRegisterer

	// MetricsGatherer is the registry that this service's metrics will be collected
	// by. Overwrite it to use a different registry.
	MetricsGatherer = prometheus.DefaultGatherer

	ns            = "http"
	httpLabels    = []string{"handler", "code", "method"}
	durBuckets    = []float64{.01, .05, .1, .25, .5, 1, 2.5, 5, 10}
	sumObjectives = map[float64]float64{0.1: 0.5, 0.5: 0.05, 0.9: 0.01, 0.99: 0.001, 0.999: 0.0001}
	observers     = map[string]prometheus.ObserverVec{
		"durationHistogram": prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: ns,
			Name:      "request_duration_seconds",
			Help:      "A histogram of latencies for requests.",
			Buckets:   durBuckets,
		}, httpLabels),
		"durationSummary": prometheus.NewSummaryVec(prometheus.SummaryOpts{
			Namespace:  ns,
			Name:       "request_duration_quantile_seconds",
			Help:       "A summary of latencies for requests.",
			Objectives: sumObjectives,
		}, httpLabels),
		"responseSizeHistogram": prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: ns,
			Name:      "response_size_bytes",
			Help:      "A histogram of response sizes for requests.",
			Buckets:   []float64{200, 500, 900, 1500},
		}, httpLabels),
		"responseSizeSummary": prometheus.NewSummaryVec(prometheus.SummaryOpts{
			Namespace:  ns,
			Name:       "response_size_quantile_bytes",
			Help:       "A summary of response sizes for requests.",
			Objectives: sumObjectives,
		}, httpLabels),
		"requestSizeHistogram": prometheus.NewHistogramVec(prometheus.HistogramOpts{
			Namespace: ns,
			Name:      "request_size_bytes",
			Help:      "A histogram of request sizes for requests.",
			Buckets:   []float64{200, 500, 900, 1500},
		}, httpLabels),
		"requestSizeSummary": prometheus.NewSummaryVec(prometheus.SummaryOpts{
			Namespace:  ns,
			Name:       "request_size_quantile_bytes",
			Help:       "A summary of request sizes for requests.",
			Objectives: sumObjectives,
		}, httpLabels),
	}

	// deliveriesTotal counts webhook deliveries by outcome:
	// "executed" (new delivery, actions dispatched), "duplicate" (same
	// delivery ID already seen within the dedup window), "invalid" (signature
	// validation failed) and "rejected" (shutting down).
	deliveriesTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Namespace: "responder",
		Name:      "deliveries_total",
		Help:      "Webhook deliveries by outcome.",
	}, []string{"result"})

	// dedupRecords is the number of delivery IDs currently held in the
	// dedup window (bounded by DEDUP_MAX_ENTRIES).
	dedupRecords = prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: "responder",
		Name:      "dedup_records",
		Help:      "Delivery IDs currently tracked for deduplication.",
	})

	dedupDuplicatesTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Namespace: "responder",
		Name:      "dedup_duplicates_total",
		Help:      "Duplicate deliveries suppressed by the dedup window.",
	})

	dedupEvictedTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Namespace: "responder",
		Name:      "dedup_evicted_total",
		Help:      "Dedup records evicted because the record limit was reached.",
	})

	dedupExpiredTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Namespace: "responder",
		Name:      "dedup_expired_total",
		Help:      "Dedup records expired after the dedup window elapsed.",
	})

	// actionsInflight is the number of hook handlers currently running.
	actionsInflight = prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: "responder",
		Name:      "actions_inflight",
		Help:      "Hook handlers (commands) currently running.",
	})

	actionsKilledTotal = prometheus.NewCounter(prometheus.CounterOpts{
		Namespace: "responder",
		Name:      "actions_killed_total",
		Help:      "Handlers terminated because the shutdown grace period was exceeded.",
	})

	registerMetricsOnce sync.Once
)

func initMetrics() {
	registerMetricsOnce.Do(func() {
		o := make([]prometheus.Collector, 0, len(observers)+7)
		for _, m := range observers {
			o = append(o, m)
		}

		o = append(o,
			deliveriesTotal,
			dedupRecords,
			dedupDuplicatesTotal,
			dedupEvictedTotal,
			dedupExpiredTotal,
			actionsInflight,
			actionsKilledTotal,
		)

		MetricsRegisterer.MustRegister(o...)
	})
}

func instrumentHTTP(handler string) alice.Chain {
	l := prometheus.Labels{"handler": handler}
	chain := alice.New()

	for k, v := range observers {
		switch {
		case strings.HasPrefix(k, "duration"):
			chain = chain.Append(func(next http.Handler) http.Handler {
				return promhttp.InstrumentHandlerDuration(v.MustCurryWith(l), next)
			})
		case strings.HasPrefix(k, "request"):
			chain = chain.Append(func(next http.Handler) http.Handler {
				return promhttp.InstrumentHandlerRequestSize(v.MustCurryWith(l), next)
			})
		case strings.HasPrefix(k, "response"):
			chain = chain.Append(func(next http.Handler) http.Handler {
				return promhttp.InstrumentHandlerResponseSize(v.MustCurryWith(l), next)
			})
		default:
			panic(fmt.Errorf("bad metric name %s", k))
		}
	}

	return chain
}

func filterByIP(next http.Handler) http.Handler {
	return http.HandlerFunc(func(resp http.ResponseWriter, req *http.Request) {
		host, _, err := net.SplitHostPort(req.RemoteAddr)
		if err == nil {
			ip := net.ParseIP(host)
			if isAllowed(ip) {
				next.ServeHTTP(resp, req)

				return
			}
		}

		slog.Warn("bad remoteAddr - rejecting", "remoteAddr", req.RemoteAddr)
		resp.WriteHeader(http.StatusNotFound)
	})
}

func isAllowed(ip net.IP) bool {
	if ip == nil {
		return false
	}

	if ip.IsLinkLocalUnicast() || ip.IsLoopback() {
		return true
	}

	_, cidr, err := net.ParseCIDR("10.0.0.0/8")
	if err != nil {
		slog.Error("couldn't parse the CIDR", "error", err)
		panic(err)
	}

	return cidr.Contains(ip)
}
