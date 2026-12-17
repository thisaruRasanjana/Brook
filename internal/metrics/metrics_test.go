package metrics_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/brook/internal/metrics"
)

func TestMetricsExposition(t *testing.T) {
	m := metrics.New()
	m.RecordProduce("events", 10, 1024)
	m.RecordFetch("events", 5, 512)
	m.ObserveRequest("Produce", "ok", 2*time.Millisecond)
	m.ObserveFsync(500 * time.Microsecond)
	m.SetStatsProvider(func() metrics.StatsSnapshot {
		return metrics.StatsSnapshot{
			PartitionsLed: 3,
			SegmentsTotal: 6,
			ISRSizeMin:    1,
			GroupLags: []metrics.GroupLagSample{
				{Group: "g1", Topic: "events", Partition: 0, Lag: 42},
			},
		}
	})

	req := httptest.NewRequest(http.MethodGet, "/metrics", nil)
	rec := httptest.NewRecorder()
	m.Handler().ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("GET /metrics status=%d", rec.Code)
	}
	body := rec.Body.String()
	expected := []string{
		`brook_messages_in_total{topic="events"} 10`,
		`brook_bytes_in_total{topic="events"} 1024`,
		`brook_messages_out_total{topic="events"} 5`,
		`brook_bytes_out_total{topic="events"} 512`,
		`brook_requests_total{api="Produce",status="ok"} 1`,
		`brook_request_duration_seconds_count{api="Produce"} 1`,
		`brook_log_fsync_duration_seconds_count 1`,
		`brook_partitions_led 3`,
		`brook_segments_total 6`,
		`brook_consumer_group_lag{group="g1",partition="0",topic="events"} 42`,
		`go_goroutines`,
	}
	for _, want := range expected {
		if !strings.Contains(body, want) {
			t.Fatalf("/metrics missing %q\nbody:\n%s", want, body)
		}
	}
}

func TestAdminServerHealthzAndPprofToggle(t *testing.T) {
	m := metrics.New()

	// Default: pprof disabled.
	srvOff := metrics.NewAdminServer(metrics.AdminConfig{Addr: ":0", PprofEnabled: false}, m)
	for _, tc := range []struct {
		path string
		code int
	}{
		{"/healthz", http.StatusOK},
		{"/metrics", http.StatusOK},
		{"/debug/pprof/", http.StatusNotFound},
	} {
		rec := httptest.NewRecorder()
		srvOff.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, tc.path, nil))
		if rec.Code != tc.code {
			t.Fatalf("pprof=false GET %s status=%d, want %d", tc.path, rec.Code, tc.code)
		}
	}

	// Enabled: pprof routes return 200.
	srvOn := metrics.NewAdminServer(metrics.AdminConfig{Addr: ":0", PprofEnabled: true}, m)
	rec := httptest.NewRecorder()
	srvOn.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/debug/pprof/", nil))
	if rec.Code != http.StatusOK {
		t.Fatalf("pprof=true GET /debug/pprof/ status=%d, want 200", rec.Code)
	}
}
