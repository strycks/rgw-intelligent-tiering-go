package prom

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// U-B-12: Fake Prometheus (httptest): response is saved verbatim; HTTP error → error is recorded; prometheus_url = "" → SKIPPED
func TestUB12_PrometheusQueries(t *testing.T) {
	ctx := context.Background()
	start := time.Unix(100, 0).UTC()
	end := time.Unix(200, 0).UTC()

	// 1. prometheus_url = "" -> SKIPPED
	cDisabled := NewClient("")
	dataSkipped, err := cDisabled.QueryRange(ctx, "ceph_health_status", start, end, 15)
	if err != nil {
		t.Fatalf("unexpected error when disabled: %v", err)
	}
	if !strings.Contains(string(dataSkipped), "SKIPPED") {
		t.Errorf("expected SKIPPED response when disabled, got: %s", string(dataSkipped))
	}

	// 2. Fake Prometheus server returning verbatim response
	const fakeResponse = `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"__name__":"ceph_health_status"},"values":[[100,"0"],[200,"0"]]}]}}`
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.Path, "query_range") {
			q := r.URL.Query().Get("query")
			if q == "failing_query" {
				http.Error(w, "bad request in query", http.StatusBadRequest)
				return
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusOK)
			_, _ = w.Write([]byte(fakeResponse))
			return
		}
		if strings.Contains(r.URL.Path, "label/__name__/values") {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"status":"success","data":["ceph_pool_objects","ceph_health_status"]}`))
			return
		}
		http.NotFound(w, r)
	}))
	defer srv.Close()

	cServer := NewClient(srv.URL)

	// Test verbatim response
	dataVerbatim, err := cServer.QueryRange(ctx, "ceph_health_status", start, end, 15)
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if string(dataVerbatim) != fakeResponse {
		t.Errorf("expected verbatim response:\nGot:  %s\nWant: %s", string(dataVerbatim), fakeResponse)
	}

	// Test HTTP error -> returns error
	_, err = cServer.QueryRange(ctx, "failing_query", start, end, 15)
	if err == nil {
		t.Fatalf("expected error on failing query, got nil")
	}
	if !strings.Contains(err.Error(), "HTTP 400") {
		t.Errorf("expected error to mention HTTP 400, got: %v", err)
	}

	// Test CollectAll saves files
	tmpDir, err := os.MkdirTemp("", "prom-collect-*")
	if err != nil {
		t.Fatalf("failed to create temp dir: %v", err)
	}
	defer os.RemoveAll(tmpDir)

	err = cServer.CollectAll(ctx, tmpDir, start, end, 15)
	if err != nil {
		t.Fatalf("unexpected error in CollectAll: %v", err)
	}

	healthFile := filepath.Join(tmpDir, "health.json")
	hBytes, err := os.ReadFile(healthFile)
	if err != nil {
		t.Fatalf("failed to read health.json: %v", err)
	}
	if string(hBytes) != fakeResponse {
		t.Errorf("health.json not verbatim:\nGot:  %s\nWant: %s", string(hBytes), fakeResponse)
	}
}
