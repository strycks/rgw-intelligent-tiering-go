// SPDX-License-Identifier: LGPL-2.1-or-later

package prom

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"testing"
	"time"
)

// Embedded queries and Prometheus range test
func TestQueriesEmbedded(t *testing.T) {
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
	const fakeResponse = `{"status":"success","data":{\"resultType\":"matrix","result":[{"metric":{"__name__":"ceph_health_status"},"values":[[100,"0"],[200,"0"]]}]}}`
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

// U-27: prom: every queries.json entry has non-empty metrics;
// the set of names matching regex (ceph|node)_[a-z0-9_]+ in expr equals exactly the metrics set;
// src/bench/queries.json no longer exists
func TestU27_PrometheusQueriesMetrics(t *testing.T) {
	queries, err := LoadQueries()
	if err != nil {
		t.Fatalf("failed to load queries: %v", err)
	}
	if len(queries) == 0 {
		t.Fatalf("queries list is empty")
	}

	re := regexp.MustCompile(`(?i)\b(ceph|node)_[a-z0-9_]+\b`)

	for _, q := range queries {
		if len(q.Metrics) == 0 {
			t.Errorf("query %s has empty metrics list", q.ID)
		}

		rawMatches := re.FindAllString(q.Expr, -1)
		matchSet := make(map[string]bool)
		for _, m := range rawMatches {
			matchSet[m] = true
		}

		metricSet := make(map[string]bool)
		for _, m := range q.Metrics {
			metricSet[m] = true
		}

		if !reflect.DeepEqual(matchSet, metricSet) {
			t.Errorf("query %s metrics mismatch: expr matches %v, declared metrics %v", q.ID, matchSet, metricSet)
		}
	}

	// Verify src/bench/queries.json no longer exists
	if _, err := os.Stat(filepath.Join("..", "queries.json")); !os.IsNotExist(err) {
		t.Errorf("expected src/bench/queries.json to be deleted, got err: %v", err)
	}
}

// U-28: preflight Prometheus (httptest): request /api/v1/status/buildinfo is sent and the body is saved to buildinfo.json;
// ceph_rgw_get_initial_lat_sum present but _count missing → rgw_get_lat MISSING, missing is correct;
// missing ceph_pool_metadata → every pool_* query is MISSING;
// label API returns 500 or broken JSON → every query is ERROR with a reason, preflight still exits 0;
// target availability.json is a directory → exit 1
func TestU28_PrometheusAvailability(t *testing.T) {
	ctx := context.Background()
	queries, err := LoadQueries()
	if err != nil {
		t.Fatalf("failed to load queries: %v", err)
	}

	// 1. Request /api/v1/status/buildinfo is sent and saved to buildinfo.json verbatim
	t.Run("buildinfo_saved", func(t *testing.T) {
		const fakeBuildInfo = `{"status":"success","data":{"version":"2.45.0","revision":"abcdef"}}`
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/api/v1/status/buildinfo" {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(fakeBuildInfo))
				return
			}
			if r.URL.Path == "/api/v1/label/__name__/values" {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"status":"success","data":["ceph_health_status"]}`))
				return
			}
			http.NotFound(w, r)
		}))
		defer srv.Close()

		tmpDir := t.TempDir()
		c := NewClient(srv.URL)
		if err := c.CheckAvailability(ctx, tmpDir, queries); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		bBytes, err := os.ReadFile(filepath.Join(tmpDir, "buildinfo.json"))
		if err != nil {
			t.Fatalf("failed to read buildinfo.json: %v", err)
		}
		if string(bBytes) != fakeBuildInfo {
			t.Errorf("buildinfo.json mismatch:\nGot:  %s\nWant: %s", string(bBytes), fakeBuildInfo)
		}

		aBytes, err := os.ReadFile(filepath.Join(tmpDir, "availability.json"))
		if err != nil {
			t.Fatalf("failed to read availability.json: %v", err)
		}
		var rep AvailabilityReport
		if err := json.Unmarshal(aBytes, &rep); err != nil {
			t.Fatalf("failed to parse availability.json: %v", err)
		}
		if rep.BuildInfo.Status != "OK" {
			t.Errorf("expected buildinfo.status OK, got %s", rep.BuildInfo.Status)
		}
	})

	// 2. Has ceph_rgw_get_initial_lat_sum but missing _count -> rgw_get_lat MISSING, missing list correct
	t.Run("rgw_get_lat_missing_count", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/api/v1/status/buildinfo" {
				_, _ = w.Write([]byte(`{}`))
				return
			}
			if r.URL.Path == "/api/v1/label/__name__/values" {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"status":"success","data":["ceph_rgw_get_initial_lat_sum"]}`))
				return
			}
			http.NotFound(w, r)
		}))
		defer srv.Close()

		tmpDir := t.TempDir()
		c := NewClient(srv.URL)
		if err := c.CheckAvailability(ctx, tmpDir, queries); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		aBytes, err := os.ReadFile(filepath.Join(tmpDir, "availability.json"))
		if err != nil {
			t.Fatal(err)
		}
		var rep AvailabilityReport
		if err := json.Unmarshal(aBytes, &rep); err != nil {
			t.Fatal(err)
		}
		qAvail, ok := rep.Queries["rgw_get_lat"]
		if !ok {
			t.Fatalf("rgw_get_lat not found in queries report")
		}
		if qAvail.Status != "MISSING" {
			t.Errorf("expected rgw_get_lat status MISSING, got %s, reason: %s", qAvail.Status, qAvail.Reason)
		}
		if len(qAvail.Missing) != 1 || qAvail.Missing[0] != "ceph_rgw_get_initial_lat_count" {
			t.Errorf("expected missing [ceph_rgw_get_initial_lat_count], got %v", qAvail.Missing)
		}
	})

	// 3. Missing ceph_pool_metadata -> every pool_* query MISSING
	t.Run("pool_queries_missing_metadata", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/api/v1/status/buildinfo" {
				_, _ = w.Write([]byte(`{}`))
				return
			}
			if r.URL.Path == "/api/v1/label/__name__/values" {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"status":"success","data":["ceph_pool_objects","ceph_pool_stored","ceph_pool_rd","ceph_pool_wr","ceph_pool_rd_bytes","ceph_pool_wr_bytes"]}`))
				return
			}
			http.NotFound(w, r)
		}))
		defer srv.Close()

		tmpDir := t.TempDir()
		c := NewClient(srv.URL)
		if err := c.CheckAvailability(ctx, tmpDir, queries); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		aBytes, _ := os.ReadFile(filepath.Join(tmpDir, "availability.json"))
		var rep AvailabilityReport
		_ = json.Unmarshal(aBytes, &rep)

		poolQueries := []string{"pool_objects", "pool_stored", "pool_rd_ops", "pool_wr_ops", "pool_rd_bytes", "pool_wr_bytes"}
		for _, pq := range poolQueries {
			qa, ok := rep.Queries[pq]
			if !ok {
				t.Errorf("query %s missing in report", pq)
				continue
			}
			if qa.Status != "MISSING" {
				t.Errorf("query %s expected MISSING, got %s", pq, qa.Status)
			}
			found := false
			for _, m := range qa.Missing {
				if m == "ceph_pool_metadata" {
					found = true
				}
			}
			if !found {
				t.Errorf("query %s missing list %v does not contain ceph_pool_metadata", pq, qa.Missing)
			}
		}
	})

	// 4. Label API returns 500 or corrupt JSON -> every query ERROR with reason, returns nil (exit 0)
	t.Run("label_api_error_returns_error_status", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/api/v1/status/buildinfo" {
				_, _ = w.Write([]byte(`{}`))
				return
			}
			if r.URL.Path == "/api/v1/label/__name__/values" {
				http.Error(w, "internal prometheus error", http.StatusInternalServerError)
				return
			}
			http.NotFound(w, r)
		}))
		defer srv.Close()

		tmpDir := t.TempDir()
		c := NewClient(srv.URL)
		err := c.CheckAvailability(ctx, tmpDir, queries)
		if err != nil {
			t.Fatalf("CheckAvailability should succeed with nil error when prometheus returns 500, got: %v", err)
		}

		aBytes, _ := os.ReadFile(filepath.Join(tmpDir, "availability.json"))
		var rep AvailabilityReport
		_ = json.Unmarshal(aBytes, &rep)

		for _, q := range queries {
			qa := rep.Queries[q.ID]
			if qa.Status != "ERROR" {
				t.Errorf("query %s expected ERROR, got %s", q.ID, qa.Status)
			}
			if qa.Reason == "" {
				t.Errorf("query %s expected non-empty reason", q.ID)
			}
		}
	})

	// FIX_v3: Label API returns HTTP 200 with broken JSON → every query is ERROR with a reason, returns nil (exit 0)
	t.Run("label_api_corrupt_json_returns_error_status", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/api/v1/status/buildinfo" {
				_, _ = w.Write([]byte(`{}`))
				return
			}
			if r.URL.Path == "/api/v1/label/__name__/values" {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(`corrupt non-json response`))
				return
			}
			http.NotFound(w, r)
		}))
		defer srv.Close()

		tmpDir := t.TempDir()
		c := NewClient(srv.URL)
		err := c.CheckAvailability(ctx, tmpDir, queries)
		if err != nil {
			t.Fatalf("CheckAvailability should succeed with nil error when prometheus returns corrupt JSON, got: %v", err)
		}

		aBytes, _ := os.ReadFile(filepath.Join(tmpDir, "availability.json"))
		var rep AvailabilityReport
		_ = json.Unmarshal(aBytes, &rep)

		for _, q := range queries {
			qa := rep.Queries[q.ID]
			if qa.Status != "ERROR" {
				t.Errorf("query %s expected ERROR, got %s", q.ID, qa.Status)
			}
			if qa.Reason == "" {
				t.Errorf("query %s expected non-empty reason", q.ID)
			}
		}
	})

	// 5. Target availability.json is a directory -> returns error (exit 1)
	t.Run("availability_dest_is_dir", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/api/v1/status/buildinfo" {
				_, _ = w.Write([]byte(`{}`))
				return
			}
			if r.URL.Path == "/api/v1/label/__name__/values" {
				_, _ = w.Write([]byte(`{"status":"success","data":[]}`))
				return
			}
			http.NotFound(w, r)
		}))
		defer srv.Close()

		tmpDir := t.TempDir()
		_ = os.Mkdir(filepath.Join(tmpDir, "availability.json"), 0o755)

		c := NewClient(srv.URL)
		err := c.CheckAvailability(ctx, tmpDir, queries)
		if err == nil {
			t.Fatalf("expected error when availability.json is a directory")
		}
	})

	// 6. FIX_v3: Buildinfo body truncated -> ERROR reason "failed to read body", buildinfo.json has received body
	t.Run("buildinfo_body_truncated", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/api/v1/status/buildinfo" {
				if hj, ok := w.(http.Hijacker); ok {
					conn, bufrw, err := hj.Hijack()
					if err == nil {
						_, _ = bufrw.WriteString("HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\ntruncated body")
						_ = bufrw.Flush()
						_ = conn.Close()
						return
					}
				}
				w.Header().Set("Content-Length", "100")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte("truncated body"))
				return
			}
			if r.URL.Path == "/api/v1/label/__name__/values" {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"status":"success","data":[]}`))
				return
			}
		}))
		defer srv.Close()

		tmpDir := t.TempDir()
		c := NewClient(srv.URL)
		if err := c.CheckAvailability(ctx, tmpDir, queries); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		bBytes, err := os.ReadFile(filepath.Join(tmpDir, "buildinfo.json"))
		if err != nil {
			t.Fatalf("expected buildinfo.json to exist with received bytes: %v", err)
		}
		if string(bBytes) != "truncated body" {
			t.Errorf("expected received body 'truncated body', got %q", string(bBytes))
		}

		aBytes, err := os.ReadFile(filepath.Join(tmpDir, "availability.json"))
		if err != nil {
			t.Fatal(err)
		}
		var rep AvailabilityReport
		if err := json.Unmarshal(aBytes, &rep); err != nil {
			t.Fatal(err)
		}
		if rep.BuildInfo.Status != "ERROR" {
			t.Errorf("expected buildinfo.status ERROR, got %s", rep.BuildInfo.Status)
		}
		if !strings.Contains(rep.BuildInfo.Reason, "failed to read body") {
			t.Errorf("expected reason to contain 'failed to read body', got %q", rep.BuildInfo.Reason)
		}
	})

	// 7. FIX_v3: HTTP 200 body empty -> ERROR reason "empty body", buildinfo.json exists and is empty
	t.Run("buildinfo_body_empty_200", func(t *testing.T) {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path == "/api/v1/status/buildinfo" {
				w.WriteHeader(http.StatusOK)
				return
			}
			if r.URL.Path == "/api/v1/label/__name__/values" {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"status":"success","data":[]}`))
				return
			}
		}))
		defer srv.Close()

		tmpDir := t.TempDir()
		c := NewClient(srv.URL)
		if err := c.CheckAvailability(ctx, tmpDir, queries); err != nil {
			t.Fatalf("unexpected error: %v", err)
		}

		bBytes, err := os.ReadFile(filepath.Join(tmpDir, "buildinfo.json"))
		if err != nil {
			t.Fatalf("expected buildinfo.json to exist: %v", err)
		}
		if len(bBytes) != 0 {
			t.Errorf("expected empty buildinfo.json, got %q", string(bBytes))
		}

		aBytes, err := os.ReadFile(filepath.Join(tmpDir, "availability.json"))
		if err != nil {
			t.Fatal(err)
		}
		var rep AvailabilityReport
		if err := json.Unmarshal(aBytes, &rep); err != nil {
			t.Fatal(err)
		}
		if rep.BuildInfo.Status != "ERROR" {
			t.Errorf("expected buildinfo.status ERROR, got %s", rep.BuildInfo.Status)
		}
		if rep.BuildInfo.Reason != "empty body" {
			t.Errorf("expected reason 'empty body', got %q", rep.BuildInfo.Reason)
		}
	})
}
