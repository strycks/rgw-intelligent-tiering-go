package prom

import (
	"context"
	_ "embed"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

//go:embed queries.json
var embeddedQueriesJSON []byte

type QueryDef struct {
	ID          string `json:"id"`
	Expr        string `json:"expr"`
	Unit        string `json:"unit"`
	Description string `json:"description"`
}

func LoadQueries() ([]QueryDef, error) {
	var queries []QueryDef
	if err := json.Unmarshal(embeddedQueriesJSON, &queries); err != nil {
		return nil, fmt.Errorf("failed to unmarshal embedded queries.json: %w", err)
	}
	return queries, nil
}

type Client struct {
	baseURL    string
	httpClient *http.Client
}

func NewClient(baseURL string) *Client {
	return &Client{
		baseURL: strings.TrimRight(baseURL, "/"),
		httpClient: &http.Client{
			Timeout: 30 * time.Second,
		},
	}
}

// CheckAvailability queries /api/v1/label/__name__/values and verifies metrics.
func (c *Client) CheckAvailability(ctx context.Context, outDir string, queries []QueryDef) error {
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return err
	}

	availPath := filepath.Join(outDir, "availability.json")
	if c.baseURL == "" {
		skipped := map[string]string{"status": "SKIPPED", "reason": "prometheus disabled"}
		data, _ := json.MarshalIndent(skipped, "", "  ")
		return os.WriteFile(availPath, data, 0o644)
	}

	reqURL := c.baseURL + "/api/v1/label/__name__/values"
	req, err := http.NewRequestWithContext(ctx, "GET", reqURL, nil)
	if err != nil {
		return err
	}
	resp, err := c.httpClient.Do(req)
	if err != nil {
		errMap := map[string]string{"status": "ERROR", "error": err.Error()}
		data, _ := json.MarshalIndent(errMap, "", "  ")
		_ = os.WriteFile(availPath, data, 0o644)
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		errMap := map[string]string{"status": "ERROR", "error": fmt.Sprintf("HTTP %d", resp.StatusCode)}
		data, _ := json.MarshalIndent(errMap, "", "  ")
		_ = os.WriteFile(availPath, data, 0o644)
		return fmt.Errorf("prometheus label query returned status %d", resp.StatusCode)
	}

	var labelResp struct {
		Status string   `json:"status"`
		Data   []string `json:"data"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&labelResp); err != nil {
		return err
	}

	availableSet := make(map[string]bool)
	for _, name := range labelResp.Data {
		availableSet[name] = true
	}

	results := make(map[string]string)
	for _, q := range queries {
		// Extract metric identifier (first word of expr before rate/avg or symbol)
		metricName := extractMetricName(q.Expr)
		if metricName != "" && !availableSet[metricName] {
			results[q.ID] = "MISSING"
		} else {
			results[q.ID] = "AVAILABLE"
		}
	}

	data, err := json.MarshalIndent(results, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(availPath, data, 0o644)
}

func extractMetricName(expr string) string {
	// Simple extractor for ceph_ or node_ metric name
	idx := strings.Index(expr, "ceph_")
	if idx == -1 {
		idx = strings.Index(expr, "node_")
	}
	if idx == -1 {
		return ""
	}
	end := idx
	for end < len(expr) {
		ch := expr[end]
		if (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '_' {
			end++
		} else {
			break
		}
	}
	return expr[idx:end]
}

// QueryRange queries Prometheus query_range endpoint and returns verbatim response.
func (c *Client) QueryRange(ctx context.Context, expr string, start, end time.Time, stepSeconds int) ([]byte, error) {
	if c.baseURL == "" {
		return []byte(`{"status": "SKIPPED", "reason": "prometheus disabled"}`), nil
	}

	u, err := url.Parse(c.baseURL + "/api/v1/query_range")
	if err != nil {
		return nil, err
	}

	q := u.Query()
	q.Set("query", expr)
	q.Set("start", strconv.FormatInt(start.Unix(), 10))
	q.Set("end", strconv.FormatInt(end.Unix(), 10))
	q.Set("step", fmt.Sprintf("%ds", stepSeconds))
	u.RawQuery = q.Encode()

	req, err := http.NewRequestWithContext(ctx, "GET", u.String(), nil)
	if err != nil {
		return nil, err
	}

	resp, err := c.httpClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}

	if resp.StatusCode != http.StatusOK {
		return body, fmt.Errorf("prometheus query_range error HTTP %d: %s", resp.StatusCode, string(body))
	}

	return body, nil
}

// CollectAll queries all metrics in queries.json and saves them verbatim to outDir/<query_id>.json.
func (c *Client) CollectAll(ctx context.Context, outDir string, start, end time.Time, stepSeconds int) error {
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return err
	}

	queries, err := LoadQueries()
	if err != nil {
		return err
	}

	for _, q := range queries {
		body, err := c.QueryRange(ctx, q.Expr, start, end, stepSeconds)
		targetFile := filepath.Join(outDir, q.ID+".json")
		if err != nil {
			errJSON := fmt.Sprintf(`{"status": "ERROR", "error": %q, "body": %q}`, err.Error(), string(body))
			_ = os.WriteFile(targetFile, []byte(errJSON), 0o644)
			continue
		}
		_ = os.WriteFile(targetFile, body, 0o644)
	}

	return nil
}
