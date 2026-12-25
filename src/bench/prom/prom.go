// SPDX-License-Identifier: LGPL-2.1-or-later

package prom

import (
	"context"
	_ "embed"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
)

//go:embed queries.json
var embeddedQueriesJSON []byte

type QueryDef struct {
	ID          string   `json:"id"`
	Expr        string   `json:"expr"`
	Unit        string   `json:"unit"`
	Description string   `json:"description"`
	Metrics     []string `json:"metrics"`
}

func LoadQueries() ([]QueryDef, error) {
	var queries []QueryDef
	if err := json.Unmarshal(embeddedQueriesJSON, &queries); err != nil {
		return nil, fmt.Errorf("failed to unmarshal embedded queries.json: %w", err)
	}
	for i, q := range queries {
		if len(q.Metrics) == 0 {
			return nil, fmt.Errorf("query %q at index %d has missing or empty metrics", q.ID, i)
		}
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

type QueryAvailability struct {
	Status  string   `json:"status"`
	Missing []string `json:"missing"`
	Reason  string   `json:"reason"`
}

type BuildInfoStatus struct {
	Status string `json:"status"`
	Reason string `json:"reason"`
}

type AvailabilityReport struct {
	BuildInfo BuildInfoStatus              `json:"buildinfo"`
	Queries   map[string]QueryAvailability `json:"queries"`
}

// CheckAvailability queries /api/v1/status/buildinfo and /api/v1/label/__name__/values.
func (c *Client) CheckAvailability(ctx context.Context, outDir string, queries []QueryDef) error {
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return fmt.Errorf("failed to create directory %s: %w", outDir, err)
	}

	availPath := filepath.Join(outDir, "availability.json")
	if c.baseURL == "" {
		skipped := map[string]string{"status": "SKIPPED", "reason": "prometheus disabled"}
		data, err := json.MarshalIndent(skipped, "", "  ")
		if err != nil {
			return err
		}
		tmpPath := filepath.Join(outDir, fmt.Sprintf(".availability.json.tmp.%d", os.Getpid()))
		if err := os.WriteFile(tmpPath, data, 0o644); err != nil {
			return fmt.Errorf("failed to write %s: %w", tmpPath, err)
		}
		if err := os.Rename(tmpPath, availPath); err != nil {
			var rerr error = fmt.Errorf("failed to save %s: %w", availPath, err)
			if remErr := os.Remove(tmpPath); remErr != nil && !errors.Is(remErr, fs.ErrNotExist) {
				rerr = errors.Join(rerr, fmt.Errorf("remove %s: %w", tmpPath, remErr))
			}
			return rerr
		}
		return nil
	}

	// 1. GET /api/v1/status/buildinfo -> save body verbatim to prometheus/buildinfo.json
	buildStatus := BuildInfoStatus{Status: "OK", Reason: ""}
	buildURL := c.baseURL + "/api/v1/status/buildinfo"
	reqBuild, err := http.NewRequestWithContext(ctx, "GET", buildURL, nil)
	var buildBody []byte
	gotResponse := false
	if err != nil {
		buildStatus.Status = "ERROR"
		buildStatus.Reason = err.Error()
	} else {
		respBuild, errDo := c.httpClient.Do(reqBuild)
		if errDo != nil {
			buildStatus.Status = "ERROR"
			buildStatus.Reason = errDo.Error()
		} else {
			gotResponse = true
			defer respBuild.Body.Close()
			var readErr error
			buildBody, readErr = io.ReadAll(respBuild.Body)

			var reasons []string
			if respBuild.StatusCode != http.StatusOK {
				reasons = append(reasons, fmt.Sprintf("HTTP %d", respBuild.StatusCode))
			}
			if readErr != nil {
				reasons = append(reasons, fmt.Sprintf("failed to read body: %v", readErr))
			} else if respBuild.StatusCode == http.StatusOK && len(buildBody) == 0 {
				reasons = append(reasons, "empty body")
			}

			if len(reasons) > 0 {
				buildStatus.Status = "ERROR"
				buildStatus.Reason = strings.Join(reasons, "; ")
			}
		}
	}

	if gotResponse {
		tmpBuild := filepath.Join(outDir, fmt.Sprintf(".buildinfo.json.tmp.%d", os.Getpid()))
		if err := os.WriteFile(tmpBuild, buildBody, 0o644); err != nil {
			return fmt.Errorf("failed to write %s: %w", tmpBuild, err)
		}
		buildPath := filepath.Join(outDir, "buildinfo.json")
		if err := os.Rename(tmpBuild, buildPath); err != nil {
			var rerr error = fmt.Errorf("failed to save %s: %w", buildPath, err)
			if remErr := os.Remove(tmpBuild); remErr != nil && !errors.Is(remErr, fs.ErrNotExist) {
				rerr = errors.Join(rerr, fmt.Errorf("remove %s: %w", tmpBuild, remErr))
			}
			return rerr
		}
	}

	// 2. GET /api/v1/label/__name__/values
	queryResults := make(map[string]QueryAvailability)
	labelURL := c.baseURL + "/api/v1/label/__name__/values"
	reqLabel, err := http.NewRequestWithContext(ctx, "GET", labelURL, nil)
	var labelErr error
	var availableSet map[string]bool

	if err != nil {
		labelErr = err
	} else {
		respLabel, errDo := c.httpClient.Do(reqLabel)
		if errDo != nil {
			labelErr = errDo
		} else {
			defer respLabel.Body.Close()
			if respLabel.StatusCode != http.StatusOK {
				labelErr = fmt.Errorf("HTTP %d", respLabel.StatusCode)
			} else {
				var labelResp struct {
					Status string   `json:"status"`
					Data   []string `json:"data"`
				}
				if err := json.NewDecoder(respLabel.Body).Decode(&labelResp); err != nil {
					labelErr = fmt.Errorf("failed to decode label values JSON: %w", err)
				} else {
					availableSet = make(map[string]bool)
					for _, name := range labelResp.Data {
						availableSet[name] = true
					}
				}
			}
		}
	}

	if labelErr != nil {
		for _, q := range queries {
			queryResults[q.ID] = QueryAvailability{
				Status:  "ERROR",
				Missing: []string{},
				Reason:  labelErr.Error(),
			}
		}
	} else {
		for _, q := range queries {
			var missing []string
			for _, m := range q.Metrics {
				if !availableSet[m] {
					missing = append(missing, m)
				}
			}
			sort.Strings(missing)
			if len(missing) > 0 {
				queryResults[q.ID] = QueryAvailability{
					Status:  "MISSING",
					Missing: missing,
					Reason:  "",
				}
			} else {
				queryResults[q.ID] = QueryAvailability{
					Status:  "AVAILABLE",
					Missing: []string{},
					Reason:  "",
				}
			}
		}
	}

	report := AvailabilityReport{
		BuildInfo: buildStatus,
		Queries:   queryResults,
	}

	data, err := json.MarshalIndent(report, "", "  ")
	if err != nil {
		return fmt.Errorf("failed to marshal availability report: %w", err)
	}

	tmpAvail := filepath.Join(outDir, fmt.Sprintf(".availability.json.tmp.%d", os.Getpid()))
	if err := os.WriteFile(tmpAvail, data, 0o644); err != nil {
		return fmt.Errorf("failed to write %s: %w", tmpAvail, err)
	}
	if err := os.Rename(tmpAvail, availPath); err != nil {
		var rerr error = fmt.Errorf("failed to save %s: %w", availPath, err)
		if remErr := os.Remove(tmpAvail); remErr != nil && !errors.Is(remErr, fs.ErrNotExist) {
			rerr = errors.Join(rerr, fmt.Errorf("remove %s: %w", tmpAvail, remErr))
		}
		return rerr
	}

	return nil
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
			if writeErr := os.WriteFile(targetFile, []byte(errJSON), 0o644); writeErr != nil {
				return fmt.Errorf("failed to save %s: %w", targetFile, writeErr)
			}
			continue
		}
		if writeErr := os.WriteFile(targetFile, body, 0o644); writeErr != nil {
			return fmt.Errorf("failed to save %s: %w", targetFile, writeErr)
		}
	}

	return nil
}
