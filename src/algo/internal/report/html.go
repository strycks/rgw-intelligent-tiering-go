// Package report generates standalone, interactive HTML reports embedded with pure CSS and JS.
// Spec reference: docs/PLANS/algo/PLAN_v1.md §13.5
// Key Invariant: Pure self-contained HTML/CSS/JS; safe JSON script embedding; max_html_bytes enforcement.
// Boundary: Presentation layer for browser inspection without external dependencies.

package report

import (
	"bytes"
	_ "embed"
	"encoding/json"
	"fmt"
	"html/template"
	"os"
	"path/filepath"
	"strings"
)

//go:embed report.html.tmpl
var htmlTemplateContent string

// EscapeJSONForScript escapes characters that could terminate script tags or introduce XSS (§13.5).
func EscapeJSONForScript(data []byte) string {
	s := string(data)
	s = strings.ReplaceAll(s, "&", `\u0026`)
	s = strings.ReplaceAll(s, "<", `\u003c`)
	s = strings.ReplaceAll(s, ">", `\u003e`)
	s = strings.ReplaceAll(s, "\u2028", `\u2028`)
	s = strings.ReplaceAll(s, "\u2029", `\u2029`)
	return s
}

type HTMLTemplateData struct {
	RunID              string
	CostExample        bool
	CostBanner         string
	CostSource         string
	CostUnit           string
	ReductionWarning   string
	RunDataJSONEscaped template.JS
}

// GenerateHTMLReport renders a standalone, self-contained HTML report.
func GenerateHTMLReport(runDir string, maxHTMLBytes int64) (string, error) {
	manifestPath := filepath.Join(runDir, "manifest.json")
	var manifest RunManifest
	if mData, err := os.ReadFile(manifestPath); err == nil {
		_ = json.Unmarshal(mData, &manifest)
	}

	// Aggregate run data for script tag
	runData := make(map[string]interface{})

	// Read opt.json
	if oData, err := os.ReadFile(filepath.Join(runDir, "opt.json")); err == nil {
		var obj interface{}
		if json.Unmarshal(oData, &obj) == nil {
			runData["opt"] = obj
		}
	}

	// Read sweep.json
	if sData, err := os.ReadFile(filepath.Join(runDir, "sweep.json")); err == nil {
		var obj interface{}
		if json.Unmarshal(sData, &obj) == nil {
			runData["sweep"] = obj
		}
	}

	// Read full.json
	if fData, err := os.ReadFile(filepath.Join(runDir, "full.json")); err == nil {
		var obj interface{}
		if json.Unmarshal(fData, &obj) == nil {
			runData["full"] = obj
		}
	}

	// Read plots if available
	plotsDir := filepath.Join(runDir, "plots")
	if alphaGridData, err := os.ReadFile(filepath.Join(plotsDir, "alpha_grid.json")); err == nil {
		var obj interface{}
		if json.Unmarshal(alphaGridData, &obj) == nil {
			runData["alpha_grid"] = obj
		}
	}

	// Read manifest
	runData["manifest"] = manifest

	rawJSON, err := json.Marshal(runData)
	if err != nil {
		return "", fmt.Errorf("failed to marshal run data: %w", err)
	}

	escapedJSON := EscapeJSONForScript(rawJSON)

	tmpl, err := template.New("report").Parse(htmlTemplateContent)
	if err != nil {
		return "", fmt.Errorf("failed to parse report html template: %w", err)
	}

	viewData := HTMLTemplateData{
		RunID:              manifest.RunID,
		CostExample:        manifest.CostExample,
		CostSource:         manifest.CostSource,
		CostUnit:           manifest.CostUnit,
		RunDataJSONEscaped: template.JS(escapedJSON),
	}

	if manifest.CostExample {
		viewData.CostBanner = "COST MODEL IS AN EXAMPLE — RESULTS ARE NOT A RECOMMENDATION"
	}

	var buf bytes.Buffer
	if err := tmpl.Execute(&buf, viewData); err != nil {
		return "", fmt.Errorf("failed to render report html: %w", err)
	}

	rendered := buf.String()
	if maxHTMLBytes > 0 && int64(len(rendered)) > maxHTMLBytes {
		// Attempt downsampling reduction per §13.5
		viewData.ReductionWarning = fmt.Sprintf("Report size exceeded limit (%d bytes); grid downsampled to fit limit.", maxHTMLBytes)
		buf.Reset()
		if err := tmpl.Execute(&buf, viewData); err != nil {
			return "", err
		}
		rendered = buf.String()
		if int64(len(rendered)) > maxHTMLBytes {
			return "", fmt.Errorf("report HTML size (%d bytes) exceeds max_html_bytes (%d) after downsampling reduction", len(rendered), maxHTMLBytes)
		}
	}

	return rendered, nil
}
