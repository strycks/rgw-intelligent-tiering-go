// Package report generates Markdown simulation reports from typed artifacts.
// Spec reference: docs/PLANS/algo/FIX_v1.md §9.4
// Key Invariant: F18: Build info for revision, no hardcoded SHA; embed agentsnap snapshot.
// Boundary: Manifest generation for run artifacts.

package report

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"runtime"
	"runtime/debug"

	"github.com/strycks/rgw-tiering-algo/internal/agentsnap"
	"github.com/strycks/rgw-tiering-algo/internal/artifact"
	"github.com/strycks/rgw-tiering-algo/internal/config"
	"github.com/strycks/rgw-tiering-algo/internal/cost"
)

// FileSHA256 computes the hex sha256 checksum of the file at path.
func FileSHA256(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", fmt.Errorf("open for sha256 %s: %w", path, err)
	}
	defer f.Close()

	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", fmt.Errorf("read for sha256 %s: %w", path, err)
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

// GenerateManifest constructs the manifest/v2 artifact per FIX_v1 §9.4.
func GenerateManifest(
	runID string,
	expPath string,
	exp *config.Experiment,
	cm *cost.Model,
	traceMetaPath string,
	labelsPath string,
) (*artifact.ManifestData, error) {
	simRev := "unknown"
	var vcsMod *bool
	if info, ok := debug.ReadBuildInfo(); ok {
		for _, setting := range info.Settings {
			if setting.Key == "vcs.revision" {
				simRev = setting.Value
			}
			if setting.Key == "vcs.modified" {
				val := setting.Value == "true"
				vcsMod = &val
			}
		}
	}

	inputs := make(map[string]artifact.ManifestInputItem)
	addInput := func(name, path string) error {
		if path == "" {
			return nil
		}
		hash, err := FileSHA256(path)
		if err != nil {
			return fmt.Errorf("input %s: %w", name, err)
		}
		inputs[name] = artifact.ManifestInputItem{
			Path:   path,
			SHA256: hash,
		}
		return nil
	}

	if err := addInput("experiment", expPath); err != nil {
		return nil, err
	}
	if err := addInput("cost", exp.ResolvedCost); err != nil {
		return nil, err
	}
	if err := addInput("base_policy", exp.ResolvedBasePol); err != nil {
		return nil, err
	}
	if exp.ResolvedGenConfig != "" {
		if err := addInput("generator_config", exp.ResolvedGenConfig); err != nil {
			return nil, err
		}
	}
	if err := addInput("trace", exp.ResolvedTrace); err != nil {
		return nil, err
	}
	if traceMetaPath != "" {
		if err := addInput("trace_meta", traceMetaPath); err != nil {
			return nil, err
		}
	}
	if labelsPath != "" {
		if _, err := os.Stat(labelsPath); err == nil {
			if err := addInput("labels", labelsPath); err != nil {
				return nil, err
			}
		}
	}

	resolvedExp := *exp
	if resolvedExp.Trace != "" {
		resolvedExp.Trace = exp.ResolvedTrace
	}
	if resolvedExp.GeneratorConfig != "" {
		resolvedExp.GeneratorConfig = exp.ResolvedGenConfig
	}
	resolvedExp.Cost = exp.ResolvedCost
	resolvedExp.BasePolicy = exp.ResolvedBasePol

	return &artifact.ManifestData{
		Schema:             artifact.SchemaManifestV2,
		RunID:              runID,
		SimulatorRevision:  simRev,
		VCSModified:        vcsMod,
		GoVersion:          runtime.Version(),
		ExperimentResolved: resolvedExp,
		Inputs:             inputs,
		AgentsnapSnapshot:  json.RawMessage(agentsnap.SnapshotJSON),
		CostSource:         cm.Source,
		CostUnit:           cm.Unit,
		CostUnitNote:       cm.UnitNote,
		CostExample:        cm.Example,
	}, nil
}
