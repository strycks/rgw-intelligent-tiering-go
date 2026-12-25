// SPDX-License-Identifier: LGPL-2.1-or-later

package compare

import (
	"encoding/csv"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
)

var (
	rename    = os.Rename
	removeAll = os.RemoveAll
)

type RunEvidenceInfo struct {
	Evidence         string `json:"evidence"`
	RunID            string `json:"run_id"`
	System           string `json:"system"`
	DaySeconds       any    `json:"day_seconds"`
	DaySecondsSource string `json:"day_seconds_source"`
}

type CheckedFields struct {
	ObjectCount        any      `json:"object_count"`
	ObjectSize         string   `json:"object_size"`
	StorageClasses     []string `json:"storage_classes"`
	TargetStorageClass string   `json:"target_storage_class"`
	ListIntervalS      any      `json:"list_interval_s"`
	DaySeconds         any      `json:"day_seconds"`
}

type CompareOutput struct {
	Runs          []RunEvidenceInfo `json:"runs"`
	CheckedFields CheckedFields     `json:"checked_fields"`
}

type validatedConfig struct {
	ObjectCount        int64
	ObjectSize         string
	StorageClasses     []string
	TargetStorageClass string
	ListIntervalS      int64
}

type validatedManifest struct {
	RunID            string
	DaySeconds       int64
	System           string
	DaySecondsSource string
}

// RunCompare executes comparison of two evidence directories per PLAN_v1 §7.2, FIX_v1 §3.5.
// Returns (exitCode, error).
// exitCode = 2 on usage / evidence parameter errors:
//   - number of --evidence != 2
//   - --out is empty
//   - --out exists but is not a directory, not empty, or cannot be read
//   - one evidence directory lacks graphs/settle_summary.csv (does not exist)
//
// exitCode = 1 on all other errors: read/parse errors, missing/invalid metadata, field mismatches, publish errors.
// exitCode = 0 on success.
func RunCompare(evidenceDirs []string, outDir string) (int, error) {
	if len(evidenceDirs) != 2 {
		return 2, fmt.Errorf("exactly 2 --evidence directories are required, got %d", len(evidenceDirs))
	}
	if strings.TrimSpace(outDir) == "" {
		return 2, errors.New("--out directory is required")
	}

	outDirClean := filepath.Clean(outDir)

	// Validate outDir: must not exist, or must be empty directory (exit 2)
	fi, err := os.Stat(outDirClean)
	if err == nil {
		if !fi.IsDir() {
			return 2, fmt.Errorf("--out %s is not a directory", outDirClean)
		}
		entries, err := os.ReadDir(outDirClean)
		if err != nil {
			return 2, fmt.Errorf("failed to read --out directory %s: %w", outDirClean, err)
		}
		if len(entries) > 0 {
			return 2, fmt.Errorf("--out directory %s is not empty", outDirClean)
		}
	} else if !errors.Is(err, fs.ErrNotExist) {
		return 2, fmt.Errorf("failed to stat --out directory %s: %w", outDirClean, err)
	}

	// Check if graphs/settle_summary.csv exists in each evidence dir (exit 2 if missing)
	for _, ed := range evidenceDirs {
		summaryPath := filepath.Join(ed, "graphs", "settle_summary.csv")
		if _, statErr := os.Stat(summaryPath); statErr != nil && errors.Is(statErr, fs.ErrNotExist) {
			return 2, fmt.Errorf("missing %s: %w", summaryPath, statErr)
		}
	}

	var valCfgs [2]validatedConfig
	var valManis [2]validatedManifest
	var summaryRows [2][][]string
	var violations []string

	for idx, ed := range evidenceDirs {
		// 1. Read & validate graphs/settle_summary.csv
		summaryPath := filepath.Join(ed, "graphs", "settle_summary.csv")
		fSum, err := os.Open(summaryPath)
		if err != nil {
			return 1, fmt.Errorf("failed to open %s: %w", summaryPath, err)
		}
		rows, err := csv.NewReader(fSum).ReadAll()
		_ = fSum.Close()
		if err != nil {
			return 1, fmt.Errorf("failed to parse %s: %w", summaryPath, err)
		}
		if len(rows) < 2 {
			violations = append(violations, fmt.Sprintf("%s: must have header and at least 1 data row", summaryPath))
		} else {
			summaryRows[idx] = rows
		}

		// 2. Read & validate config/bench.json
		cfgPath := filepath.Join(ed, "config", "bench.json")
		cBytes, err := os.ReadFile(cfgPath)
		if err != nil {
			return 1, fmt.Errorf("failed to read %s: %w", cfgPath, err)
		}
		var bCfgRaw struct {
			ObjectCount        *json.RawMessage `json:"object_count"`
			ObjectSize         *string          `json:"object_size"`
			StorageClasses     *[]string        `json:"storage_classes"`
			TargetStorageClass *string          `json:"target_storage_class"`
			ListIntervalS      *json.RawMessage `json:"list_interval_s"`
		}
		if err := json.Unmarshal(cBytes, &bCfgRaw); err != nil {
			return 1, fmt.Errorf("failed to parse %s: %w", cfgPath, err)
		}

		// Validate object_count: integer > 0
		if bCfgRaw.ObjectCount == nil {
			violations = append(violations, fmt.Sprintf("%s: field object_count missing", cfgPath))
		} else {
			rawStr := strings.TrimSpace(string(*bCfgRaw.ObjectCount))
			var validInt bool
			if !strings.HasPrefix(rawStr, "\"") && !strings.ContainsAny(rawStr, ".eE") {
				v, err := strconv.ParseInt(rawStr, 10, 64)
				if err == nil && v > 0 {
					validInt = true
					valCfgs[idx].ObjectCount = v
				}
			}
			if !validInt {
				violations = append(violations, fmt.Sprintf("%s: field object_count invalid: must be integer > 0", cfgPath))
			}
		}

		// Validate object_size: non-empty string
		if bCfgRaw.ObjectSize == nil {
			violations = append(violations, fmt.Sprintf("%s: field object_size missing", cfgPath))
		} else if *bCfgRaw.ObjectSize == "" {
			violations = append(violations, fmt.Sprintf("%s: field object_size invalid: must not be empty", cfgPath))
		} else {
			valCfgs[idx].ObjectSize = *bCfgRaw.ObjectSize
		}

		// Validate storage_classes: array >= 2, non-empty, unique
		if bCfgRaw.StorageClasses == nil {
			violations = append(violations, fmt.Sprintf("%s: field storage_classes missing", cfgPath))
		} else {
			scList := *bCfgRaw.StorageClasses
			if len(scList) < 2 {
				violations = append(violations, fmt.Sprintf("%s: field storage_classes invalid: must have at least 2 elements", cfgPath))
			} else {
				seen := make(map[string]bool)
				hasEmpty := false
				hasDup := false
				for _, sc := range scList {
					if sc == "" {
						hasEmpty = true
					}
					if seen[sc] {
						hasDup = true
					}
					seen[sc] = true
				}
				if hasEmpty {
					violations = append(violations, fmt.Sprintf("%s: field storage_classes invalid: element must not be empty", cfgPath))
				}
				if hasDup {
					violations = append(violations, fmt.Sprintf("%s: field storage_classes invalid: duplicate element found", cfgPath))
				}
				if !hasEmpty && !hasDup {
					valCfgs[idx].StorageClasses = scList
				}
			}
		}

		// Validate target_storage_class: non-empty string, in storage_classes
		if bCfgRaw.TargetStorageClass == nil {
			violations = append(violations, fmt.Sprintf("%s: field target_storage_class missing", cfgPath))
		} else if *bCfgRaw.TargetStorageClass == "" {
			violations = append(violations, fmt.Sprintf("%s: field target_storage_class invalid: must not be empty", cfgPath))
		} else if bCfgRaw.StorageClasses != nil {
			found := false
			for _, sc := range *bCfgRaw.StorageClasses {
				if sc == *bCfgRaw.TargetStorageClass {
					found = true
					break
				}
			}
			if !found {
				violations = append(violations, fmt.Sprintf("%s: field target_storage_class invalid: not in storage_classes", cfgPath))
			} else {
				valCfgs[idx].TargetStorageClass = *bCfgRaw.TargetStorageClass
			}
		}

		// Validate list_interval_s: integer > 0
		if bCfgRaw.ListIntervalS == nil {
			violations = append(violations, fmt.Sprintf("%s: field list_interval_s missing", cfgPath))
		} else {
			rawStr := strings.TrimSpace(string(*bCfgRaw.ListIntervalS))
			var validInt bool
			if !strings.HasPrefix(rawStr, "\"") && !strings.ContainsAny(rawStr, ".eE") {
				v, err := strconv.ParseInt(rawStr, 10, 64)
				if err == nil && v > 0 {
					validInt = true
					valCfgs[idx].ListIntervalS = v
				}
			}
			if !validInt {
				violations = append(violations, fmt.Sprintf("%s: field list_interval_s invalid: must be integer > 0", cfgPath))
			}
		}

		// 3. Read & validate manifest.json
		mPath := filepath.Join(ed, "manifest.json")
		mBytes, err := os.ReadFile(mPath)
		if err != nil {
			return 1, fmt.Errorf("failed to read %s: %w", mPath, err)
		}
		var mRaw struct {
			RunID            *string          `json:"run_id"`
			DaySeconds       *json.RawMessage `json:"day_seconds"`
			System           *string          `json:"system"`
			DaySecondsSource *string          `json:"day_seconds_source"`
		}
		if err := json.Unmarshal(mBytes, &mRaw); err != nil {
			return 1, fmt.Errorf("failed to parse %s: %w", mPath, err)
		}

		// Validate run_id: non-empty string
		if mRaw.RunID == nil {
			violations = append(violations, fmt.Sprintf("%s: field run_id missing", mPath))
		} else if strings.TrimSpace(*mRaw.RunID) == "" {
			violations = append(violations, fmt.Sprintf("%s: field run_id invalid: must not be empty", mPath))
		} else {
			valManis[idx].RunID = *mRaw.RunID
		}

		// Validate day_seconds: integer > 0
		if mRaw.DaySeconds == nil {
			violations = append(violations, fmt.Sprintf("%s: field day_seconds missing", mPath))
		} else {
			rawStr := strings.TrimSpace(string(*mRaw.DaySeconds))
			var validInt bool
			if !strings.HasPrefix(rawStr, "\"") && !strings.ContainsAny(rawStr, ".eE") {
				v, err := strconv.ParseInt(rawStr, 10, 64)
				if err == nil && v > 0 {
					validInt = true
					valManis[idx].DaySeconds = v
				}
			}
			if !validInt {
				violations = append(violations, fmt.Sprintf("%s: field day_seconds invalid: must be integer > 0", mPath))
			}
		}

		// system: optional, default "unknown"
		if mRaw.System == nil || strings.TrimSpace(*mRaw.System) == "" {
			valManis[idx].System = "unknown"
		} else {
			valManis[idx].System = *mRaw.System
		}

		// day_seconds_source: optional, default "unknown"
		if mRaw.DaySecondsSource == nil || strings.TrimSpace(*mRaw.DaySecondsSource) == "" {
			valManis[idx].DaySecondsSource = "unknown"
		} else {
			valManis[idx].DaySecondsSource = *mRaw.DaySecondsSource
		}
	}

	if len(violations) > 0 {
		msg := strings.Join(violations, "\n")
		fmt.Fprintf(os.Stderr, "%s\n", msg)
		return 1, errors.New(msg)
	}

	// Verify checked fields between run 0 and run 1
	var mismatches []string

	if valCfgs[0].ObjectCount != valCfgs[1].ObjectCount {
		mismatches = append(mismatches, fmt.Sprintf("object_count: run A=%d, run B=%d", valCfgs[0].ObjectCount, valCfgs[1].ObjectCount))
	}
	if valCfgs[0].ObjectSize != valCfgs[1].ObjectSize {
		mismatches = append(mismatches, fmt.Sprintf("object_size: run A=%q, run B=%q", valCfgs[0].ObjectSize, valCfgs[1].ObjectSize))
	}
	if !reflect.DeepEqual(valCfgs[0].StorageClasses, valCfgs[1].StorageClasses) {
		mismatches = append(mismatches, fmt.Sprintf("storage_classes: run A=%v, run B=%v", valCfgs[0].StorageClasses, valCfgs[1].StorageClasses))
	}
	if valCfgs[0].TargetStorageClass != valCfgs[1].TargetStorageClass {
		mismatches = append(mismatches, fmt.Sprintf("target_storage_class: run A=%q, run B=%q", valCfgs[0].TargetStorageClass, valCfgs[1].TargetStorageClass))
	}
	if valCfgs[0].ListIntervalS != valCfgs[1].ListIntervalS {
		mismatches = append(mismatches, fmt.Sprintf("list_interval_s: run A=%d, run B=%d", valCfgs[0].ListIntervalS, valCfgs[1].ListIntervalS))
	}
	if valManis[0].DaySeconds != valManis[1].DaySeconds {
		mismatches = append(mismatches, fmt.Sprintf("day_seconds: run A=%d, run B=%d", valManis[0].DaySeconds, valManis[1].DaySeconds))
	}

	if len(mismatches) > 0 {
		msg := strings.Join(mismatches, "\n")
		fmt.Fprintf(os.Stderr, "%s\n", msg)
		return 1, errors.New(msg)
	}

	// Atomic publish using directory swap (per FIX_v1 §3.5)
	parentDir := filepath.Dir(outDirClean)
	baseName := filepath.Base(outDirClean)
	if err := os.MkdirAll(parentDir, 0o755); err != nil {
		return 1, fmt.Errorf("failed to create directory %s: %w", parentDir, err)
	}

	pid := os.Getpid()
	tmpDir := filepath.Join(parentDir, fmt.Sprintf("%s.tmp-%d", baseName, pid))
	if rmErr := removeAll(tmpDir); rmErr != nil && !errors.Is(rmErr, fs.ErrNotExist) {
		return 1, fmt.Errorf("failed to clear tmp directory %s: %w", tmpDir, rmErr)
	}
	if err := os.Mkdir(tmpDir, 0o755); err != nil {
		return 1, fmt.Errorf("failed to create temp directory %s: %w", tmpDir, err)
	}

	cleanTmp := func(origErr error) error {
		if rmErr := removeAll(tmpDir); rmErr != nil && !errors.Is(rmErr, fs.ErrNotExist) {
			return errors.Join(origErr, fmt.Errorf("failed to remove tmp directory %s: %w", tmpDir, rmErr))
		}
		return origErr
	}

	// Write compare.csv
	compareCSVPath := filepath.Join(tmpDir, "compare.csv")
	fCSV, err := os.Create(compareCSVPath)
	if err != nil {
		return 1, cleanTmp(fmt.Errorf("failed to create %s: %w", compareCSVPath, err))
	}
	wCSV := csv.NewWriter(fCSV)

	// Write header from run 0
	if err := wCSV.Write(summaryRows[0][0]); err != nil {
		_ = fCSV.Close()
		return 1, cleanTmp(fmt.Errorf("failed to write header to %s: %w", compareCSVPath, err))
	}
	// Write data rows from run 0
	for _, row := range summaryRows[0][1:] {
		if err := wCSV.Write(row); err != nil {
			_ = fCSV.Close()
			return 1, cleanTmp(fmt.Errorf("failed to write row to %s: %w", compareCSVPath, err))
		}
	}
	// Write data rows from run 1
	for _, row := range summaryRows[1][1:] {
		if err := wCSV.Write(row); err != nil {
			_ = fCSV.Close()
			return 1, cleanTmp(fmt.Errorf("failed to write row to %s: %w", compareCSVPath, err))
		}
	}
	wCSV.Flush()
	if err := wCSV.Error(); err != nil {
		_ = fCSV.Close()
		return 1, cleanTmp(fmt.Errorf("failed to flush %s: %w", compareCSVPath, err))
	}
	if err := fCSV.Close(); err != nil {
		return 1, cleanTmp(fmt.Errorf("failed to close %s: %w", compareCSVPath, err))
	}

	// Write compare.json
	compOut := CompareOutput{
		Runs: []RunEvidenceInfo{
			{
				Evidence:         evidenceDirs[0],
				RunID:            valManis[0].RunID,
				System:           valManis[0].System,
				DaySeconds:       valManis[0].DaySeconds,
				DaySecondsSource: valManis[0].DaySecondsSource,
			},
			{
				Evidence:         evidenceDirs[1],
				RunID:            valManis[1].RunID,
				System:           valManis[1].System,
				DaySeconds:       valManis[1].DaySeconds,
				DaySecondsSource: valManis[1].DaySecondsSource,
			},
		},
		CheckedFields: CheckedFields{
			ObjectCount:        valCfgs[0].ObjectCount,
			ObjectSize:         valCfgs[0].ObjectSize,
			StorageClasses:     valCfgs[0].StorageClasses,
			TargetStorageClass: valCfgs[0].TargetStorageClass,
			ListIntervalS:      valCfgs[0].ListIntervalS,
			DaySeconds:         valManis[0].DaySeconds,
		},
	}

	jsonBytes, err := json.MarshalIndent(compOut, "", "  ")
	if err != nil {
		return 1, cleanTmp(fmt.Errorf("failed to marshal compare.json: %w", err))
	}
	compareJSONPath := filepath.Join(tmpDir, "compare.json")
	if err := os.WriteFile(compareJSONPath, append(jsonBytes, '\n'), 0o644); err != nil {
		return 1, cleanTmp(fmt.Errorf("failed to write %s: %w", compareJSONPath, err))
	}

	// Swap directory
	oldDir := filepath.Join(parentDir, fmt.Sprintf("%s.old-%d", baseName, pid))
	hasOldOut := false
	if _, err := os.Lstat(outDirClean); err == nil {
		hasOldOut = true
	} else if !errors.Is(err, fs.ErrNotExist) {
		return 1, cleanTmp(fmt.Errorf("failed to stat %s: %w", outDirClean, err))
	}

	if hasOldOut {
		if err := rename(outDirClean, oldDir); err != nil {
			return 1, cleanTmp(fmt.Errorf("failed to rename %s to %s: %w", outDirClean, oldDir, err))
		}
	}

	// Commit point
	if err := rename(tmpDir, outDirClean); err != nil {
		publishErr := fmt.Errorf("failed to publish %s: %w", outDirClean, err)
		if hasOldOut {
			if rollErr := rename(oldDir, outDirClean); rollErr != nil {
				return 1, errors.Join(publishErr, fmt.Errorf("failed to restore backup %s to %s (tmp left at %s): %w", oldDir, outDirClean, tmpDir, rollErr))
			}
		}
		return 1, cleanTmp(publishErr)
	}

	// Post-commit: RemoveAll oldDir
	if hasOldOut {
		if rmErr := removeAll(oldDir); rmErr != nil && !errors.Is(rmErr, fs.ErrNotExist) {
			fmt.Fprintf(os.Stderr, "warning: failed to remove %s: %v\n", oldDir, rmErr)
		}
	}

	return 0, nil
}
