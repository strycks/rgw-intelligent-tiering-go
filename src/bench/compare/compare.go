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
	"strings"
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

type benchConfigData struct {
	ObjectCount        any      `json:"object_count"`
	ObjectSize         string   `json:"object_size"`
	StorageClasses     []string `json:"storage_classes"`
	TargetStorageClass string   `json:"target_storage_class"`
	ListIntervalS      any      `json:"list_interval_s"`
}

type manifestData struct {
	RunID            string `json:"run_id"`
	System           string `json:"system"`
	DaySeconds       any    `json:"day_seconds"`
	DaySecondsSource string `json:"day_seconds_source"`
}

// RunCompare executes comparison of two evidence directories per PLAN_v1 §7.2.
// Returns (exitCode, error).
// exitCode = 2 on usage/evidence validation errors.
// exitCode = 1 on mismatched fields.
// exitCode = 0 on success.
func RunCompare(evidenceDirs []string, outDir string) (int, error) {
	if len(evidenceDirs) != 2 {
		return 2, fmt.Errorf("exactly 2 --evidence directories are required, got %d", len(evidenceDirs))
	}
	if strings.TrimSpace(outDir) == "" {
		return 2, errors.New("--out directory is required")
	}

	// Validate outDir: must not exist, or must be empty directory
	fi, err := os.Stat(outDir)
	if err == nil {
		if !fi.IsDir() {
			return 2, fmt.Errorf("--out %s is not a directory", outDir)
		}
		entries, err := os.ReadDir(outDir)
		if err != nil {
			return 2, fmt.Errorf("failed to read --out directory %s: %w", outDir, err)
		}
		if len(entries) > 0 {
			return 2, fmt.Errorf("--out directory %s is not empty", outDir)
		}
	} else if !errors.Is(err, fs.ErrNotExist) {
		return 2, fmt.Errorf("failed to stat --out directory %s: %w", outDir, err)
	}

	var cfgs [2]benchConfigData
	var manis [2]manifestData
	var summaryRows [2][][]string

	for idx, ed := range evidenceDirs {
		// 1. Check settle_summary.csv
		summaryPath := filepath.Join(ed, "graphs", "settle_summary.csv")
		fSum, err := os.Open(summaryPath)
		if err != nil {
			return 2, fmt.Errorf("missing or unreadable settle_summary.csv in %s: %w", ed, err)
		}
		rows, err := csv.NewReader(fSum).ReadAll()
		fSum.Close()
		if err != nil {
			return 2, fmt.Errorf("failed to parse %s: %w", summaryPath, err)
		}
		if len(rows) < 1 {
			return 2, fmt.Errorf("%s is empty", summaryPath)
		}
		summaryRows[idx] = rows

		// 2. Read config/bench.json
		cfgPath := filepath.Join(ed, "config", "bench.json")
		cBytes, err := os.ReadFile(cfgPath)
		if err != nil {
			return 2, fmt.Errorf("failed to read %s: %w", cfgPath, err)
		}
		if err := json.Unmarshal(cBytes, &cfgs[idx]); err != nil {
			return 2, fmt.Errorf("failed to parse %s: %w", cfgPath, err)
		}

		// 3. Read manifest.json
		mPath := filepath.Join(ed, "manifest.json")
		mBytes, err := os.ReadFile(mPath)
		if err != nil {
			return 2, fmt.Errorf("failed to read %s: %w", mPath, err)
		}
		if err := json.Unmarshal(mBytes, &manis[idx]); err != nil {
			return 2, fmt.Errorf("failed to parse %s: %w", mPath, err)
		}
	}

	// Verify checked fields between run 0 and run 1
	var mismatches []string

	if !reflect.DeepEqual(cfgs[0].ObjectCount, cfgs[1].ObjectCount) {
		mismatches = append(mismatches, fmt.Sprintf("object_count: run A=%v, run B=%v", cfgs[0].ObjectCount, cfgs[1].ObjectCount))
	}
	if cfgs[0].ObjectSize != cfgs[1].ObjectSize {
		mismatches = append(mismatches, fmt.Sprintf("object_size: run A=%q, run B=%q", cfgs[0].ObjectSize, cfgs[1].ObjectSize))
	}
	if !reflect.DeepEqual(cfgs[0].StorageClasses, cfgs[1].StorageClasses) {
		mismatches = append(mismatches, fmt.Sprintf("storage_classes: run A=%v, run B=%v", cfgs[0].StorageClasses, cfgs[1].StorageClasses))
	}
	if cfgs[0].TargetStorageClass != cfgs[1].TargetStorageClass {
		mismatches = append(mismatches, fmt.Sprintf("target_storage_class: run A=%q, run B=%q", cfgs[0].TargetStorageClass, cfgs[1].TargetStorageClass))
	}
	if !reflect.DeepEqual(cfgs[0].ListIntervalS, cfgs[1].ListIntervalS) {
		mismatches = append(mismatches, fmt.Sprintf("list_interval_s: run A=%v, run B=%v", cfgs[0].ListIntervalS, cfgs[1].ListIntervalS))
	}
	if !reflect.DeepEqual(manis[0].DaySeconds, manis[1].DaySeconds) {
		mismatches = append(mismatches, fmt.Sprintf("day_seconds: run A=%v, run B=%v", manis[0].DaySeconds, manis[1].DaySeconds))
	}

	if len(mismatches) > 0 {
		return 1, fmt.Errorf("incompatible benchmark runs:\n  %s", strings.Join(mismatches, "\n  "))
	}

	// Prepare atomic write
	outDirClean := filepath.Clean(outDir)
	parentDir := filepath.Dir(outDirClean)
	if err := os.MkdirAll(parentDir, 0o755); err != nil {
		return 1, fmt.Errorf("failed to create parent directory %s: %w", parentDir, err)
	}

	tmpDir := filepath.Join(parentDir, fmt.Sprintf(".compare.tmp-%d", os.Getpid()))
	if err := os.RemoveAll(tmpDir); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return 1, fmt.Errorf("failed to clean tmp dir %s: %w", tmpDir, err)
	}
	if err := os.MkdirAll(tmpDir, 0o755); err != nil {
		return 1, fmt.Errorf("failed to create tmp dir %s: %w", tmpDir, err)
	}
	defer func() {
		os.RemoveAll(tmpDir)
	}()

	// Write compare.csv
	compareCSVPath := filepath.Join(tmpDir, "compare.csv")
	fCSV, err := os.Create(compareCSVPath)
	if err != nil {
		return 1, fmt.Errorf("failed to create %s: %w", compareCSVPath, err)
	}
	wCSV := csv.NewWriter(fCSV)

	// Write header from run 0
	if err := wCSV.Write(summaryRows[0][0]); err != nil {
		fCSV.Close()
		return 1, fmt.Errorf("failed to write header to %s: %w", compareCSVPath, err)
	}
	// Write data rows from run 0
	for _, row := range summaryRows[0][1:] {
		if err := wCSV.Write(row); err != nil {
			fCSV.Close()
			return 1, fmt.Errorf("failed to write row to %s: %w", compareCSVPath, err)
		}
	}
	// Write data rows from run 1
	for _, row := range summaryRows[1][1:] {
		if err := wCSV.Write(row); err != nil {
			fCSV.Close()
			return 1, fmt.Errorf("failed to write row to %s: %w", compareCSVPath, err)
		}
	}
	wCSV.Flush()
	if err := wCSV.Error(); err != nil {
		fCSV.Close()
		return 1, fmt.Errorf("failed to flush %s: %w", compareCSVPath, err)
	}
	if err := fCSV.Close(); err != nil {
		return 1, fmt.Errorf("failed to close %s: %w", compareCSVPath, err)
	}

	// Write compare.json
	compOut := CompareOutput{
		Runs: []RunEvidenceInfo{
			{
				Evidence:         evidenceDirs[0],
				RunID:            manis[0].RunID,
				System:           manis[0].System,
				DaySeconds:       manis[0].DaySeconds,
				DaySecondsSource: manis[0].DaySecondsSource,
			},
			{
				Evidence:         evidenceDirs[1],
				RunID:            manis[1].RunID,
				System:           manis[1].System,
				DaySeconds:       manis[1].DaySeconds,
				DaySecondsSource: manis[1].DaySecondsSource,
			},
		},
		CheckedFields: CheckedFields{
			ObjectCount:        cfgs[0].ObjectCount,
			ObjectSize:         cfgs[0].ObjectSize,
			StorageClasses:     cfgs[0].StorageClasses,
			TargetStorageClass: cfgs[0].TargetStorageClass,
			ListIntervalS:      cfgs[0].ListIntervalS,
			DaySeconds:         manis[0].DaySeconds,
		},
	}

	jsonBytes, err := json.MarshalIndent(compOut, "", "  ")
	if err != nil {
		return 1, fmt.Errorf("failed to marshal compare.json: %w", err)
	}
	compareJSONPath := filepath.Join(tmpDir, "compare.json")
	if err := os.WriteFile(compareJSONPath, append(jsonBytes, '\n'), 0o644); err != nil {
		return 1, fmt.Errorf("failed to write %s: %w", compareJSONPath, err)
	}

	// Commit atomically:
	// If outDir already exists (was empty directory), move contents into it
	if fi != nil && fi.IsDir() {
		if err := os.Rename(compareCSVPath, filepath.Join(outDirClean, "compare.csv")); err != nil {
			return 1, fmt.Errorf("failed to move compare.csv to %s: %w", outDirClean, err)
		}
		if err := os.Rename(compareJSONPath, filepath.Join(outDirClean, "compare.json")); err != nil {
			return 1, fmt.Errorf("failed to move compare.json to %s: %w", outDirClean, err)
		}
	} else {
		if err := os.Rename(tmpDir, outDirClean); err != nil {
			return 1, fmt.Errorf("failed to publish %s: %w", outDirClean, err)
		}
	}

	return 0, nil
}
