package secret

import (
	"bufio"
	"bytes"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"

	"github.com/klauspost/compress/zstd"
)

type SecretHit struct {
	FilePath  string `json:"file_path"`
	LineNum   int    `json:"line_num"`
	PatternID string `json:"pattern_id"`
}

type UnscannableFile struct {
	FilePath string `json:"file_path"`
	Reason   string `json:"reason"`
}

type PatternDef struct {
	ID    string
	Regex *regexp.Regexp
}

var defaultPatterns = []PatternDef{
	{ID: "AWS_ACCESS_KEY_ID", Regex: regexp.MustCompile(`AKIA[0-9A-Z]{16}`)},
	{ID: "AWS_SECRET_ACCESS_KEY_WORD", Regex: regexp.MustCompile(`(?i)aws_secret_access_key`)},
	{ID: "AWS_SECRET_ACCESS_KEY_ENV", Regex: regexp.MustCompile(`AWS_SECRET_ACCESS_KEY=`)},
	{ID: "CEPHX_KEY", Regex: regexp.MustCompile(`key\s*=\s*[A-Za-z0-9+/]{38,}==`)},
	{ID: "CLIENT_KEYRING_HEADER", Regex: regexp.MustCompile(`\[client\.[^\]]+\]`)},
	{ID: "PRIVATE_KEY", Regex: regexp.MustCompile(`BEGIN [A-Z0-9_\- ]*PRIVATE KEY`)},
}

// Scanner scans files and directories for sensitive credentials without leaking matched content.
type Scanner struct {
	patterns   []PatternDef
	envSecrets []string
}

func NewScanner() *Scanner {
	var secrets []string
	if sk := os.Getenv("AWS_SECRET_ACCESS_KEY"); sk != "" {
		secrets = append(secrets, sk)
	}
	for _, env := range os.Environ() {
		parts := strings.SplitN(env, "=", 2)
		if len(parts) == 2 {
			k := parts[0]
			v := parts[1]
			if v == "" {
				continue
			}
			upper := strings.ToUpper(k)
			if upper == "AWS_SECRET_ACCESS_KEY" {
				continue
			}
			if strings.Contains(upper, "SECRET") || strings.Contains(upper, "PASSWORD") || strings.Contains(upper, "KEYRING") {
				secrets = append(secrets, v)
			}
		}
	}
	return &Scanner{
		patterns:   defaultPatterns,
		envSecrets: secrets,
	}
}

func (s *Scanner) AddEnvSecret(val string) {
	if val != "" {
		s.envSecrets = append(s.envSecrets, val)
	}
}

// ScanFile scans an individual file, decompressing zstd if needed.
func (s *Scanner) ScanFile(filePath string) ([]SecretHit, []UnscannableFile, error) {
	base := filepath.Base(filePath)
	lower := strings.ToLower(base)

	// Unsupported archives per FIX_v2 §2.1
	if strings.HasSuffix(lower, ".gz") || strings.HasSuffix(lower, ".tgz") || strings.HasSuffix(lower, ".tar") ||
		strings.HasSuffix(lower, ".zip") || strings.HasSuffix(lower, ".xz") || strings.HasSuffix(lower, ".bz2") {
		return nil, []UnscannableFile{{FilePath: filePath, Reason: "unsupported archive format"}}, nil
	}

	if strings.HasSuffix(lower, ".zst") {
		f, err := os.Open(filePath)
		if err != nil {
			return nil, []UnscannableFile{{FilePath: filePath, Reason: err.Error()}}, nil
		}
		defer f.Close()

		var magic [4]byte
		n, err := io.ReadFull(f, magic[:])
		if err != nil || n < 4 || magic[0] != 0x28 || magic[1] != 0xb5 || magic[2] != 0x2f || magic[3] != 0xfd {
			return nil, []UnscannableFile{{FilePath: filePath, Reason: "bad zstd magic"}}, nil
		}

		if _, err := f.Seek(0, io.SeekStart); err != nil {
			return nil, []UnscannableFile{{FilePath: filePath, Reason: err.Error()}}, nil
		}

		zr, err := zstd.NewReader(f)
		if err != nil {
			return nil, []UnscannableFile{{FilePath: filePath, Reason: "zstd decompression failed"}}, nil
		}
		defer zr.Close()

		hits, unscannables, scanErr := s.scanReader(zr, filePath, true)
		if scanErr != nil {
			return nil, nil, scanErr
		}
		return hits, unscannables, nil
	}

	// Regular file
	f, err := os.Open(filePath)
	if err != nil {
		return nil, []UnscannableFile{{FilePath: filePath, Reason: err.Error()}}, nil
	}
	defer f.Close()

	hits, unscannables, scanErr := s.scanReader(f, filePath, false)
	if scanErr != nil {
		return nil, nil, scanErr
	}
	return hits, unscannables, nil
}

func (s *Scanner) scanReader(r io.Reader, filePath string, isZstd bool) ([]SecretHit, []UnscannableFile, error) {
	var hits []SecretHit
	scanner := bufio.NewScanner(r)
	buf := make([]byte, 64*1024)
	scanner.Buffer(buf, 16*1024*1024)
	lineNum := 0

	isCephLog := strings.Contains(filePath, "ceph") && (strings.HasSuffix(filePath, ".log") || strings.Contains(filePath, "ceph-"))

	for scanner.Scan() {
		lineNum++
		lineBytes := scanner.Bytes()

		// 1. Check exact match for env secrets (any length > 0)
		for _, sec := range s.envSecrets {
			if sec != "" && bytes.Contains(lineBytes, []byte(sec)) {
				hits = append(hits, SecretHit{
					FilePath:  filePath,
					LineNum:   lineNum,
					PatternID: "ENV_SECRET_EXACT_MATCH",
				})
			}
		}

		// 2. Check regex patterns
		for _, pat := range s.patterns {
			if pat.ID == "CLIENT_KEYRING_HEADER" && isCephLog {
				continue
			}
			if pat.Regex.Match(lineBytes) {
				hits = append(hits, SecretHit{
					FilePath:  filePath,
					LineNum:   lineNum,
					PatternID: pat.ID,
				})
			}
		}
	}

	if err := scanner.Err(); err != nil {
		if errors.Is(err, bufio.ErrTooLong) {
			return nil, []UnscannableFile{{FilePath: filePath, Reason: "line exceeds 16 MiB"}}, nil
		}
		if isZstd {
			return nil, []UnscannableFile{{FilePath: filePath, Reason: "zstd decompression failed"}}, nil
		}
		return nil, []UnscannableFile{{FilePath: filePath, Reason: fmt.Sprintf("read error: %v", err)}}, nil
	}
	return hits, nil, nil
}

// ScanDir walks the directory and scans every file, skipping exemptPaths.
// exemptPaths are matched relative to dirPath exactly.
func (s *Scanner) ScanDir(dirPath string, exemptPaths []string) ([]SecretHit, []UnscannableFile, error) {
	var allHits []SecretHit
	var allUnscannable []UnscannableFile

	exemptMap := make(map[string]bool)
	for _, p := range exemptPaths {
		exemptMap[filepath.ToSlash(filepath.Clean(p))] = true
	}

	err := filepath.WalkDir(dirPath, func(path string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			if d.Name() == ".git" {
				return filepath.SkipDir
			}
			return nil
		}
		rel, err := filepath.Rel(dirPath, path)
		if err != nil {
			return err
		}
		relSlash := filepath.ToSlash(filepath.Clean(rel))
		if exemptMap[relSlash] {
			return nil
		}

		hits, unscannable, scanErr := s.ScanFile(path)
		if scanErr != nil {
			return scanErr
		}
		allHits = append(allHits, hits...)
		allUnscannable = append(allUnscannable, unscannable...)
		return nil
	})
	return allHits, allUnscannable, err
}

// FormatHits formats hits into `<file>:<line>:<pattern id>` without printing secret content.
func FormatHits(hits []SecretHit) []string {
	var res []string
	for _, h := range hits {
		res = append(res, fmt.Sprintf("%s:%d:%s", h.FilePath, h.LineNum, h.PatternID))
	}
	return res
}

// FormatViolations formats hits and unscannable files without printing secret content.
func FormatViolations(hits []SecretHit, unscannables []UnscannableFile) []string {
	var res []string
	for _, h := range hits {
		res = append(res, fmt.Sprintf("%s:%d:%s", h.FilePath, h.LineNum, h.PatternID))
	}
	for _, u := range unscannables {
		res = append(res, fmt.Sprintf("%s:unscannable:%s", u.FilePath, u.Reason))
	}
	return res
}
