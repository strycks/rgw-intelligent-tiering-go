package runner

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"sync/atomic"
	"time"
)

const maxInlineStdoutBytes = 1024 * 1024 // 1 MiB

var secretPatterns = []*regexp.Regexp{
	regexp.MustCompile(`(?i)(aws_secret_access_key|warp_secret_key)=([^\s]+)`),
	regexp.MustCompile(`(?i)(secret_key|secret)=([^\s]+)`),
	regexp.MustCompile(`(?i)--secret-key(=|\s+)([^\s]+)`),
	regexp.MustCompile(`(?i)--access-key(=|\s+)([^\s]+)`),
}

// RedactArgv replaces sensitive credential values in argv with [REDACTED].
func RedactArgv(argv []string) []string {
	redacted := make([]string, len(argv))
	for i, arg := range argv {
		res := arg
		for _, pat := range secretPatterns {
			res = pat.ReplaceAllString(res, "$1=[REDACTED]")
		}
		redacted[i] = res
	}
	return redacted
}

type CommandTranscript struct {
	Seq        int64     `json:"seq"`
	Name       string    `json:"name"`
	Argv       []string  `json:"argv"`
	Start      time.Time `json:"start"`
	End        time.Time `json:"end"`
	ExitCode   int       `json:"exit_code"`
	Stdout     string    `json:"stdout,omitempty"`
	StdoutFile string    `json:"stdout_file,omitempty"`
	Stderr     string    `json:"stderr"`
}

type Runner struct {
	evidenceDir string
	seq         atomic.Int64
}

func NewRunner(evidenceDir string) *Runner {
	return &Runner{
		evidenceDir: evidenceDir,
	}
}

type RunResult struct {
	ExitCode int
	Stdout   []byte
	Stderr   []byte
}

type RunOpts struct {
	Env            []string
	Cwd            string
	CaptureStdout  io.Writer // also mirror stdout
	CaptureStderr  io.Writer // also mirror stderr
	Timeout        time.Duration
	AllowExitCodes []int
}

func (r *Runner) Run(ctx context.Context, name string, argv []string, opts ...RunOpts) (*RunResult, error) {
	if len(argv) == 0 {
		return nil, fmt.Errorf("empty command argv")
	}

	var opt RunOpts
	if len(opts) > 0 {
		opt = opts[0]
	}

	seq := r.seq.Add(1)
	start := time.Now().UTC()

	var cmdCtx context.Context = ctx
	var cancel context.CancelFunc
	if opt.Timeout > 0 {
		cmdCtx, cancel = context.WithTimeout(ctx, opt.Timeout)
		defer cancel()
	}

	cmd := exec.CommandContext(cmdCtx, argv[0], argv[1:]...)
	if opt.Cwd != "" {
		cmd.Dir = opt.Cwd
	}
	if len(opt.Env) > 0 {
		cmd.Env = append(os.Environ(), opt.Env...)
	}

	var stdoutBuf, stderrBuf bytes.Buffer
	var stdoutWriter io.Writer = &stdoutBuf
	var stderrWriter io.Writer = &stderrBuf

	if opt.CaptureStdout != nil {
		stdoutWriter = io.MultiWriter(stdoutWriter, opt.CaptureStdout)
	}
	if opt.CaptureStderr != nil {
		stderrWriter = io.MultiWriter(stderrWriter, opt.CaptureStderr)
	}

	cmd.Stdout = stdoutWriter
	cmd.Stderr = stderrWriter

	err := cmd.Run()
	end := time.Now().UTC()

	exitCode := 0
	if err != nil {
		if exitErr, ok := err.(*exec.ExitError); ok {
			exitCode = exitErr.ExitCode()
		} else {
			exitCode = -1
		}
	}

	stdoutBytes := stdoutBuf.Bytes()
	stderrBytes := stderrBuf.Bytes()

	// Write transcript
	transcript := CommandTranscript{
		Seq:      seq,
		Name:     name,
		Argv:     RedactArgv(argv),
		Start:    start,
		End:      end,
		ExitCode: exitCode,
		Stderr:   string(stderrBytes),
	}

	cmdsDir := filepath.Join(r.evidenceDir, "commands")
	if err := os.MkdirAll(cmdsDir, 0o755); err != nil {
		return nil, fmt.Errorf("failed to create commands directory: %w", err)
	}

	baseName := fmt.Sprintf("%03d-%s", seq, name)
	if len(stdoutBytes) > maxInlineStdoutBytes {
		outFile := baseName + ".out"
		outPath := filepath.Join(cmdsDir, outFile)
		if err := os.WriteFile(outPath, stdoutBytes, 0o644); err != nil {
			return nil, fmt.Errorf("failed to write stdout file %s: %w", outPath, err)
		}
		transcript.StdoutFile = outFile
	} else {
		transcript.Stdout = string(stdoutBytes)
	}

	transcriptPath := filepath.Join(cmdsDir, baseName+".json")
	data, errMarshal := json.MarshalIndent(transcript, "", "  ")
	if errMarshal != nil {
		return nil, fmt.Errorf("failed to marshal command transcript: %w", errMarshal)
	}
	if err := os.WriteFile(transcriptPath, data, 0o644); err != nil {
		return nil, fmt.Errorf("failed to write transcript: %w", err)
	}

	res := &RunResult{
		ExitCode: exitCode,
		Stdout:   stdoutBytes,
		Stderr:   stderrBytes,
	}

	if exitCode != 0 {
		isAllowed := false
		for _, allowed := range opt.AllowExitCodes {
			if exitCode == allowed {
				isAllowed = true
				break
			}
		}
		if !isAllowed {
			return res, fmt.Errorf("command %s (seq %d) exited with code %d: %s", name, seq, exitCode, string(stderrBytes))
		}
	}

	return res, nil
}
