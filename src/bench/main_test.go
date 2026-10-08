package main

import (
	"context"
	"testing"

	"github.com/strycks/rgw-tiering-bench/config"
)

func TestCLI_UsageAndValidation(t *testing.T) {
	ctx := context.Background()

	// 1. Empty args -> ExitUsage (2)
	if code := runCLI(ctx, []string{}); code != config.ExitUsage {
		t.Errorf("empty args expected %d, got %d", config.ExitUsage, code)
	}

	// 2. Unknown subcommand -> ExitUsage (2)
	if code := runCLI(ctx, []string{"unknown_command"}); code != config.ExitUsage {
		t.Errorf("unknown command expected %d, got %d", config.ExitUsage, code)
	}

	// 3. Preflight on missing config -> ExitUsage (2)
	if code := runCLI(ctx, []string{"preflight", "--config", "nonexistent.json"}); code != config.ExitUsage {
		t.Errorf("preflight missing config expected %d, got %d", config.ExitUsage, code)
	}

	// 4. Wait missing --run -> ExitUsage (2)
	if code := runCLI(ctx, []string{"wait", "--config", "bench.json", "--until", "settled"}); code != config.ExitUsage {
		t.Errorf("wait missing --run expected %d, got %d", config.ExitUsage, code)
	}

	// 5. Wait invalid --until -> ExitUsage (2)
	if code := runCLI(ctx, []string{"wait", "--config", "bench.json", "--run", "RUN_1", "--until", "invalid"}); code != config.ExitUsage {
		t.Errorf("wait invalid --until expected %d, got %d", config.ExitUsage, code)
	}

	// 6. Export missing --evidence -> ExitUsage (2)
	if code := runCLI(ctx, []string{"export"}); code != config.ExitUsage {
		t.Errorf("export missing --evidence expected %d, got %d", config.ExitUsage, code)
	}

	// 7. Report missing --evidence -> ExitUsage (2)
	if code := runCLI(ctx, []string{"report"}); code != config.ExitUsage {
		t.Errorf("report missing --evidence expected %d, got %d", config.ExitUsage, code)
	}

	// 8. Mark missing --name -> ExitUsage (2)
	if code := runCLI(ctx, []string{"mark", "--config", "bench.json", "--run", "RUN_1"}); code != config.ExitUsage {
		t.Errorf("mark missing --name expected %d, got %d", config.ExitUsage, code)
	}
}
