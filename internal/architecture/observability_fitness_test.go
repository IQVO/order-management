package architecture

import (
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// Observability standard v2: every binary logs through
// telemetry.WithTraceContext, and every pgxpool is traced by otelpgx.
var (
	jsonHandler = regexp.MustCompile(`slog\.NewJSONHandler\(`)
	wrapped     = regexp.MustCompile(`telemetry\.WithTraceContext\(slog\.NewJSONHandler\(`)
)

func unwrappedLoggers(src string) int {
	return len(jsonHandler.FindAllString(src, -1)) - len(wrapped.FindAllString(src, -1))
}

func untracedPool(src string) bool {
	if strings.Contains(src, "pgxpool.New(") {
		return true
	}
	return strings.Contains(src, "pgxpool.NewWithConfig(") && !strings.Contains(src, "otelpgx.NewTracer()")
}

func TestLoggersCarryTraceContextAndPoolsAreTraced(t *testing.T) {
	for _, root := range []string{"../../cmd", "../../internal"} {
		err := filepath.WalkDir(root, checkObservability(t))
		if err != nil {
			t.Fatal(err)
		}
	}
}

func checkObservability(t *testing.T) fs.WalkDirFunc {
	return func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return err
		}
		b, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		if unwrappedLoggers(string(b)) > 0 {
			t.Errorf("%s: WHAT: slog JSON handler without trace ids. WHY: log lines cannot be joined to traces. FIX: wrap it in telemetry.WithTraceContext(...)", path)
		}
		if untracedPool(string(b)) {
			t.Errorf("%s: WHAT: pgxpool without a tracer. WHY: queries are invisible in traces. FIX: set config.ConnConfig.Tracer = otelpgx.NewTracer() and use pgxpool.NewWithConfig", path)
		}
		return nil
	}
}

func TestObservabilityDetectorsFailOnBadFixtures(t *testing.T) {
	if unwrappedLoggers(`slog.New(slog.NewJSONHandler(os.Stdout, nil))`) == 0 {
		t.Error("an unwrapped handler passed")
	}
	if !untracedPool(`pgxpool.NewWithConfig(ctx, cfg)`) || !untracedPool(`pgxpool.New(ctx, url)`) {
		t.Error("an untraced pool passed")
	}
}
