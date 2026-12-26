package errdesc

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

type quotingPgError struct{}

func (quotingPgError) Error() string    { return `invalid input syntax: "s3cret"` }
func (quotingPgError) SQLState() string { return "22P02" }

func TestReplaceAttrRedactsErrorAttrs(t *testing.T) {
	sinks := map[string]error{
		"database": fmt.Errorf("sweep: %w", quotingPgError{}),
		"upstream": fmt.Errorf("poll: %w", &url.Error{Op: "Get", URL: "http://host/x?q=s3cret", Err: errors.New("refused")}),
	}
	for name, err := range sinks {
		var out bytes.Buffer
		log := slog.New(slog.NewJSONHandler(&out, &slog.HandlerOptions{ReplaceAttr: ReplaceAttr}))
		log.ErrorContext(context.Background(), "failed", "error", err)
		log.With("err", err).Warn("retrying", slog.Any("panic", err), "attempt", 1)
		if got := out.String(); strings.Contains(got, "s3cret") || !strings.Contains(got, `"attempt":1`) {
			t.Errorf("%s: %s", name, got)
		}
	}
}

// Every binary's handler must carry ReplaceAttr, or its raw err attrs leak.
func TestEveryLogHandlerRedactsErrors(t *testing.T) {
	handlers := 0
	err := filepath.WalkDir("../../../cmd", func(path string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() || !strings.HasSuffix(path, ".go") || strings.HasSuffix(path, "_test.go") {
			return err
		}
		src, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		n := strings.Count(string(src), "slog.NewJSONHandler(") + strings.Count(string(src), "slog.NewTextHandler(")
		handlers += n
		if strings.Count(string(src), "ReplaceAttr: errdesc.ReplaceAttr") != n {
			t.Errorf("%s: a log handler without ReplaceAttr: errdesc.ReplaceAttr", path)
		}
		return nil
	})
	if err != nil || handlers == 0 {
		t.Fatalf("walked %d handlers: %v", handlers, err)
	}
}
