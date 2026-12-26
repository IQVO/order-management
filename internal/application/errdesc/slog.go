package errdesc

import "log/slog"

// ReplaceAttr is the slog.HandlerOptions.ReplaceAttr of every logger of this
// service: an error value is logged through Safe, so a sink that passes err as
// it is (startup, consumers, relay, sweeper, background jobs, panics) cannot
// log what the error quotes.
func ReplaceAttr(_ []string, a slog.Attr) slog.Attr {
	if a.Value.Kind() != slog.KindAny {
		return a
	}
	if err, ok := a.Value.Any().(error); ok {
		return slog.String(a.Key, Safe(err))
	}
	return a
}
