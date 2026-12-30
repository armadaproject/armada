package repository

import (
	"context"
	"strings"
	"time"

	log "github.com/armadaproject/armada/internal/common/logging"
)

func logQueryDebug(user string, query *Query, description string) {
	log.
		WithField("user", user).
		WithField("query", removeNewlinesAndTabs(query.Sql)).
		WithField("values", query.Args).
		Debug(description)
}

func logQueryError(user string, query *Query, description string, duration time.Duration, err error) {
	log.
		WithError(err).
		WithField("user", user).
		WithField("query", removeNewlinesAndTabs(query.Sql)).
		WithField("values", query.Args).
		WithField("duration", duration).
		Errorf("Error executing %s query", description)
}

// slowQueryLoggingDisabledKey is a context key used to suppress slow query
// log messages. This is useful for load testing tools (e.g. Broadside) where
// slow queries are expected and the warnings are noise.
type slowQueryLoggingDisabledKey struct{}

// ContextWithSlowQueryLoggingDisabled returns a child context that suppresses
// slow query log messages from the lookout repository query functions.
func ContextWithSlowQueryLoggingDisabled(ctx context.Context) context.Context {
	return context.WithValue(ctx, slowQueryLoggingDisabledKey{}, struct{}{})
}

func logSlowQuery(ctx context.Context, user string, query *Query, description string, duration time.Duration) {
	if ctx.Value(slowQueryLoggingDisabledKey{}) != nil {
		return
	}
	if duration > 5*time.Second {
		log.
			WithField("user", user).
			WithField("query", removeNewlinesAndTabs(query.Sql)).
			WithField("values", query.Args).
			WithField("duration", duration).
			Infof("Slow %s query detected", description)
	}
}

func removeNewlinesAndTabs(s string) string {
	return strings.ReplaceAll(strings.ReplaceAll(s, "\n", " "), "\t", "")
}
