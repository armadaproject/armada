package logging

import (
	"context"
	"fmt"

	"github.com/pkg/errors"
	"github.com/rs/zerolog"
	"go.opentelemetry.io/otel/trace"

	"github.com/armadaproject/armada/internal/common/requestid"
)

// Logger wraps a zerolog.Logger so that the rest of the code doesn't depend directly on zerolog
type Logger struct {
	underlying zerolog.Logger
	// skipCount is the number of wrapper frames between the logging site and this Logger's log methods
	// (Debug, Infof, ...). The caller field is added once, when the event is written, using this count.
	skipCount int
}

// NullLogger is Logger that discards all log lines
var NullLogger = &Logger{
	underlying: zerolog.Nop(),
}

// FromZerolog returns a new Logger backed by the supplied zerolog.Logger
func FromZerolog(l zerolog.Logger) *Logger {
	return &Logger{
		underlying: l,
	}
}

// Debug logs a message at level Debug
func (l *Logger) Debug(args ...any) {
	e := l.underlying.Debug()
	// Don't format the message if the event is going to be filtered out.
	if !e.Enabled() {
		return
	}
	e.Caller(1 + l.skipCount).Msg(fmt.Sprint(args...))
}

// Info logs a message at level Info
func (l *Logger) Info(args ...any) {
	e := l.underlying.Info()
	// Don't format the message if the event is going to be filtered out.
	if !e.Enabled() {
		return
	}
	e.Caller(1 + l.skipCount).Msg(fmt.Sprint(args...))
}

// Warn logs a message at level Warn
func (l *Logger) Warn(args ...any) {
	e := l.underlying.Warn()
	// Don't format the message if the event is going to be filtered out.
	if !e.Enabled() {
		return
	}
	e.Caller(1 + l.skipCount).Msg(fmt.Sprint(args...))
}

// Error logs a message at level Error
func (l *Logger) Error(args ...any) {
	e := l.underlying.Error()
	// Don't format the message if the event is going to be filtered out.
	if !e.Enabled() {
		return
	}
	e.Caller(1 + l.skipCount).Msg(fmt.Sprint(args...))
}

// Panic logs a message at level Panic and panics
func (l *Logger) Panic(args ...any) {
	l.underlying.Panic().Caller(1 + l.skipCount).Msg(fmt.Sprint(args...))
}

// Fatal logs a message at level Fatal and exits the application
func (l *Logger) Fatal(args ...any) {
	l.underlying.Fatal().Caller(1 + l.skipCount).Msg(fmt.Sprint(args...))
}

// Debugf logs a formatted message at level Debug
func (l *Logger) Debugf(format string, args ...interface{}) {
	l.underlying.Debug().Caller(1+l.skipCount).Msgf(format, args...)
}

// Infof logs a formatted message at level Info
func (l *Logger) Infof(format string, args ...interface{}) {
	l.underlying.Info().Caller(1+l.skipCount).Msgf(format, args...)
}

// Warnf logs a formatted message at level Warn
func (l *Logger) Warnf(format string, args ...interface{}) {
	l.underlying.Warn().Caller(1+l.skipCount).Msgf(format, args...)
}

// Errorf logs a formatted message at level Error
func (l *Logger) Errorf(format string, args ...interface{}) {
	l.underlying.Error().Caller(1+l.skipCount).Msgf(format, args...)
}

// Fatalf logs a formatted message at level Fatal and exits the application
func (l *Logger) Fatalf(format string, args ...interface{}) {
	l.underlying.Fatal().Caller(1+l.skipCount).Msgf(format, args...)
}

// WithError returns a new Logger with the error added as a field
func (l *Logger) WithError(err error) *Logger {
	return &Logger{
		underlying: l.underlying.
			With().
			AnErr("error", err).
			Logger(),
		skipCount: l.skipCount,
	}
}

// WithStacktrace returns a new Logger with the error and (if available) the stacktrace added as fields
func (l *Logger) WithStacktrace(err error) *Logger {
	logger := l.WithError(err)

	stackTrace := getStackTrace(err)
	if stackTrace != nil && len(stackTrace) > 0 {
		return logger.WithField("stacktrace", fmt.Sprintf("%v", stackTrace))
	}
	return logger
}

// Walks the error chain via Unwrap() and returns the deepest stacktrace found, i.e. the one
// closest to where the error was originally created. Unwrap() is implemented by stdlib wrappers
// (fmt.Errorf with %w), pkg/errors wrappers and armadaerrors types, so the walk is not stopped
// by a mix of wrapping styles. Will not nest deeper than 10 layers.
func getStackTrace(err error) errors.StackTrace {
	var stackErr stackTracer
	for i := 0; err != nil && i < 10; i++ {
		if st, ok := err.(stackTracer); ok {
			stackErr = st
		}
		err = errors.Unwrap(err)
	}
	if stackErr != nil {
		return stackErr.StackTrace()
	}
	return nil
}

// WithField returns a new Logger with the key-value pair added as a new field
func (l *Logger) WithField(key string, value any) *Logger {
	return &Logger{
		underlying: l.underlying.
			With().
			Interface(key, value).
			Logger(),
		skipCount: l.skipCount,
	}
}

// WithFields returns a new Logger with all key-value pairs in the map added as new fields
func (l *Logger) WithFields(args map[string]any) *Logger {
	event := l.underlying.With()
	for key, value := range args {
		event = event.Interface(key, value)
	}
	return &Logger{
		underlying: event.Logger(),
		skipCount:  l.skipCount,
	}
}

// WithContext returns a new Logger that extracts and adds trace context fields (trace_id, span_id)
// from the provided context. It also preserves the x-request-id if present.
// If no trace context is available or the span is invalid, returns the logger unchanged.
func (l *Logger) WithContext(ctx context.Context) *Logger {
	if ctx == nil {
		return l
	}

	fields := make(map[string]any)

	// Extract trace context from OTel
	span := trace.SpanFromContext(ctx)
	spanCtx := span.SpanContext()
	if spanCtx.IsValid() {
		fields["trace_id"] = spanCtx.TraceID().String()
		fields["span_id"] = spanCtx.SpanID().String()
	}

	// Preserve existing x-request-id if present
	if reqID, ok := requestid.FromContext(ctx); ok {
		fields["x-request-id"] = reqID
	}

	// If no fields were extracted, return the logger unchanged
	if len(fields) == 0 {
		return l
	}

	return l.WithFields(fields)
}

// WithCallerSkip returns a new Logger with the number of callers skipped increased by the skip amount.
// This is needed when building wrappers around the Logger so as to prevent us from always reporting the
// wrapper code as the caller: a wrapper that adds one frame between the logging site and the Logger
// should log through l.WithCallerSkip(1).
func (l *Logger) WithCallerSkip(skip int) *Logger {
	return &Logger{
		underlying: l.underlying,
		skipCount:  l.skipCount + skip,
	}
}

// Unexported but considered part of the stable interface of pkg/errors.
type stackTracer interface {
	StackTrace() errors.StackTrace
}
