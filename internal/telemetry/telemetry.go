// Package telemetry provides the deliberately small tracing boundary used by services.
package telemetry

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"strconv"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/stdout/stdouttrace"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"
)

// Config controls local OpenTelemetry tracing. Tracing is off unless explicitly enabled.
type Config struct {
	Enabled     bool
	ServiceName string
}

// TraceHandler adds trace and correlation IDs to structured logs when the context
// carries a valid span. Contexts without tracing remain unchanged.
func TraceHandler(next slog.Handler) slog.Handler { return traceHandler{next: next} }

type traceHandler struct{ next slog.Handler }

func (h traceHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return h.next.Enabled(ctx, level)
}

func (h traceHandler) Handle(ctx context.Context, record slog.Record) error {
	spanContext := trace.SpanContextFromContext(ctx)
	if spanContext.IsValid() {
		traceID := spanContext.TraceID().String()
		record.AddAttrs(slog.String("trace_id", traceID), slog.String("correlation_id", traceID))
	}
	return h.next.Handle(ctx, record)
}

func (h traceHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return traceHandler{next: h.next.WithAttrs(attrs)}
}

func (h traceHandler) WithGroup(name string) slog.Handler {
	return traceHandler{next: h.next.WithGroup(name)}
}

// Traceparent injects the current W3C trace context for a Kafka record header.
func Traceparent(ctx context.Context) string {
	carrier := propagation.MapCarrier{}
	propagation.TraceContext{}.Inject(ctx, carrier)
	return carrier.Get("traceparent")
}

// ContextWithTraceparent extracts W3C trace context received in a Kafka header.
func ContextWithTraceparent(ctx context.Context, traceparent string) context.Context {
	return propagation.TraceContext{}.Extract(ctx, propagation.MapCarrier{"traceparent": traceparent})
}

// ConfigFromEnv reads the shared service tracing configuration.
func ConfigFromEnv(serviceName string) (Config, error) {
	enabled, err := strconv.ParseBool(os.Getenv("SIGNALFORGE_OTEL_ENABLED"))
	if os.Getenv("SIGNALFORGE_OTEL_ENABLED") == "" {
		enabled = false
		err = nil
	}
	if err != nil {
		return Config{}, fmt.Errorf("parse SIGNALFORGE_OTEL_ENABLED: %w", err)
	}
	return Config{Enabled: enabled, ServiceName: serviceName}, nil
}

// Runtime owns the provider lifecycle. Call Shutdown during graceful service shutdown.
type Runtime struct {
	TracerProvider trace.TracerProvider
	Shutdown       func(context.Context) error
}

// NewRuntime makes an opt-in provider. A nil exporter uses newline-delimited stdout
// output, which is suitable for local development; tests inject an in-memory exporter.
func NewRuntime(config Config, exporter sdktrace.SpanExporter) (*Runtime, error) {
	if !config.Enabled {
		return &Runtime{TracerProvider: noop.NewTracerProvider(), Shutdown: func(context.Context) error { return nil }}, nil
	}
	if exporter == nil {
		var err error
		exporter, err = stdouttrace.New(stdouttrace.WithWriter(os.Stdout), stdouttrace.WithoutTimestamps())
		if err != nil {
			return nil, fmt.Errorf("create stdout trace exporter: %w", err)
		}
	}
	provider := sdktrace.NewTracerProvider(
		sdktrace.WithSyncer(exporter),
		sdktrace.WithResource(resource.NewWithAttributes("", attribute.String("service.name", config.ServiceName))),
	)
	return &Runtime{TracerProvider: provider, Shutdown: provider.Shutdown}, nil
}
