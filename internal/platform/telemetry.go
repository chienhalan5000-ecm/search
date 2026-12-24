package platform

import (
	"context"
	"log/slog"
	"os"
	"time"

	"go.opentelemetry.io/otel"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/exporters/otlp/otlpmetric/otlpmetrichttp"
	"go.opentelemetry.io/otel/exporters/otlp/otlptrace/otlptracehttp"
	"go.opentelemetry.io/otel/propagation"
	sdkmetric "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
)

const flushTimeout = 500 * time.Millisecond

var (
	tracer     = otel.Tracer("ecm/platform")
	propagator = propagation.TraceContext{}
)

// StartTelemetry sets the default logger and sends traces and metrics to OTEL_EXPORTER_OTLP_ENDPOINT. The exporters work
// in the background with a bounded queue, so a missing collector costs data but never a request.
func StartTelemetry(cfg *Config) (flush func(), err error) {
	slog.SetDefault(slog.New(traceHandler{slog.NewJSONHandler(os.Stdout, nil)}).With("service", cfg.Service))
	otel.SetErrorHandler(otel.ErrorHandlerFunc(func(err error) { slog.Warn("telemetry", "error", err.Error()) }))

	ctx := context.Background()
	spans, err := otlptracehttp.New(ctx, otlptracehttp.WithTimeout(3*time.Second))
	if err != nil {
		return nil, err
	}
	metrics, err := otlpmetrichttp.New(ctx, otlpmetrichttp.WithTimeout(3*time.Second))
	if err != nil {
		return nil, err
	}
	// resource.Default has the service name from OTEL_SERVICE_NAME.
	res, err := resource.Merge(resource.Default(),
		resource.NewSchemaless(attribute.String("deployment.environment.name", cfg.Env)))
	if err != nil {
		return nil, err
	}
	traces := sdktrace.NewTracerProvider(sdktrace.WithResource(res), sdktrace.WithBatcher(spans))
	meters := sdkmetric.NewMeterProvider(sdkmetric.WithResource(res),
		sdkmetric.WithReader(sdkmetric.NewPeriodicReader(metrics)))
	otel.SetTracerProvider(traces)
	otel.SetMeterProvider(meters)
	return func() {
		ctx, cancel := context.WithTimeout(ctx, flushTimeout)
		defer cancel()
		traces.Shutdown(ctx)
		meters.Shutdown(ctx)
	}, nil
}

// traceHandler adds trace_id and span_id to every log call that gets a context with a span.
type traceHandler struct{ slog.Handler }

func (h traceHandler) Handle(ctx context.Context, r slog.Record) error {
	if span := trace.SpanContextFromContext(ctx); span.IsValid() {
		r.AddAttrs(slog.String("trace_id", span.TraceID().String()), slog.String("span_id", span.SpanID().String()))
	}
	return h.Handler.Handle(ctx, r)
}

func (h traceHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	return traceHandler{h.Handler.WithAttrs(attrs)}
}

func (h traceHandler) WithGroup(name string) slog.Handler {
	return traceHandler{h.Handler.WithGroup(name)}
}
