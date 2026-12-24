package platform

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"net/url"
	"os"
	"runtime/debug"
	"slices"
	"strings"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/trace"
)

const (
	requestTimeout = 5 * time.Second // for everything one request does
	readyTimeout   = 2 * time.Second
	drainTimeout   = 7 * time.Second // for running requests after SIGTERM
)

// Problem is an error the client may read (RFC 9457). Any other error of a handler becomes a 500 that says nothing.
type Problem struct {
	Status int
	Detail string
}

func (p Problem) Error() string { return p.Detail }

// Handle registers a handler that returns its error instead of writing it.
func Handle(mux *http.ServeMux, pattern string, h func(http.ResponseWriter, *http.Request) error) {
	mux.HandleFunc(pattern, func(w http.ResponseWriter, r *http.Request) {
		err := h(w, r)
		if errors.Is(err, context.Canceled) && r.Context().Err() == context.Canceled {
			return // the client hung up: nobody reads an answer, and it is not our failure
		}
		if err != nil {
			writeError(w, r, err)
		}
	})
}

// HandleHealth adds /healthz, which only says that the process answers, and /readyz, which asks what the service cannot
// work without. The container health check uses /healthz, because replacing the container does not repair a database.
func HandleHealth(mux *http.ServeMux, ready func(context.Context) error) {
	ok := func(w http.ResponseWriter) error {
		return WriteJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	}
	Handle(mux, "GET /healthz", func(w http.ResponseWriter, _ *http.Request) error { return ok(w) })
	Handle(mux, "GET /readyz", func(w http.ResponseWriter, r *http.Request) error {
		ctx, cancel := context.WithTimeout(r.Context(), readyTimeout)
		defer cancel()
		if err := ready(ctx); err != nil {
			slog.Warn("not ready", "error", ErrorText(err))
			return Problem{http.StatusServiceUnavailable, "The service is not ready."}
		}
		return ok(w)
	})
}

// Query returns the query parameters and refuses the ones that are not in allowed.
func Query(r *http.Request, allowed ...string) (url.Values, error) {
	values, err := url.ParseQuery(r.URL.RawQuery)
	if err != nil {
		return nil, Problem{http.StatusBadRequest, "The query string is not valid."}
	}
	for name := range values {
		if !slices.Contains(allowed, name) {
			return nil, Problem{http.StatusUnprocessableEntity, fmt.Sprintf("Unknown query parameter %q.", name)}
		}
	}
	return values, nil
}

func WriteJSON(w http.ResponseWriter, status int, v any) error {
	body, err := json.Marshal(v)
	if err != nil {
		return err
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	w.Write(body)
	return nil
}

func writeError(w http.ResponseWriter, r *http.Request, err error) {
	var p Problem
	switch {
	case errors.As(err, &p):
	case isUnavailable(err):
		p = Problem{http.StatusServiceUnavailable, "Try again later."}
	default:
		p.Status = http.StatusInternalServerError
	}
	if p.Status >= 500 && !strings.HasSuffix(r.Pattern, "/readyz") { // which has its own message
		slog.ErrorContext(r.Context(), "request failed", "route", r.Pattern, "status", p.Status, "error", ErrorText(err))
	}
	if sent, ok := w.(*response); ok && sent.status != 0 {
		return // too late to say anything else
	}
	body, _ := json.Marshal(struct {
		Title   string `json:"title"`
		Status  int    `json:"status"`
		Detail  string `json:"detail,omitempty"`
		TraceID string `json:"trace_id,omitempty"`
	}{http.StatusText(p.Status), p.Status, p.Detail, traceID(r.Context())})
	w.Header().Set("Content-Type", "application/problem+json")
	w.WriteHeader(p.Status)
	w.Write(body)
}

func traceID(ctx context.Context) string {
	if span := trace.SpanContextFromContext(ctx); span.IsValid() {
		return span.TraceID().String()
	}
	return ""
}

// Serve starts the HTTP server. The returned function stops it and waits for running requests.
func Serve(addr string, mux *http.ServeMux) (stop func(), err error) {
	listener, err := net.Listen("tcp", addr)
	if err != nil {
		return nil, err
	}
	server := &http.Server{
		Handler:           middleware(mux),
		ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout:       10 * time.Second,
		WriteTimeout:      15 * time.Second,
		IdleTimeout:       time.Minute,
		ErrorLog:          slog.NewLogLogger(slog.Default().Handler(), slog.LevelWarn),
	}
	go func() {
		if err := server.Serve(listener); !errors.Is(err, http.ErrServerClosed) {
			slog.Error("HTTP server failed", "error", err.Error())
			os.Exit(1) // Docker restarts a process that ends, not one that is unhealthy
		}
	}()
	return func() {
		ctx, cancel := context.WithTimeout(context.Background(), drainTimeout)
		defer cancel()
		if err := server.Shutdown(ctx); err != nil {
			slog.Error("requests were cut off", "error", err.Error())
		}
	}, nil
}

// middleware gives every request a time limit and a span, and turns panics and the plain text errors of the mux into
// problems. The span has the route, never the path, the query or the address of the client.
func middleware(mux *http.ServeMux) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, pattern := mux.Handler(r)
		if pattern == "GET /healthz" || pattern == "GET /readyz" { // several per minute, nobody wants their traces
			mux.ServeHTTP(w, r)
			return
		}
		name, attrs := r.Method, []attribute.KeyValue{attribute.String("http.request.method", r.Method)}
		if _, route, ok := strings.Cut(pattern, " "); ok {
			name += " " + route
			attrs = append(attrs, attribute.String("http.route", route))
		}
		ctx, cancel := context.WithTimeout(propagator.Extract(r.Context(), propagation.HeaderCarrier(r.Header)), requestTimeout)
		defer cancel()
		ctx, span := tracer.Start(ctx, name, trace.WithSpanKind(trace.SpanKindServer), trace.WithAttributes(attrs...))
		defer span.End()
		r = r.WithContext(ctx)
		resp := &response{ResponseWriter: w}
		defer func() {
			if v := recover(); v != nil {
				writeError(resp, r, fmt.Errorf("panic: %T\n%s", v, debug.Stack()))
			}
			if resp.status != 0 {
				span.SetAttributes(attribute.Int("http.response.status_code", resp.status))
			}
			if resp.status >= 500 {
				span.SetStatus(codes.Error, "")
			}
		}()
		if pattern == "" {
			refused := &response{ResponseWriter: discard{http.Header{}}}
			mux.ServeHTTP(refused, r)
			if allow := refused.Header().Get("Allow"); allow != "" {
				w.Header().Set("Allow", allow)
			}
			writeError(resp, r, Problem{Status: refused.status})
			return
		}
		mux.ServeHTTP(resp, r)
	})
}

// response remembers the status.
type response struct {
	http.ResponseWriter
	status int
}

func (r *response) WriteHeader(status int) {
	if r.status == 0 {
		r.status = status
	}
	r.ResponseWriter.WriteHeader(status)
}

func (r *response) Write(b []byte) (int, error) {
	if r.status == 0 {
		r.status = http.StatusOK
	}
	return r.ResponseWriter.Write(b)
}

func (r *response) Unwrap() http.ResponseWriter { return r.ResponseWriter } // for http.ResponseController

type discard struct{ header http.Header }

func (d discard) Header() http.Header       { return d.header }
func (discard) Write(b []byte) (int, error) { return len(b), nil }
func (discard) WriteHeader(int)             {}
