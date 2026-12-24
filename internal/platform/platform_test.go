package platform

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// Everything else is tested from outside, on the running service (package main). These cases need code that misbehaves.

func TestPanicInAnEventHandlerIsAnError(t *testing.T) {
	handler := func(context.Context, pgx.Tx, Event) (bool, error) { panic("0901234567") }
	_, err := call(t.Context(), handler, nil, Event{})
	if err == nil || strings.Contains(err.Error(), "0901234567") {
		t.Errorf("error %v, want one that does not quote the panic", err)
	}
}

func TestPanicInAnHTTPHandlerIsAProblem(t *testing.T) {
	mux := http.NewServeMux()
	Handle(mux, "GET /panic", func(http.ResponseWriter, *http.Request) error { panic(canary) })
	var log bytes.Buffer
	defer slog.SetDefault(slog.Default())
	slog.SetDefault(slog.New(slog.NewJSONHandler(&log, nil)))
	w := httptest.NewRecorder()
	middleware(mux).ServeHTTP(w, httptest.NewRequest("GET", "/panic", nil))
	var got struct{ Status int }
	if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil || w.Code != 500 || got.Status != 500 || strings.Contains(w.Body.String(), canary) {
		t.Errorf("%d %s", w.Code, w.Body)
	}
	if !strings.Contains(log.String(), "panic: string") || strings.Contains(log.String(), canary) {
		t.Errorf("the log must have the type of the panic and not its value: %s", &log)
	}
}

func TestErrorTextHidesRefusedValues(t *testing.T) {
	refused := &pgconn.PgError{Code: "22P02", Message: `invalid input syntax for type integer: "0901234567"`}
	if got := ErrorText(errors.Join(refused)); strings.Contains(got, "0901234567") || !strings.Contains(got, "22P02") {
		t.Error(got)
	}
}

func TestDecodeAcceptsNewFields(t *testing.T) {
	var into struct{ ID int }
	if err := (Event{payload: []byte(`{"id":1,"added_later":true}`)}).Decode(&into); err != nil || into.ID != 1 {
		t.Error(into, err)
	}
}
