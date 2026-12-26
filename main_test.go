package main

import (
	"maps"
	"slices"
	"strings"
	"testing"

	platform "github.com/chienhalan5000-ecm/go-platform"

	"github.com/chienhalan5000-ecm/search/internal/inbox"
)

// Only the sample may depend on APP_ENV. A real event that is handled in dev alone would be skipped in production.
func TestProductionHandlesEverythingButTheSample(t *testing.T) {
	production, dev := handlers(&platform.Config{Env: "production"}), handlers(&platform.Config{Env: "dev"})
	if production == nil {
		t.Error("production has no map to add a handler to")
	}
	maps.DeleteFunc(dev, func(typ string, _ inbox.Handler) bool { return strings.Contains(typ, ".dev.") })
	want, got := slices.Sorted(maps.Keys(dev)), slices.Sorted(maps.Keys(production))
	if !slices.Equal(got, want) {
		t.Errorf("production handles %v, want %v", got, want)
	}
}
