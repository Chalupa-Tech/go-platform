package telemetry

import (
	"context"
	"log/slog"
	"testing"
)

func initForTest(t *testing.T, opts ...InitOption) {
	t.Helper()
	prev := slog.Default()
	t.Cleanup(func() { slog.SetDefault(prev) })
	shutdown, err := Init(context.Background(), "test-service", "v0.0.0", opts...)
	if err != nil {
		t.Fatalf("Init: %v", err)
	}
	t.Cleanup(shutdown)
}

func TestInitDefaultLevelIsInfo(t *testing.T) {
	initForTest(t)
	ctx := context.Background()
	if !slog.Default().Enabled(ctx, slog.LevelInfo) {
		t.Fatal("Info is disabled by default")
	}
	if slog.Default().Enabled(ctx, slog.LevelDebug) {
		t.Fatal("Debug is enabled by default")
	}
}

func TestInitWithLogLevel(t *testing.T) {
	initForTest(t, WithLogLevel(slog.LevelWarn))
	ctx := context.Background()
	if slog.Default().Enabled(ctx, slog.LevelInfo) {
		t.Fatal("Info is enabled at level Warn")
	}
	if !slog.Default().Enabled(ctx, slog.LevelWarn) {
		t.Fatal("Warn is disabled at level Warn")
	}
}

func TestInitLevelVarChangesAtRuntime(t *testing.T) {
	var lv slog.LevelVar
	lv.Set(slog.LevelError)
	initForTest(t, WithLogLevel(&lv))
	ctx := context.Background()
	if slog.Default().Enabled(ctx, slog.LevelWarn) {
		t.Fatal("Warn is enabled at level Error")
	}
	lv.Set(slog.LevelDebug)
	if !slog.Default().Enabled(ctx, slog.LevelDebug) {
		t.Fatal("Debug is disabled after lowering the LevelVar")
	}
}
