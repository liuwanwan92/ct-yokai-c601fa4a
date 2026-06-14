package fxcore_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/ankorstore/yokai/config"
	"github.com/ankorstore/yokai/fxcore"
	"github.com/ankorstore/yokai/fxcore/testdata/lifecycle"
	"github.com/ankorstore/yokai/fxcore/testdata/probes"
	"github.com/ankorstore/yokai/fxhealthcheck"
	"github.com/ankorstore/yokai/healthcheck"
	"github.com/ankorstore/yokai/log/logtest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/fx"
)

type failingDep struct{}

func TestLifecycle_ConstructionError(t *testing.T) {
	t.Setenv("APP_CONFIG_PATH", "testdata/config")
	t.Setenv("APP_ENV", "test")
	t.Setenv("MODULES_CORE_SERVER_EXPOSE", "false")

	app := fxcore.NewBootstrapper().BootstrapApp(
		fx.Provide(func() (*failingDep, error) {
			return nil, fmt.Errorf("config assembly failed: missing required field")
		}),
		fx.Invoke(func(*failingDep) {}),
	)

	require.Error(t, app.Err())
	assert.Contains(t, app.Err().Error(), "config assembly failed")
}

func TestLifecycle_StartupFailure_ProbeStateGap(t *testing.T) {
	t.Setenv("APP_CONFIG_PATH", "testdata/config")
	t.Setenv("APP_ENV", "test")
	t.Setenv("MODULES_CORE_SERVER_EXPOSE", "false")

	var checker *healthcheck.Checker

	app := fxcore.NewBootstrapper().BootstrapApp(
		fxhealthcheck.AsCheckerProbe(probes.NewSuccessProbe, healthcheck.Startup),
		fx.Invoke(func(lc fx.Lifecycle) {
			lc.Append(fx.Hook{
				OnStart: func(ctx context.Context) error {
					return fmt.Errorf("simulated service startup failure")
				},
			})
		}),
		fx.Populate(&checker),
	)

	require.NoError(t, app.Err(), "DI construction should succeed")

	result := checker.Check(context.Background(), healthcheck.Startup)
	assert.True(t, result.Success, "probe reports success before Start — the probe is stateless and unaware of lifecycle")

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err := app.Start(ctx)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "simulated service startup failure")

	result = checker.Check(context.Background(), healthcheck.Startup)
	assert.True(t, result.Success, "probe still reports success after failed Start — this is the gap that startup-aware probes must close")
}

func TestLifecycle_StartupFailure_WithStartupAwareProbe(t *testing.T) {
	t.Setenv("APP_CONFIG_PATH", "testdata/config")
	t.Setenv("APP_ENV", "test")
	t.Setenv("MODULES_CORE_SERVER_EXPOSE", "false")

	toggleProbe := probes.NewToggleProbe()
	toggleProbe.SetSuccess(false, "not yet started")

	var checker *healthcheck.Checker

	app := fxcore.NewBootstrapper().BootstrapApp(
		fx.Invoke(func(c *healthcheck.Checker) {
			c.RegisterProbe(toggleProbe, healthcheck.Startup)
		}),
		fx.Invoke(func(lc fx.Lifecycle) {
			lc.Append(fx.Hook{
				OnStart: func(ctx context.Context) error {
					return fmt.Errorf("critical service unavailable")
				},
			})
		}),
		fx.Invoke(func(lc fx.Lifecycle) {
			lc.Append(fx.Hook{
				OnStart: func(ctx context.Context) error {
					toggleProbe.SetSuccess(true, "started")
					return nil
				},
			})
		}),
		fx.Populate(&checker),
	)

	require.NoError(t, app.Err())

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err := app.Start(ctx)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "critical service unavailable")

	result := checker.Check(context.Background(), healthcheck.Startup)
	assert.False(t, result.Success, "startup-aware probe correctly reflects failed startup")
	assert.Equal(t, "not yet started", result.ProbesResults["toggleProbe"].Message)
}

func TestLifecycle_PartialStartup_RollbackOrder(t *testing.T) {
	t.Setenv("APP_CONFIG_PATH", "testdata/config")
	t.Setenv("APP_ENV", "test")
	t.Setenv("MODULES_CORE_SERVER_EXPOSE", "false")

	tracker := lifecycle.NewTracker()

	app := fxcore.NewBootstrapper().BootstrapApp(
		fx.Supply(tracker),
		fx.Invoke(func(lc fx.Lifecycle, tr *lifecycle.Tracker) {
			lc.Append(fx.Hook{
				OnStart: func(ctx context.Context) error {
					tr.Record("componentA", "started")
					return nil
				},
				OnStop: func(ctx context.Context) error {
					tr.Record("componentA", "stopped")
					return nil
				},
			})
		}),
		fx.Invoke(func(lc fx.Lifecycle, tr *lifecycle.Tracker) {
			lc.Append(fx.Hook{
				OnStart: func(ctx context.Context) error {
					tr.Record("componentB", "started")
					return nil
				},
				OnStop: func(ctx context.Context) error {
					tr.Record("componentB", "stopped")
					return nil
				},
			})
		}),
		fx.Invoke(func(lc fx.Lifecycle, tr *lifecycle.Tracker) {
			lc.Append(fx.Hook{
				OnStart: func(ctx context.Context) error {
					tr.Record("componentC", "start-attempted")
					return fmt.Errorf("componentC startup failure")
				},
				OnStop: func(ctx context.Context) error {
					tr.Record("componentC", "stopped")
					return nil
				},
			})
		}),
	)

	require.NoError(t, app.Err())

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	err := app.Start(ctx)
	require.Error(t, err)

	assert.True(t, tracker.HasEvent("componentA", "started"))
	assert.True(t, tracker.HasEvent("componentB", "started"))
	assert.True(t, tracker.HasEvent("componentC", "start-attempted"))

	assert.True(t, tracker.HasEvent("componentB", "stopped"), "componentB OnStop must be called during rollback")
	assert.True(t, tracker.HasEvent("componentA", "stopped"), "componentA OnStop must be called during rollback")

	idxBStop := tracker.EventIndex("componentB", "stopped")
	idxAStop := tracker.EventIndex("componentA", "stopped")
	assert.Less(t, idxBStop, idxAStop, "componentB should stop before componentA (reverse registration order)")

	assert.False(t, tracker.HasEvent("componentC", "stopped"), "componentC OnStop must NOT be called since its OnStart failed")
}

func TestLifecycle_HealthProbeConsistency(t *testing.T) {
	t.Setenv("APP_CONFIG_PATH", "testdata/config")
	t.Setenv("STARTUP_ENABLED", "true")
	t.Setenv("LIVENESS_ENABLED", "true")
	t.Setenv("READINESS_ENABLED", "true")

	toggleProbe := probes.NewToggleProbe()

	var core *fxcore.Core

	app := fxcore.NewBootstrapper().BootstrapTestApp(t,
		fx.Invoke(func(checker *healthcheck.Checker) {
			checker.RegisterProbe(toggleProbe, healthcheck.Startup, healthcheck.Liveness, healthcheck.Readiness)
		}),
		fx.Populate(&core),
	)
	app.RequireStart()
	defer app.RequireStop()

	paths := []string{"/healthz", "/livez", "/readyz"}

	for _, path := range paths {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		rec := httptest.NewRecorder()
		core.HttpServer().ServeHTTP(rec, req)

		assert.Equal(t, http.StatusOK, rec.Code, "expected 200 for %s when probe succeeds", path)
	}

	toggleProbe.SetSuccess(false, "dependency down")

	for _, path := range paths {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		rec := httptest.NewRecorder()
		core.HttpServer().ServeHTTP(rec, req)

		assert.Equal(t, http.StatusInternalServerError, rec.Code, "expected 500 for %s when probe fails", path)

		var result healthcheck.CheckerResult
		err := json.Unmarshal(rec.Body.Bytes(), &result)
		require.NoError(t, err)
		assert.False(t, result.Success)
		assert.Equal(t, "dependency down", result.ProbesResults["toggleProbe"].Message)
	}

	toggleProbe.SetSuccess(true, "recovered")

	for _, path := range paths {
		req := httptest.NewRequest(http.MethodGet, path, nil)
		rec := httptest.NewRecorder()
		core.HttpServer().ServeHTTP(rec, req)

		assert.Equal(t, http.StatusOK, rec.Code, "expected 200 for %s after recovery", path)
	}
}

func TestLifecycle_MultipleProbeKinds_IndependentResults(t *testing.T) {
	t.Setenv("APP_CONFIG_PATH", "testdata/config")
	t.Setenv("STARTUP_ENABLED", "true")
	t.Setenv("LIVENESS_ENABLED", "true")
	t.Setenv("READINESS_ENABLED", "true")

	var core *fxcore.Core

	app := fxcore.NewBootstrapper().BootstrapTestApp(t,
		fxhealthcheck.AsCheckerProbe(probes.NewSuccessProbe),
		fxhealthcheck.AsCheckerProbe(probes.NewFailureProbe, healthcheck.Liveness),
		fx.Populate(&core),
	)
	app.RequireStart()
	defer app.RequireStop()

	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	rec := httptest.NewRecorder()
	core.HttpServer().ServeHTTP(rec, req)
	assert.Equal(t, http.StatusOK, rec.Code, "startup probe should pass (only successProbe registered for Startup)")

	req = httptest.NewRequest(http.MethodGet, "/livez", nil)
	rec = httptest.NewRecorder()
	core.HttpServer().ServeHTTP(rec, req)
	assert.Equal(t, http.StatusInternalServerError, rec.Code, "liveness should fail (failureProbe registered for Liveness)")

	var livenessResult healthcheck.CheckerResult
	err := json.Unmarshal(rec.Body.Bytes(), &livenessResult)
	require.NoError(t, err)
	assert.False(t, livenessResult.Success)
	assert.False(t, livenessResult.ProbesResults["failureProbe"].Success)
	assert.True(t, livenessResult.ProbesResults["successProbe"].Success)

	req = httptest.NewRequest(http.MethodGet, "/readyz", nil)
	rec = httptest.NewRecorder()
	core.HttpServer().ServeHTTP(rec, req)
	assert.Equal(t, http.StatusOK, rec.Code, "readiness should pass (failureProbe not registered for Readiness)")
}

func TestLifecycle_FullChain_ConfigToShutdown(t *testing.T) {
	t.Setenv("APP_CONFIG_PATH", "testdata/config")
	t.Setenv("STARTUP_ENABLED", "true")
	t.Setenv("READINESS_ENABLED", "true")

	tracker := lifecycle.NewTracker()

	var core *fxcore.Core
	var checker *healthcheck.Checker
	var logBuffer logtest.TestLogBuffer
	var cfg *config.Config

	app := fxcore.NewBootstrapper().BootstrapTestApp(t,
		fx.Supply(tracker),
		fxhealthcheck.AsCheckerProbe(probes.NewSuccessProbe, healthcheck.Startup, healthcheck.Readiness),
		fx.Invoke(func(lc fx.Lifecycle, tr *lifecycle.Tracker) {
			lc.Append(fx.Hook{
				OnStart: func(ctx context.Context) error {
					tr.Record("app-service", "started")
					return nil
				},
				OnStop: func(ctx context.Context) error {
					tr.Record("app-service", "stopped")
					return nil
				},
			})
		}),
		fx.Populate(&core, &checker, &logBuffer, &cfg),
	)

	assert.Equal(t, "core-app", cfg.AppName())
	assert.NotNil(t, core)
	assert.NotNil(t, checker)

	app.RequireStart()

	assert.True(t, tracker.HasEvent("app-service", "started"))

	req := httptest.NewRequest(http.MethodGet, "/healthz", nil)
	rec := httptest.NewRecorder()
	core.HttpServer().ServeHTTP(rec, req)
	assert.Equal(t, http.StatusOK, rec.Code)

	result := checker.Check(context.Background(), healthcheck.Startup)
	assert.True(t, result.Success)

	result = checker.Check(context.Background(), healthcheck.Readiness)
	assert.True(t, result.Success)

	app.RequireStop()

	assert.True(t, tracker.HasEvent("app-service", "stopped"))

	logtest.AssertHasLogRecord(t, logBuffer, map[string]interface{}{
		"level":   "debug",
		"message": "starting core",
	})
}

func TestLifecycle_ShutdownCleanup_Ordering(t *testing.T) {
	t.Setenv("APP_CONFIG_PATH", "testdata/config")

	tracker := lifecycle.NewTracker()

	var core *fxcore.Core

	app := fxcore.NewBootstrapper().BootstrapTestApp(t,
		fx.Supply(tracker),
		fx.Invoke(func(lc fx.Lifecycle, tr *lifecycle.Tracker) {
			lc.Append(fx.Hook{
				OnStart: func(ctx context.Context) error {
					tr.Record("serviceA", "started")
					return nil
				},
				OnStop: func(ctx context.Context) error {
					tr.Record("serviceA", "stopped")
					return nil
				},
			})
		}),
		fx.Invoke(func(lc fx.Lifecycle, tr *lifecycle.Tracker) {
			lc.Append(fx.Hook{
				OnStart: func(ctx context.Context) error {
					tr.Record("serviceB", "started")
					return nil
				},
				OnStop: func(ctx context.Context) error {
					tr.Record("serviceB", "stopped")
					return nil
				},
			})
		}),
		fx.Populate(&core),
	)

	app.RequireStart()

	assert.True(t, tracker.HasEvent("serviceA", "started"))
	assert.True(t, tracker.HasEvent("serviceB", "started"))

	idxAStart := tracker.EventIndex("serviceA", "started")
	idxBStart := tracker.EventIndex("serviceB", "started")
	assert.Less(t, idxAStart, idxBStart, "serviceA should start before serviceB")

	app.RequireStop()

	assert.True(t, tracker.HasEvent("serviceB", "stopped"))
	assert.True(t, tracker.HasEvent("serviceA", "stopped"))

	idxBStop := tracker.EventIndex("serviceB", "stopped")
	idxAStop := tracker.EventIndex("serviceA", "stopped")
	assert.Less(t, idxBStop, idxAStop, "serviceB should stop before serviceA (reverse order)")

	assert.NotNil(t, core.HttpServer(), "core http server should have been created")
}
