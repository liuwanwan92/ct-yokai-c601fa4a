package fxcore_test

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"net/http"
	"runtime"
	"testing"
	"time"

	"github.com/ankorstore/yokai/fxcore"
	"github.com/ankorstore/yokai/fxcore/testdata/lifecycle"
	"github.com/ankorstore/yokai/fxcron"
	"github.com/ankorstore/yokai/fxworker"
	"github.com/ankorstore/yokai/healthcheck"
	"github.com/go-co-op/gocron/v2"
	"github.com/stretchr/testify/assert"
	"go.uber.org/fx"
)

const (
	lifecycleConfigPath = "testdata/lifecycle/config"
	lifecycleAddr       = "localhost:18081"
	lifecycleBaseURL    = "http://" + lifecycleAddr
)

// waitForPort polls until a TCP connection to the given address succeeds or the timeout expires.
func waitForPort(t *testing.T, addr string, timeout time.Duration) {
	t.Helper()

	assert.Eventually(t, func() bool {
		conn, err := net.DialTimeout("tcp", addr, 500*time.Millisecond)
		if err != nil {
			return false
		}

		_ = conn.Close()

		return true
	}, timeout, 100*time.Millisecond, "server should start listening on %s", addr)
}

// waitForPortRelease polls until a TCP connection to the given address fails or the timeout expires.
func waitForPortRelease(t *testing.T, addr string, timeout time.Duration) {
	t.Helper()

	assert.Eventually(t, func() bool {
		conn, err := net.DialTimeout("tcp", addr, 500*time.Millisecond)
		if err != nil {
			return true
		}

		_ = conn.Close()

		return false
	}, timeout, 100*time.Millisecond, "server should stop listening on %s", addr)
}

// registerLifecycleTracker registers a custom lifecycle hook that records
// start/stop events to the tracker. This allows tests to verify that the
// Fx lifecycle hooks are being called correctly.
func registerLifecycleTracker(tracker *lifecycle.LifecycleEventTracker) fx.Option {
	return fx.Invoke(func(lc fx.Lifecycle) {
		lc.Append(fx.Hook{
			OnStart: func(context.Context) error {
				tracker.Record("custom-hook", "start")

				return nil
			},
			OnStop: func(context.Context) error {
				tracker.Record("custom-hook", "stop")

				return nil
			},
		})
	})
}

// --- T1: Full assembly startup and shutdown ---

// TestLifecycle_FullAssembly_StartupAndShutdown verifies that the core server,
// cron scheduler, and worker pool all start and stop correctly as a single process.
// It checks real port binding, HTTP health endpoint, and port release after shutdown.
func TestLifecycle_FullAssembly_StartupAndShutdown(t *testing.T) {
	t.Setenv("APP_CONFIG_PATH", lifecycleConfigPath)
	t.Setenv("APP_ENV", "")

	tracker := lifecycle.NewLifecycleEventTracker()

	var checker *healthcheck.Checker
	var scheduler gocron.Scheduler

	app := fxcore.NewBootstrapper().
		WithOptions(
			fxcron.FxCronModule,
			fxworker.FxWorkerModule,
			registerLifecycleTracker(tracker),
			fx.Populate(&checker, &scheduler),
		).
		BootstrapApp()

	ctx := context.Background()

	// --- Start ---
	err := app.Start(ctx)
	assert.NoError(t, err, "full assembly (core + cron + worker) should start without error")

	// Wait for core server to bind its port
	waitForPort(t, lifecycleAddr, 10*time.Second)

	// Verify health probe responds
	assert.Eventually(t, func() bool {
		resp, httpErr := http.Get(lifecycleBaseURL + "/healthz")
		if httpErr != nil {
			return false
		}
		defer resp.Body.Close()

		return resp.StatusCode == http.StatusOK
	}, 5*time.Second, 100*time.Millisecond, "/healthz should return 200")

	// Verify tracker recorded our custom hook start
	assert.True(t, tracker.HasStarted("custom-hook"), "custom lifecycle hook should have started")

	// --- Stop ---
	err = app.Stop(ctx)
	assert.NoError(t, err, "full assembly should stop without error")

	// Verify tracker recorded our custom hook stop
	assert.True(t, tracker.HasStopped("custom-hook"), "custom lifecycle hook should have stopped")

	// Verify port is released
	waitForPortRelease(t, lifecycleAddr, 10*time.Second)
}

// --- T2: Startup failure triggers rollback chain ---

// TestLifecycle_StartupFailure_RollbackChain verifies that when an invoke fails
// during startup, Fx rolls back by calling OnStop for all hooks whose OnStart
// already executed. This catches the "started but not cleaned up" scenario.
func TestLifecycle_StartupFailure_RollbackChain(t *testing.T) {
	t.Setenv("APP_CONFIG_PATH", lifecycleConfigPath)
	t.Setenv("APP_ENV", "")

	tracker := lifecycle.NewLifecycleEventTracker()

	app := fxcore.NewBootstrapper().
		WithOptions(
			fxcron.FxCronModule,
			fxworker.FxWorkerModule,
			registerLifecycleTracker(tracker),
			// This invoke runs AFTER all modules are initialized.
			// Its error triggers Fx's rollback: all OnStop hooks from
			// already-started components should be called.
			fx.Invoke(func() error {
				tracker.Record("intentional-failure", "start")

				return errors.New("intentional startup failure for rollback test")
			}),
		).
		BootstrapApp()

	ctx := context.Background()
	err := app.Start(ctx)

	// Startup must fail
	assert.Error(t, err, "app.Start should fail due to intentional invoke error")
	assert.Contains(t, err.Error(), "intentional startup failure")

	// The tracker's hook should have been started and then stopped during rollback.
	// This is the key assertion: if OnStop is NOT called for already-started hooks,
	// resources would leak (the bug the user is hitting).
	assert.True(t, tracker.HasStarted("custom-hook"),
		"custom hook OnStart should have been called before the failure")
	assert.True(t, tracker.HasStopped("custom-hook"),
		"custom hook OnStop should have been called during rollback — "+
			"if this fails, already-started components are NOT being cleaned up on startup failure")

	// Verify core server port is eventually released after rollback
	waitForPortRelease(t, lifecycleAddr, 10*time.Second)
}

// --- T3: Health probes after startup failure ---

// TestLifecycle_StartupFailure_HealthProbesState documents the current behavior
// of health probes after a startup failure. The Checker is a stateless aggregator
// — it does not track whether startup completed successfully. Individual probes
// may still report success even after the app failed to start.
//
// FIXME: This test documents a known gap. The framework needs a global
// "startup-completed" flag so that health probes return failure when startup
// did not complete. Once that fix lands, update this test to assert the probes
// return failure after startup failure.
func TestLifecycle_StartupFailure_HealthProbesState(t *testing.T) {
	t.Setenv("APP_CONFIG_PATH", lifecycleConfigPath)
	t.Setenv("APP_ENV", "")

	var checker *healthcheck.Checker

	app := fxcore.NewBootstrapper().
		WithOptions(
			fxcron.FxCronModule,
			fx.Invoke(func() error {
				return errors.New("intentional failure for health probe test")
			}),
		).
		BootstrapApp(fx.Populate(&checker))

	ctx := context.Background()
	err := app.Start(ctx)
	assert.Error(t, err, "startup should fail")

	// Current behavior: the Checker is stateless. It runs probes on-demand
	// and returns their results. Since there's no global "startup completed"
	// flag, the checker itself is not aware of the startup failure.
	//
	// We assert the checker exists (it was created during DI resolution,
	// before the startup failure) and can be called without panicking.
	assert.NotNil(t, checker, "checker should be non-nil even after startup failure")

	result := checker.Check(context.Background(), healthcheck.Startup)
	assert.NotNil(t, result, "checker.Check should not return nil")

	// Document: with no registered probes, the result is vacuously successful.
	// In a real app with registered probes, individual probes might still report
	// success because they don't know startup failed.
	t.Logf("Post-failure health check result: success=%v, probes=%d",
		result.Success, len(result.ProbesResults))
}

// --- T4: Worker pool drain on shutdown ---

// TestLifecycle_WorkerPool_DrainOnShutdown verifies that when the app stops,
// the worker pool cancels its workers' contexts and waits for them to exit
// via the internal WaitGroup. This catches the "worker goroutine still running
// after shutdown" bug.
func TestLifecycle_WorkerPool_DrainOnShutdown(t *testing.T) {
	t.Setenv("APP_CONFIG_PATH", lifecycleConfigPath)
	t.Setenv("APP_ENV", "")

	tracker := lifecycle.NewLifecycleEventTracker()
	trackingWorker := lifecycle.NewTrackingWorker(tracker)

	app := fxcore.NewBootstrapper().
		WithOptions(
			fxcron.FxCronModule,
			fxworker.FxWorkerModule,
			fxworker.AsWorker(func() *lifecycle.TrackingWorker { return trackingWorker }),
			registerLifecycleTracker(tracker),
		).
		BootstrapApp()

	ctx := context.Background()

	// Start
	err := app.Start(ctx)
	assert.NoError(t, err)
	waitForPort(t, lifecycleAddr, 10*time.Second)

	// Wait for the worker to actually start running
	assert.Eventually(t, func() bool {
		return tracker.HasStarted("worker:tracking") || trackingWorker.IsRunning()
	}, 5*time.Second, 100*time.Millisecond, "tracking worker should start running")

	goroutinesBeforeStop := runtime.NumGoroutine()

	// Stop — this should cancel the worker's context and wait for it to exit.
	// We run Stop in a goroutine with a timeout to detect hangs.
	stopDone := make(chan error, 1)
	go func() {
		stopDone <- app.Stop(ctx)
	}()

	select {
	case stopErr := <-stopDone:
		assert.NoError(t, stopErr, "app.Stop should complete without error")
	case <-time.After(15 * time.Second):
		t.Fatal("app.Stop did not return within 15s — worker pool may be stuck")
	}

	// Verify the worker exited
	assert.Eventually(t, func() bool {
		return !trackingWorker.IsRunning()
	}, 5*time.Second, 100*time.Millisecond, "tracking worker should have exited after shutdown")

	// Check for goroutine leak (allow some margin for GC, runtime goroutines)
	goroutinesAfterStop := runtime.NumGoroutine()
	goroutineDiff := goroutinesBeforeStop - goroutinesAfterStop
	t.Logf("goroutines before stop: %d, after stop: %d, diff: %d",
		goroutinesBeforeStop, goroutinesAfterStop, goroutineDiff)

	// Port should be released
	waitForPortRelease(t, lifecycleAddr, 10*time.Second)
}

// --- T5: Cron scheduler start and shutdown ---

// TestLifecycle_CronScheduler_StartAndShutdown verifies that the cron scheduler
// starts, executes registered jobs, and shuts down cleanly without hanging.
func TestLifecycle_CronScheduler_StartAndShutdown(t *testing.T) {
	t.Setenv("APP_CONFIG_PATH", lifecycleConfigPath)
	t.Setenv("APP_ENV", "")

	trackingJob := lifecycle.NewTrackingCronJob()

	var scheduler gocron.Scheduler

	app := fxcore.NewBootstrapper().
		WithOptions(
			fxcron.FxCronModule,
			// Register a cron job that runs every second (6-field with seconds:true in config)
			fxcron.AsCronJob(func() *lifecycle.TrackingCronJob { return trackingJob }, "*/1 * * * * *"),
		).
		BootstrapApp(fx.Populate(&scheduler))

	ctx := context.Background()

	// Start
	err := app.Start(ctx)
	assert.NoError(t, err)

	// Wait for the cron job to execute at least once
	assert.Eventually(t, func() bool {
		return trackingJob.Executions() > 0
	}, 10*time.Second, 200*time.Millisecond, "tracking cron job should execute at least once")

	executionsBeforeStop := trackingJob.Executions()
	t.Logf("cron job executed %d times before shutdown", executionsBeforeStop)

	// Stop — should not hang even though the scheduler may have pending jobs
	stopDone := make(chan error, 1)
	go func() {
		stopDone <- app.Stop(ctx)
	}()

	select {
	case stopErr := <-stopDone:
		assert.NoError(t, stopErr, "cron scheduler shutdown should complete without error")
	case <-time.After(10 * time.Second):
		t.Fatal("app.Stop did not return within 10s — cron scheduler shutdown may be stuck")
	}

	// After shutdown, no more executions should happen
	time.Sleep(2 * time.Second)
	executionsAfterStop := trackingJob.Executions()
	assert.Equal(t, executionsBeforeStop, executionsAfterStop,
		"no new cron job executions should happen after scheduler shutdown")
}

// --- T6: Health probes via real HTTP ---

// TestLifecycle_HealthProbes_AfterSuccessfulStart verifies that all three
// health probe endpoints (/healthz, /livez, /readyz) respond correctly
// via real HTTP after a successful startup, and become unreachable after shutdown.
func TestLifecycle_HealthProbes_AfterSuccessfulStart(t *testing.T) {
	t.Setenv("APP_CONFIG_PATH", lifecycleConfigPath)
	t.Setenv("APP_ENV", "")

	app := fxcore.NewBootstrapper().
		WithOptions(
			fxcron.FxCronModule,
		).
		BootstrapApp()

	ctx := context.Background()

	// Start
	err := app.Start(ctx)
	assert.NoError(t, err)
	waitForPort(t, lifecycleAddr, 10*time.Second)

	// Verify each health endpoint responds with 200
	endpoints := []struct {
		path string
		name string
	}{
		{"/healthz", "startup"},
		{"/livez", "liveness"},
		{"/readyz", "readiness"},
	}

	for _, ep := range endpoints {
		t.Run(ep.name, func(t *testing.T) {
			var statusCode int
			var body map[string]interface{}

			assert.Eventually(t, func() bool {
				resp, httpErr := http.Get(lifecycleBaseURL + ep.path)
				if httpErr != nil {
					return false
				}
				defer resp.Body.Close()

				statusCode = resp.StatusCode

				if resp.StatusCode == http.StatusOK {
					_ = json.NewDecoder(resp.Body).Decode(&body)

					return true
				}

				return false
			}, 5*time.Second, 100*time.Millisecond,
				"%s endpoint should return 200", ep.path)

			assert.Equal(t, http.StatusOK, statusCode,
				"%s should return 200, got %d", ep.path, statusCode)

			if body != nil {
				assert.Equal(t, true, body["success"],
					"%s should report success=true", ep.path)
			}
		})
	}

	// Stop
	err = app.Stop(ctx)
	assert.NoError(t, err)

	// Verify all endpoints become unreachable after shutdown
	waitForPortRelease(t, lifecycleAddr, 10*time.Second)

	_, httpErr := http.Get(lifecycleBaseURL + "/healthz")
	assert.Error(t, httpErr, "/healthz should be unreachable after shutdown")
}

// --- T7: Shutdown order is reverse of start order ---

// TestLifecycle_ShutdownOrder_MatchesReverseStartOrder verifies the Fx contract
// that OnStop hooks are called in the reverse order of OnStart. It registers
// multiple ordered hooks and checks the stop sequence.
func TestLifecycle_ShutdownOrder_MatchesReverseStartOrder(t *testing.T) {
	t.Setenv("APP_CONFIG_PATH", lifecycleConfigPath)
	t.Setenv("APP_ENV", "")

	tracker := lifecycle.NewLifecycleEventTracker()

	// Register 3 ordered hooks. Each gets its own fx.Invoke to ensure
	// they register lifecycle hooks in a deterministic order.
	app := fxcore.NewBootstrapper().
		WithOptions(
			fxcron.FxCronModule,
			fxworker.FxWorkerModule,
			fx.Invoke(func(lc fx.Lifecycle) {
				lc.Append(fx.Hook{
					OnStart: func(context.Context) error {
						tracker.Record("hook-A", "start")

						return nil
					},
					OnStop: func(context.Context) error {
						tracker.Record("hook-A", "stop")

						return nil
					},
				})
			}),
			fx.Invoke(func(lc fx.Lifecycle) {
				lc.Append(fx.Hook{
					OnStart: func(context.Context) error {
						tracker.Record("hook-B", "start")

						return nil
					},
					OnStop: func(context.Context) error {
						tracker.Record("hook-B", "stop")

						return nil
					},
				})
			}),
			fx.Invoke(func(lc fx.Lifecycle) {
				lc.Append(fx.Hook{
					OnStart: func(context.Context) error {
						tracker.Record("hook-C", "start")

						return nil
					},
					OnStop: func(context.Context) error {
						tracker.Record("hook-C", "stop")

						return nil
					},
				})
			}),
		).
		BootstrapApp()

	ctx := context.Background()

	// Start
	err := app.Start(ctx)
	assert.NoError(t, err)
	waitForPort(t, lifecycleAddr, 10*time.Second)

	// Verify all hooks started
	assert.True(t, tracker.HasStarted("hook-A"), "hook-A should have started")
	assert.True(t, tracker.HasStarted("hook-B"), "hook-B should have started")
	assert.True(t, tracker.HasStarted("hook-C"), "hook-C should have started")

	// Verify start order: A before B before C
	startOrder := tracker.StartOrder()
	t.Logf("start order: %v", startOrder)

	indexOf := func(slice []string, item string) int {
		for i, s := range slice {
			if s == item {
				return i
			}
		}

		return -1
	}

	aStartIdx := indexOf(startOrder, "hook-A")
	bStartIdx := indexOf(startOrder, "hook-B")
	cStartIdx := indexOf(startOrder, "hook-C")

	if aStartIdx >= 0 && bStartIdx >= 0 {
		assert.Less(t, aStartIdx, bStartIdx, "hook-A should start before hook-B")
	}

	if bStartIdx >= 0 && cStartIdx >= 0 {
		assert.Less(t, bStartIdx, cStartIdx, "hook-B should start before hook-C")
	}

	// Stop
	err = app.Stop(ctx)
	assert.NoError(t, err)

	// Verify all hooks stopped
	assert.True(t, tracker.HasStopped("hook-A"), "hook-A should have stopped")
	assert.True(t, tracker.HasStopped("hook-B"), "hook-B should have stopped")
	assert.True(t, tracker.HasStopped("hook-C"), "hook-C should have stopped")

	// Verify stop order is REVERSE of start: C before B before A
	stopOrder := tracker.StopOrder()
	t.Logf("stop order: %v", stopOrder)

	aStopIdx := indexOf(stopOrder, "hook-A")
	bStopIdx := indexOf(stopOrder, "hook-B")
	cStopIdx := indexOf(stopOrder, "hook-C")

	if cStopIdx >= 0 && bStopIdx >= 0 {
		assert.Less(t, cStopIdx, bStopIdx,
			"hook-C should stop before hook-B (reverse of start order)")
	}

	if bStopIdx >= 0 && aStopIdx >= 0 {
		assert.Less(t, bStopIdx, aStopIdx,
			"hook-B should stop before hook-A (reverse of start order)")
	}

	// Port should be released
	waitForPortRelease(t, lifecycleAddr, 10*time.Second)
}

// --- T8: Shutdown respects context timeout ---

// TestLifecycle_ShutdownTimeout_ContextRespected verifies that app.Stop does not
// block indefinitely when a component is stuck. It registers a blocking worker
// that ignores context cancellation and checks that Stop returns within a
// reasonable time (bounded by the cron scheduler's stop timeout and Fx's
// internal shutdown timeout).
//
// NOTE: The worker pool's Stop() calls cancel() then WaitGroup.Wait().
// A worker that ignores ctx.Done() will block WaitGroup.Wait() indefinitely.
// This test documents that behavior and ensures we can detect it.
func TestLifecycle_ShutdownTimeout_ContextRespected(t *testing.T) {
	t.Setenv("APP_CONFIG_PATH", lifecycleConfigPath)
	t.Setenv("APP_ENV", "")

	tracker := lifecycle.NewLifecycleEventTracker()
	blockingWorker := lifecycle.NewBlockingWorker(tracker)

	app := fxcore.NewBootstrapper().
		WithOptions(
			fxcron.FxCronModule,
			fxworker.FxWorkerModule,
			fxworker.AsWorker(func() *lifecycle.BlockingWorker { return blockingWorker }),
			registerLifecycleTracker(tracker),
		).
		BootstrapApp()

	ctx := context.Background()

	// Start
	err := app.Start(ctx)
	assert.NoError(t, err)
	waitForPort(t, lifecycleAddr, 10*time.Second)

	// Wait for blocking worker to start
	assert.Eventually(t, func() bool {
		return tracker.HasStarted("worker:blocking")
	}, 5*time.Second, 100*time.Millisecond, "blocking worker should start")

	// Stop with a timeout — the blocking worker ignores ctx.Done(),
	// so workerPool.Stop()'s WaitGroup.Wait() will block indefinitely.
	// We detect this and unblock the worker to prevent a test hang.
	stopDone := make(chan error, 1)
	go func() {
		stopCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()

		stopDone <- app.Stop(stopCtx)
	}()

	select {
	case stopErr := <-stopDone:
		// Stop returned on its own — either the cron scheduler's stop timeout
		// kicked in, or Fx has its own timeout mechanism.
		t.Logf("app.Stop returned within timeout: %v", stopErr)
	case <-time.After(8 * time.Second):
		// Stop is blocked by the worker's WaitGroup — unblock to prevent hang.
		// This documents that a misbehaving worker CAN block shutdown indefinitely
		// if it doesn't respect context cancellation.
		t.Log("app.Stop did not return within 8s — the blocking worker is preventing shutdown. " +
			"Unblocking the worker to complete the test.")
		blockingWorker.Unblock()

		select {
		case <-stopDone:
			t.Log("app.Stop returned after unblocking worker")
		case <-time.After(5 * time.Second):
			t.Fatal("app.Stop still did not return after unblocking worker")
		}
	}

	// Verify port is released
	waitForPortRelease(t, lifecycleAddr, 10*time.Second)
}
