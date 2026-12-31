package samsara_test

import (
	"context"
	"errors"
	"net"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/sunkek/samsara"
	"github.com/sunkek/samsara/testutil"
)

// funcComponent runs caller-supplied Start and Stop functions.
type funcComponent struct {
	name  string
	start func(ctx context.Context, ready func()) error
	stop  func()
}

func (c *funcComponent) Name() string { return c.name }
func (c *funcComponent) Start(ctx context.Context, ready func()) error {
	return c.start(ctx, ready)
}

func (c *funcComponent) Stop(context.Context) error {
	if c.stop != nil {
		c.stop()
	}
	return nil
}

// probedComponent is a funcComponent with a Health probe.
type probedComponent struct {
	funcComponent
	health func(ctx context.Context) error
}

func (c *probedComponent) Health(ctx context.Context) error { return c.health(ctx) }

func serveUntilCancelled(ctx context.Context, ready func()) error {
	ready()
	<-ctx.Done()
	return nil
}

// runWithin fails the test if Run does not return before the deadline.
func runWithin(t *testing.T, sup *samsara.Supervisor, ctx context.Context) error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- sup.Run(ctx) }()
	select {
	case err := <-done:
		return err
	case <-time.After(5 * time.Second):
		t.Fatal("Run did not return")
		return nil
	}
}

// bothModes runs f with the sequential and the parallel supervisor.
func bothModes(t *testing.T, f func(t *testing.T, opts ...samsara.SupervisorOption)) {
	t.Run("sequential", func(t *testing.T) { f(t) })
	t.Run("parallel", func(t *testing.T) { f(t, samsara.WithParallelStartStop()) })
}

func TestStartReturningNilBeforeReadyIsAFailure(t *testing.T) {
	bothModes(t, func(t *testing.T, opts ...samsara.SupervisorOption) {
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		defer cancel()
		sup := samsara.NewSupervisor(opts...)
		sup.Add(&funcComponent{name: "quitter", start: func(context.Context, func()) error { return nil }})
		if err := runWithin(t, sup, ctx); err == nil {
			t.Fatal("a component that quit before ready() was treated as running")
		}
	})
}

func TestStartTimeoutStopsTheAttemptBeforeTheNext(t *testing.T) {
	bothModes(t, func(t *testing.T, opts ...samsara.SupervisorOption) {
		var running, overlaps atomic.Int32
		sup := samsara.NewSupervisor(append(opts, samsara.WithStartTimeout(20*time.Millisecond))...)
		sup.Add(&funcComponent{name: "slow", start: func(ctx context.Context, _ func()) error {
			if running.Add(1) > 1 {
				overlaps.Add(1)
			}
			defer running.Add(-1)
			<-ctx.Done()
			return nil
		}}, samsara.WithRestartPolicy(samsara.MaxRetries(2, time.Millisecond)))
		if err := runWithin(t, sup, context.Background()); err == nil {
			t.Fatal("want a start timeout error")
		}
		if n := overlaps.Load(); n > 0 {
			t.Errorf("%d attempts started while an earlier one was still running", n)
		}
		if n := running.Load(); n > 0 {
			t.Errorf("%d Start calls still running after Run returned", n)
		}
	})
}

func TestStartFailureDoesNotDisturbRunningComponents(t *testing.T) {
	var mu sync.Mutex
	var events []string
	record := func(what string) func(string, error) {
		return func(name string, _ error) {
			mu.Lock()
			defer mu.Unlock()
			events = append(events, what+" "+name)
		}
	}
	sup := samsara.NewSupervisor(samsara.WithEventHooks(&samsara.EventHooks{
		OnUnhealthy: record("unhealthy"),
		OnRestart:   func(name string, err error, _ int) { record("restart")(name, err) },
	}))

	// Registered first, so it stops last: db is down for as long as this takes.
	sup.Add(&funcComponent{
		name: "slow-stop", start: serveUntilCancelled,
		stop: func() { time.Sleep(50 * time.Millisecond) },
	})
	stopped := make(chan struct{})
	var once sync.Once
	var starts atomic.Int32
	sup.Add(&funcComponent{
		name: "db",
		start: func(_ context.Context, ready func()) error {
			starts.Add(1)
			ready()
			<-stopped
			return nil
		},
		stop: func() { once.Do(func() { close(stopped) }) },
	}, samsara.WithRestartPolicy(samsara.AlwaysRestart(0)))
	sup.Add(testutil.NewFakeComponent("broken", testutil.WithStartError(errors.New("boom"))))

	if err := runWithin(t, sup, context.Background()); err == nil {
		t.Fatal("want the start error")
	}
	mu.Lock()
	defer mu.Unlock()
	if len(events) > 0 || starts.Load() != 1 {
		t.Errorf("db was started %d times with events %v; it was only being stopped", starts.Load(), events)
	}
}

func TestShutdownDuringHealthProbeIsClean(t *testing.T) {
	bothModes(t, func(t *testing.T, opts ...samsara.SupervisorOption) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var alarms atomic.Int32
		sup := samsara.NewSupervisor(append(opts,
			samsara.WithHealthInterval(time.Millisecond),
			samsara.WithEventHooks(&samsara.EventHooks{
				OnUnhealthy: func(string, error) { alarms.Add(1) },
				OnFailed:    func(string, error) { alarms.Add(1) },
			}))...)
		sup.Add(&probedComponent{
			funcComponent: funcComponent{name: "db", start: serveUntilCancelled},
			health: func(ctx context.Context) error {
				cancel() // shutdown arrives while the probe is in flight
				<-ctx.Done()
				return ctx.Err()
			},
		})
		if err := runWithin(t, sup, ctx); err != nil {
			t.Errorf("clean shutdown returned %v", err)
		}
		if alarms.Load() > 0 {
			t.Error("a clean shutdown raised an alarm")
		}
	})
}

func TestShutdownDuringAFailedStartIsClean(t *testing.T) {
	bothModes(t, func(t *testing.T, opts ...samsara.SupervisorOption) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		var failed atomic.Int32
		sup := samsara.NewSupervisor(append(opts,
			samsara.WithStartTimeout(10*time.Millisecond),
			samsara.WithEventHooks(&samsara.EventHooks{OnFailed: func(string, error) { failed.Add(1) }}))...)
		sup.Add(&funcComponent{
			name:  "db",
			start: func(ctx context.Context, _ func()) error { <-ctx.Done(); return nil },
			stop:  cancel, // shutdown arrives while the timed-out attempt is stopped
		})
		if err := runWithin(t, sup, ctx); err != nil {
			t.Errorf("clean shutdown returned %v", err)
		}
		if failed.Load() > 0 {
			t.Error("a clean shutdown raised an alarm")
		}
	})
}

func TestOnFailedFiresOnceWhenARestartFails(t *testing.T) {
	var failed, starts atomic.Int32
	sup := samsara.NewSupervisor(samsara.WithEventHooks(&samsara.EventHooks{
		OnFailed: func(string, error) { failed.Add(1) },
	}))
	sup.Add(&funcComponent{name: "worker", start: func(_ context.Context, ready func()) error {
		if starts.Add(1) == 1 {
			ready()
		}
		return errors.New("boom")
	}}, samsara.WithRestartPolicy(samsara.MaxRetries(1, 0)))
	if err := runWithin(t, sup, context.Background()); err == nil {
		t.Fatal("want an error")
	}
	if n := failed.Load(); n != 1 {
		t.Errorf("OnFailed fired %d times, want 1", n)
	}
}

func TestAuxiliaryStartFailureLeavesTheRestRunning(t *testing.T) {
	bothModes(t, func(t *testing.T, opts ...samsara.SupervisorOption) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		sup := samsara.NewSupervisor(opts...)
		sup.Add(testutil.NewFakeComponent("tracer", testutil.WithStartError(errors.New("no collector"))),
			samsara.WithTier(samsara.TierAuxiliary))
		sup.Add(testutil.NewFakeComponent("spans", testutil.WithBlockReady()),
			samsara.WithTier(samsara.TierAuxiliary), samsara.WithDependencies("tracer"))
		var served atomic.Bool
		sup.Add(&funcComponent{name: "api", start: func(ctx context.Context, ready func()) error {
			served.Store(true)
			ready()
			cancel()
			<-ctx.Done()
			return nil
		}})
		if err := runWithin(t, sup, ctx); err != nil {
			t.Errorf("Run = %v, want nil", err)
		}
		if !served.Load() {
			t.Error("api never started")
		}
		if !sup.Alive() {
			t.Error("an auxiliary failure marked the supervisor dead")
		}
	})
}

func TestDependentOfAFailedAuxiliaryFails(t *testing.T) {
	bothModes(t, func(t *testing.T, opts ...samsara.SupervisorOption) {
		boom := errors.New("boom")
		sup := samsara.NewSupervisor(opts...)
		sup.Add(testutil.NewFakeComponent("cache", testutil.WithStartError(boom)), samsara.WithTier(samsara.TierAuxiliary))
		api := testutil.NewFakeComponent("api")
		sup.Add(api, samsara.WithDependencies("cache"))
		if err := runWithin(t, sup, context.Background()); err == nil {
			t.Error("a critical component without its dependency did not fail Run")
		}
		if api.StartCount() != 0 {
			t.Error("api started without its dependency")
		}
	})
}

func TestShutdownStopsAComponentStillStarting(t *testing.T) {
	bothModes(t, func(t *testing.T, opts ...samsara.SupervisorOption) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		stopped := make(chan struct{})
		var once sync.Once
		sup := samsara.NewSupervisor(opts...)
		sup.Add(&funcComponent{
			name: "stubborn",
			start: func(context.Context, func()) error {
				cancel()
				<-stopped // only Stop unblocks it
				return nil
			},
			stop: func() { once.Do(func() { close(stopped) }) },
		})
		if err := runWithin(t, sup, ctx); err != nil {
			t.Errorf("Run = %v, want nil", err)
		}
	})
}

func TestHealthServerServesAgainAfterARestart(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	_ = ln.Close()
	hs := samsara.NewHealthServer(nil, samsara.WithHealthAddr(addr))
	for life := range 2 {
		ready, exited := make(chan struct{}), make(chan error, 1)
		go func() { exited <- hs.Start(context.Background(), func() { close(ready) }) }()
		<-ready
		client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}, Timeout: time.Second}
		resp, err := client.Get("http://" + addr + "/livez")
		if err != nil {
			t.Fatalf("life %d: %v", life+1, err)
		}
		_ = resp.Body.Close()
		if err := hs.Stop(context.Background()); err != nil {
			t.Fatal(err)
		}
		if err := <-exited; err != nil {
			t.Fatal(err)
		}
	}
}
