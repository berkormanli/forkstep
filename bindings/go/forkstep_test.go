package forkstep

import (
	"errors"
	"path/filepath"
	"strings"
	"testing"
)

func Test1CrashRecoveryForkOverridesAndInspect(t *testing.T) {
	db := filepath.Join(t.TempDir(), "go_runs.db")
	runner, err := CreateRunner(RunnerConfig{
		Store: db,
		DefaultRetry: &RetryPolicy{
			MaxAttempts: 1,
			InitialMs:   1,
			Backoff:     1.0,
		},
	})
	if err != nil {
		t.Fatalf("CreateRunner failed: %v", err)
	}
	defer runner.Close()

	fetchCalls := 0
	crashed := false
	wf := func(runID string) (string, error) {
		var out string
		err := runner.Run(runID, func(ctx *Context) error {
			docs, err := Step(ctx, "fetch", func() (string, error) {
				fetchCalls++
				return "go-docs", nil
			})
			if err != nil {
				return err
			}
			_ = ctx.RecordMetric("tokens_in", 512)
			summary, err := Step(ctx, "summarize", func() (string, error) {
				if !crashed {
					crashed = true
					return "", errors.New("simulated crash")
				}
				return "summary:" + docs, nil
			})
			if err != nil {
				return err
			}
			out = summary
			return nil
		})
		return out, err
	}

	if _, err := wf("go-1"); err == nil {
		t.Fatal("expected crash on first attempt")
	}
	out, err := wf("go-1")
	if err != nil || out != "summary:go-docs" {
		t.Fatalf("unexpected resume outcome: out=%q err=%v", out, err)
	}
	if fetchCalls != 1 {
		t.Fatalf("expected fetch to run once, got %d", fetchCalls)
	}

	if _, err := runner.Fork("go-1", ForkOptions{
		FromStep:  "fetch",
		NewRunID:  "go-1-v2",
		Overrides: map[string]any{"fetch#0": "override-docs"},
	}); err != nil {
		t.Fatalf("Fork failed: %v", err)
	}
	outV2, err := wf("go-1-v2")
	if err != nil || outV2 != "summary:override-docs" {
		t.Fatalf("unexpected fork outcome: out=%q err=%v", outV2, err)
	}
	if fetchCalls != 1 {
		t.Fatalf("expected fetch to remain 1, got %d", fetchCalls)
	}

	trace, err := runner.Inspect("go-1-v2")
	if err != nil {
		t.Fatalf("Inspect failed: %v", err)
	}
	if len(trace.Ancestry) != 2 || trace.Status != "completed" {
		t.Fatalf("unexpected trace: %+v", trace)
	}
}

func Test2SignalSuspensionClockAndUUID(t *testing.T) {
	db := filepath.Join(t.TempDir(), "go_sig.db")
	runner, err := CreateRunner(RunnerConfig{Store: db})
	if err != nil {
		t.Fatalf("CreateRunner failed: %v", err)
	}
	defer runner.Close()

	var t0 int64
	var id string
	var approval map[string]any

	wf := func() error {
		return runner.Run("go-sig", func(ctx *Context) error {
			var e error
			t0, e = ctx.Now()
			if e != nil {
				return e
			}
			id, e = ctx.UUID()
			if e != nil {
				return e
			}
			return ctx.WaitForSignal("approval", 0, &approval)
		})
	}

	err = wf()
	var fe *Error
	if !errors.As(err, &fe) || fe.Code != "ERR_RUN_SUSPENDED" {
		t.Fatalf("expected ERR_RUN_SUSPENDED, got %v", err)
	}
	firstT0, firstID := t0, id

	if err := runner.Signal("go-sig", "approval", map[string]any{"approved": true}); err != nil {
		t.Fatalf("Signal failed: %v", err)
	}
	if err := wf(); err != nil {
		t.Fatalf("resume failed: %v", err)
	}
	if t0 != firstT0 || id != firstID || len(id) != 36 {
		t.Fatalf("clock/uuid did not replay deterministically: (%d,%q) vs (%d,%q)", t0, id, firstT0, firstID)
	}
	if approval["approved"] != true {
		t.Fatalf("unexpected signal payload: %+v", approval)
	}
}

func Test3SleepSuspension(t *testing.T) {
	db := filepath.Join(t.TempDir(), "go_sleep.db")
	runner, err := CreateRunner(RunnerConfig{Store: db})
	if err != nil {
		t.Fatalf("CreateRunner failed: %v", err)
	}
	defer runner.Close()

	err = runner.Run("go-sleep", func(ctx *Context) error {
		if e := ctx.Sleep("noop", 0); e != nil {
			return e
		}
		return ctx.Sleep("later", 60_000)
	})
	var fe *Error
	if !errors.As(err, &fe) || fe.Code != "ERR_RUN_SUSPENDED" {
		t.Fatalf("expected ERR_RUN_SUSPENDED, got %v", err)
	}
}

func Test4StrictVsLenientDeterminism(t *testing.T) {
	db := filepath.Join(t.TempDir(), "go_det.db")
	strict, err := CreateRunner(RunnerConfig{Store: db, ReplayMode: "strict"})
	if err != nil {
		t.Fatalf("CreateRunner strict failed: %v", err)
	}
	defer strict.Close()

	if err := strict.Run("det-1", func(ctx *Context) error {
		_, e := Step(ctx, "alpha", func() (int, error) { return 1, nil })
		return e
	}); err != nil {
		t.Fatalf("initial run failed: %v", err)
	}

	err = strict.Run("det-1", func(ctx *Context) error {
		_, e := Step(ctx, "beta", func() (int, error) { return 2, nil })
		return e
	})
	var fe *Error
	if !errors.As(err, &fe) || fe.Code != "ERR_NONDETERMINISM" {
		t.Fatalf("expected ERR_NONDETERMINISM, got %v", err)
	}

	lenient, err := CreateRunner(RunnerConfig{Store: db, ReplayMode: "lenient"})
	if err != nil {
		t.Fatalf("CreateRunner lenient failed: %v", err)
	}
	defer lenient.Close()

	var got int
	if err := lenient.Run("det-1", func(ctx *Context) error {
		v, e := Step(ctx, "beta", func() (int, error) { return 99, nil })
		got = v
		return e
	}); err != nil || got != 99 {
		t.Fatalf("expected lenient resume to return 99, got %d err=%v", got, err)
	}
}

func Test5RetriesExhaustionAndBlobOffload(t *testing.T) {
	db := filepath.Join(t.TempDir(), "go_retry_blob.db")
	runner, err := CreateRunner(RunnerConfig{
		Store: db,
		DefaultRetry: &RetryPolicy{
			MaxAttempts: 3,
			InitialMs:   1,
			Backoff:     1.0,
		},
	})
	if err != nil {
		t.Fatalf("CreateRunner failed: %v", err)
	}
	defer runner.Close()

	tries := 0
	var out string
	if err := runner.Run("go-retry-ok", func(ctx *Context) error {
		v, e := Step(ctx, "flaky", func() (string, error) {
			tries++
			if tries < 3 {
				return "", errors.New("503")
			}
			return "recovered", nil
		})
		out = v
		return e
	}); err != nil || out != "recovered" || tries != 3 {
		t.Fatalf("unexpected retry recovery: out=%q tries=%d err=%v", out, tries, err)
	}

	err = runner.Run("go-retry-fail", func(ctx *Context) error {
		_, e := Step(ctx, "always-bad", func() (string, error) { return "", errors.New("boom") })
		return e
	})
	var fe *Error
	if !errors.As(err, &fe) || fe.Code != "ERR_STEP_EXHAUSTED" {
		t.Fatalf("expected ERR_STEP_EXHAUSTED, got %v", err)
	}

	big := strings.Repeat("G", 32_768)
	var gotBig string
	if err := runner.Run("go-blob", func(ctx *Context) error {
		v, e := Step(ctx, "huge", func() (string, error) { return big, nil })
		gotBig = v
		return e
	}); err != nil || gotBig != big {
		t.Fatalf("blob roundtrip failed: len=%d err=%v", len(gotBig), err)
	}
}
