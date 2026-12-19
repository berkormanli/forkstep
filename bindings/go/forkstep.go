package forkstep

/*
#cgo CFLAGS: -I${SRCDIR}/../../crates/forkstep-ffi/include
#cgo LDFLAGS: -L${SRCDIR}/../../target/release -lforkstep_ffi
#include <stdlib.h>
#include "forkstep.h"
*/
import "C"

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"sync"
	"time"
	"unsafe"
)

// Error represents a structured Forkstep runtime error with its canonical code.
type Error struct {
	Code    string `json:"error_code"`
	Message string `json:"error_message"`
}

func (e *Error) Error() string {
	return fmt.Sprintf("%s: %s", e.Code, e.Message)
}

type RunnerConfig struct {
	Store                string       `json:"-"`
	InlineThresholdBytes int          `json:"inline_threshold_bytes,omitempty"`
	LeaseTTLMs           int64        `json:"lease_ttl_ms,omitempty"`
	ReplayMode           string       `json:"replay_mode,omitempty"`
	DefaultRetry         *RetryPolicy `json:"default_retry,omitempty"`
	EncryptionKeyHex     string       `json:"encryption_key_hex,omitempty"`
	EncryptionKeyID      string       `json:"encryption_key_id,omitempty"`
	RedactFields         []string     `json:"redact_fields,omitempty"`
}

type GcReport struct {
	ScannedBlobs       uint64   `json:"scanned_blobs"`
	RetainedBlobs      uint64   `json:"retained_blobs"`
	SkippedRecentBlobs uint64   `json:"skipped_recent_blobs"`
	DeletedBlobs       []string `json:"deleted_blobs"`
}

type RetryPolicy struct {
	MaxAttempts uint32  `json:"max_attempts"`
	InitialMs   uint64  `json:"initial_ms"`
	Backoff     float64 `json:"backoff"`
	Jitter      bool    `json:"jitter"`
}

type ForkOptions struct {
	FromStep  any            `json:"from_step"`
	NewRunID  string         `json:"new_run_id"`
	Overrides map[string]any `json:"overrides,omitempty"`
}

type ForkHandle struct {
	SourceRunID string `json:"source_run_id"`
	NewRunID    string `json:"new_run_id"`
	ForkSeq     uint64 `json:"fork_seq"`
	FromStep    string `json:"from_step"`
}

type RunTrace struct {
	RunID           string         `json:"run_id"`
	Status          string         `json:"status"`
	LatestSeq       uint64         `json:"latest_seq"`
	Ancestry        []AncestryLink `json:"ancestry"`
	Steps           []TraceStep    `json:"steps"`
	TotalDurationMs uint64         `json:"total_duration_ms"`
}

type AncestryLink struct {
	RunID      string  `json:"run_id"`
	ForkSeq    *uint64 `json:"fork_seq"`
	EventCount int     `json:"event_count"`
}

type TraceStep struct {
	SourceRunID string             `json:"source_run_id"`
	Seq         uint64             `json:"seq"`
	StepKey     string             `json:"step_key"`
	Kind        string             `json:"kind"`
	DurationMs  uint64             `json:"duration_ms"`
	Metrics     map[string]float64 `json:"metrics"`
}

type Runner struct {
	ptr *C.FsRunner
}

type Context struct {
	ptr *C.FsSession
}

func takeJSON(ptr *C.char) (map[string]any, error) {
	if ptr == nil {
		return nil, &Error{Code: "ERR_STORAGE", Message: "null pointer from FFI"}
	}
	defer C.fs_string_free(ptr)
	raw := C.GoString(ptr)
	var out map[string]any
	if err := json.Unmarshal([]byte(raw), &out); err != nil {
		return nil, &Error{Code: "ERR_STORAGE", Message: err.Error()}
	}
	ok, _ := out["ok"].(bool)
	if !ok {
		code, _ := out["error_code"].(string)
		msg, _ := out["error_message"].(string)
		if code == "" {
			code = "ERR_STORAGE"
		}
		return nil, &Error{Code: code, Message: msg}
	}
	return out, nil
}

func CreateRunner(cfg RunnerConfig) (*Runner, error) {
	cStore := C.CString(cfg.Store)
	defer C.free(unsafe.Pointer(cStore))
	cfgBytes, err := json.Marshal(cfg)
	if err != nil {
		return nil, err
	}
	cCfg := C.CString(string(cfgBytes))
	defer C.free(unsafe.Pointer(cCfg))
	ptr := C.fs_runner_new(cStore, cCfg)
	if ptr == nil {
		return nil, &Error{Code: "ERR_STORAGE", Message: "failed to create forkstep runner"}
	}
	return &Runner{ptr: ptr}, nil
}

func (r *Runner) Close() {
	if r.ptr != nil {
		C.fs_runner_free(r.ptr)
		r.ptr = nil
	}
}

func (r *Runner) Run(runID string, fn func(ctx *Context) error) error {
	cRunID := C.CString(runID)
	defer C.free(unsafe.Pointer(cRunID))
	var errPtr *C.char
	sess := C.fs_session_start(r.ptr, cRunID, &errPtr)
	if sess == nil {
		_, err := takeJSON(errPtr)
		return err
	}
	defer C.fs_session_free(sess)
	ctx := &Context{ptr: sess}

	runErr := fn(ctx)
	var status, code, msg string
	if runErr == nil {
		status = "ok"
	} else if fe, ok := runErr.(*Error); ok && fe.Code == "ERR_RUN_SUSPENDED" {
		status = "suspended"
	} else {
		status = "err"
		code = "ERR_STORAGE"
		msg = runErr.Error()
		if fe, ok := runErr.(*Error); ok {
			code = fe.Code
			msg = fe.Message
		}
	}
	cStatus := C.CString(status)
	cCode := C.CString(code)
	cMsg := C.CString(msg)
	defer C.free(unsafe.Pointer(cStatus))
	defer C.free(unsafe.Pointer(cCode))
	defer C.free(unsafe.Pointer(cMsg))
	_, finErr := takeJSON(C.fs_session_finish(sess, cStatus, cCode, cMsg))
	if runErr != nil {
		return runErr
	}
	return finErr
}

func Step[T any](ctx *Context, name string, fn func() (T, error)) (T, error) {
	var zero T
	cName := C.CString(name)
	defer C.free(unsafe.Pointer(cName))
	res, err := takeJSON(C.fs_session_begin_step(ctx.ptr, cName))
	if err != nil {
		return zero, err
	}
	if action, _ := res["action"].(string); action == "replay" {
		b64, _ := res["payload_b64"].(string)
		raw, err := base64.StdEncoding.DecodeString(b64)
		if err != nil {
			return zero, err
		}
		var val T
		if err := json.Unmarshal(raw, &val); err != nil {
			return zero, err
		}
		return val, nil
	}

	stepKey, _ := res["step_key"].(string)
	seqF, _ := res["seq"].(float64)
	seq := uint64(seqF)
	startedF, _ := res["started_at_ms"].(float64)
	started := int64(startedF)
	cKey := C.CString(stepKey)
	defer C.free(unsafe.Pointer(cKey))

	attempt := uint32(1)
	for {
		val, fnErr := fn()
		if fnErr == nil {
			raw, err := json.Marshal(val)
			if err != nil {
				return zero, err
			}
			cB64 := C.CString(base64.StdEncoding.EncodeToString(raw))
			defer C.free(unsafe.Pointer(cB64))
			cres, err := takeJSON(C.fs_session_complete_step(ctx.ptr, cKey, C.uint64_t(seq), cB64, C.int64_t(started), C.uint32_t(attempt)))
			if err != nil {
				return zero, err
			}
			if eb64, ok := cres["payload_b64"].(string); ok && eb64 != "" {
				eb, decErr := base64.StdEncoding.DecodeString(eb64)
				if decErr != nil {
					return zero, decErr
				}
				var effective T
				if umErr := json.Unmarshal(eb, &effective); umErr != nil {
					return zero, umErr
				}
				return effective, nil
			}
			return val, nil
		}
		cCode := C.CString("ERR_STEP_FAILED")
		cMsg := C.CString(fnErr.Error())
		fres, err := takeJSON(C.fs_session_fail_step(ctx.ptr, cKey, cCode, cMsg, 1, C.uint32_t(attempt), C.int64_t(started)))
		C.free(unsafe.Pointer(cCode))
		C.free(unsafe.Pointer(cMsg))
		if err != nil {
			return zero, err
		}
		if exhausted, _ := fres["exhausted"].(bool); exhausted {
			ec, _ := fres["error_code"].(string)
			em, _ := fres["error_message"].(string)
			return zero, &Error{Code: ec, Message: em}
		}
		delayF, _ := fres["retry_delay_ms"].(float64)
		time.Sleep(time.Duration(delayF) * time.Millisecond)
		attempt++
	}
}

func (c *Context) Sleep(name string, durationMs uint64) error {
	cName := C.CString(name)
	defer C.free(unsafe.Pointer(cName))
	_, err := takeJSON(C.fs_session_sleep(c.ptr, cName, C.uint64_t(durationMs)))
	return err
}

func (c *Context) WaitForSignal(name string, timeoutMs int64, out any) error {
	cName := C.CString(name)
	defer C.free(unsafe.Pointer(cName))
	res, err := takeJSON(C.fs_session_wait_for_signal(c.ptr, cName, C.int64_t(timeoutMs)))
	if err != nil {
		return err
	}
	b64, _ := res["payload_b64"].(string)
	raw, err := base64.StdEncoding.DecodeString(b64)
	if err != nil {
		return err
	}
	return json.Unmarshal(raw, out)
}

func (c *Context) Now() (int64, error) {
	res, err := takeJSON(C.fs_session_now(c.ptr))
	if err != nil {
		return 0, err
	}
	v, _ := res["value"].(float64)
	return int64(v), nil
}

func (c *Context) UUID() (string, error) {
	res, err := takeJSON(C.fs_session_uuid(c.ptr))
	if err != nil {
		return "", err
	}
	v, _ := res["value"].(string)
	return v, nil
}

func (c *Context) RecordMetric(key string, value float64) error {
	cKey := C.CString(key)
	defer C.free(unsafe.Pointer(cKey))
	_, err := takeJSON(C.fs_session_record_metric(c.ptr, cKey, C.double(value)))
	return err
}

func (c *Context) Version(changeID string, minSupported, maxSupported uint32) (uint32, error) {
	cID := C.CString(changeID)
	defer C.free(unsafe.Pointer(cID))
	res, err := takeJSON(C.fs_session_version(c.ptr, cID, C.uint32_t(minSupported), C.uint32_t(maxSupported)))
	if err != nil {
		return 0, err
	}
	v, _ := res["value"].(float64)
	return uint32(v), nil
}

// Parallel executes named branch callbacks concurrently under a single replay-stable group.
func Parallel[T any](ctx *Context, groupName string, tasks map[string]func() (T, error)) (map[string]T, error) {
	cGroup := C.CString(groupName)
	defer C.free(unsafe.Pointer(cGroup))
	gres, err := takeJSON(C.fs_session_begin_parallel_group(ctx.ptr, cGroup))
	if err != nil {
		return nil, err
	}
	groupKey, _ := gres["group_key"].(string)
	cGroupKey := C.CString(groupKey)
	defer C.free(unsafe.Pointer(cGroupKey))

	type branchOutcome struct {
		name string
		val  T
		err  error
	}

	var mu sync.Mutex
	var wg sync.WaitGroup
	outcomes := make(chan branchOutcome, len(tasks))

	for name, fn := range tasks {
		wg.Add(1)
		go func(branchName string, branchFn func() (T, error)) {
			defer wg.Done()
			cBranch := C.CString(branchName)
			mu.Lock()
			bres, bErr := takeJSON(C.fs_session_begin_parallel_branch(ctx.ptr, cGroupKey, cBranch))
			mu.Unlock()
			C.free(unsafe.Pointer(cBranch))
			if bErr != nil {
				outcomes <- branchOutcome{name: branchName, err: bErr}
				return
			}
			if action, _ := bres["action"].(string); action == "replay" {
				b64, _ := bres["payload_b64"].(string)
				raw, decErr := base64.StdEncoding.DecodeString(b64)
				if decErr != nil {
					outcomes <- branchOutcome{name: branchName, err: decErr}
					return
				}
				var val T
				if umErr := json.Unmarshal(raw, &val); umErr != nil {
					outcomes <- branchOutcome{name: branchName, err: umErr}
					return
				}
				outcomes <- branchOutcome{name: branchName, val: val}
				return
			}
			stepKey, _ := bres["step_key"].(string)
			seqF, _ := bres["seq"].(float64)
			startedF, _ := bres["started_at_ms"].(float64)
			val, fnErr := branchFn()
			if fnErr != nil {
				outcomes <- branchOutcome{name: branchName, err: fnErr}
				return
			}
			raw, mErr := json.Marshal(val)
			if mErr != nil {
				outcomes <- branchOutcome{name: branchName, err: mErr}
				return
			}
			cKey := C.CString(stepKey)
			cB64 := C.CString(base64.StdEncoding.EncodeToString(raw))
			mu.Lock()
			cres, cErr := takeJSON(C.fs_session_complete_step(ctx.ptr, cKey, C.uint64_t(uint64(seqF)), cB64, C.int64_t(int64(startedF)), 1))
			mu.Unlock()
			C.free(unsafe.Pointer(cKey))
			C.free(unsafe.Pointer(cB64))
			if cErr != nil {
				outcomes <- branchOutcome{name: branchName, err: cErr}
				return
			}
			if eb64, ok := cres["payload_b64"].(string); ok && eb64 != "" {
				eb, decErr := base64.StdEncoding.DecodeString(eb64)
				if decErr != nil {
					outcomes <- branchOutcome{name: branchName, err: decErr}
					return
				}
				var effective T
				if umErr := json.Unmarshal(eb, &effective); umErr != nil {
					outcomes <- branchOutcome{name: branchName, err: umErr}
					return
				}
				outcomes <- branchOutcome{name: branchName, val: effective}
				return
			}
			outcomes <- branchOutcome{name: branchName, val: val}
		}(name, fn)
	}

	wg.Wait()
	close(outcomes)

	out := make(map[string]T, len(tasks))
	for o := range outcomes {
		if o.err != nil {
			return nil, o.err
		}
		out[o.name] = o.val
	}

	if _, err := takeJSON(C.fs_session_finish_parallel_group(ctx.ptr, cGroupKey)); err != nil {
		return nil, err
	}
	return out, nil
}

func (r *Runner) Fork(sourceRunID string, opts ForkOptions) (*ForkHandle, error) {
	payload := map[string]any{
		"from_step":  opts.FromStep,
		"new_run_id": opts.NewRunID,
	}
	if len(opts.Overrides) > 0 {
		ov := map[string]string{}
		for k, v := range opts.Overrides {
			b, err := json.Marshal(v)
			if err != nil {
				return nil, err
			}
			ov[k] = base64.StdEncoding.EncodeToString(b)
		}
		payload["overrides_b64"] = ov
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, err
	}
	cSrc := C.CString(sourceRunID)
	cOpts := C.CString(string(raw))
	defer C.free(unsafe.Pointer(cSrc))
	defer C.free(unsafe.Pointer(cOpts))
	res, err := takeJSON(C.fs_runner_fork(r.ptr, cSrc, cOpts))
	if err != nil {
		return nil, err
	}
	hb, _ := json.Marshal(res["handle"])
	var h ForkHandle
	_ = json.Unmarshal(hb, &h)
	return &h, nil
}

func (r *Runner) Signal(runID, signalName string, payload any) error {
	raw, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	cRun := C.CString(runID)
	cSig := C.CString(signalName)
	cB64 := C.CString(base64.StdEncoding.EncodeToString(raw))
	defer C.free(unsafe.Pointer(cRun))
	defer C.free(unsafe.Pointer(cSig))
	defer C.free(unsafe.Pointer(cB64))
	_, err = takeJSON(C.fs_runner_signal(r.ptr, cRun, cSig, cB64))
	return err
}

func (r *Runner) Inspect(runID string) (*RunTrace, error) {
	cRun := C.CString(runID)
	defer C.free(unsafe.Pointer(cRun))
	res, err := takeJSON(C.fs_runner_inspect(r.ptr, cRun))
	if err != nil {
		return nil, err
	}
	tb, _ := json.Marshal(res["trace"])
	var tr RunTrace
	if err := json.Unmarshal(tb, &tr); err != nil {
		return nil, err
	}
	return &tr, nil
}

func (r *Runner) ListRuns() ([]string, error) {
	res, err := takeJSON(C.fs_runner_list_runs(r.ptr))
	if err != nil {
		return nil, err
	}
	rb, _ := json.Marshal(res["runs"])
	var runs []string
	if err := json.Unmarshal(rb, &runs); err != nil {
		return nil, err
	}
	return runs, nil
}

func (r *Runner) ListDueRuns(limit uint64) ([]string, error) {
	res, err := takeJSON(C.fs_runner_list_due_runs(r.ptr, C.uint64_t(limit)))
	if err != nil {
		return nil, err
	}
	rb, _ := json.Marshal(res["runs"])
	var runs []string
	if err := json.Unmarshal(rb, &runs); err != nil {
		return nil, err
	}
	return runs, nil
}

func (r *Runner) Cancel(runID, reason string) error {
	cRun := C.CString(runID)
	defer C.free(unsafe.Pointer(cRun))
	var cReason *C.char
	if reason != "" {
		cReason = C.CString(reason)
		defer C.free(unsafe.Pointer(cReason))
	}
	_, err := takeJSON(C.fs_runner_cancel(r.ptr, cRun, cReason))
	return err
}

func (r *Runner) Delete(runID string, force bool) error {
	cRun := C.CString(runID)
	defer C.free(unsafe.Pointer(cRun))
	forceInt := C.int(0)
	if force {
		forceInt = 1
	}
	_, err := takeJSON(C.fs_runner_delete(r.ptr, cRun, forceInt))
	return err
}

func (r *Runner) GCBlobs() (*GcReport, error) {
	return r.GCBlobsWithGrace(-1)
}

func (r *Runner) GCBlobsWithGrace(minAgeMs int64) (*GcReport, error) {
	res, err := takeJSON(C.fs_runner_gc_blobs(r.ptr, C.int64_t(minAgeMs)))
	if err != nil {
		return nil, err
	}
	rb, _ := json.Marshal(res["report"])
	var report GcReport
	if err := json.Unmarshal(rb, &report); err != nil {
		return nil, err
	}
	return &report, nil
}
