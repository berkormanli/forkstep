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
			_, err = takeJSON(C.fs_session_complete_step(ctx.ptr, cKey, C.uint64_t(seq), cB64, C.int64_t(started), C.uint32_t(attempt)))
			return val, err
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
