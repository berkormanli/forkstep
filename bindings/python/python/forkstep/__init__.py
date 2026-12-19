from __future__ import annotations

import asyncio
import ctypes
import inspect
import json
import time
from typing import Any, Awaitable, Callable, TypeVar

from ._backend import ForkstepError, _lib, decode_payload, encode_payload, take_json

T = TypeVar("T")

__all__ = [
    "ForkstepError",
    "WorkflowContext",
    "Runner",
    "create_runner",
]


class WorkflowContext:
    def __init__(self, session_ptr: int) -> None:
        self._ptr = session_ptr

    async def step(self, name: str, fn: Callable[[], T | Awaitable[T]]) -> T:
        res = take_json(_lib().fs_session_begin_step(self._ptr, name.encode("utf-8")))
        if res["action"] == "replay":
            return decode_payload(res["payload_b64"])

        step_key = res["step_key"]
        seq = int(res["seq"])
        attempt = 1
        while True:
            started_at_ms = int(res.get("started_at_ms", int(time.time() * 1000)))
            try:
                out = fn()
                if inspect.isawaitable(out):
                    out = await out
                payload_b64 = encode_payload(out)
                cres = take_json(
                    _lib().fs_session_complete_step(
                        self._ptr,
                        step_key.encode("utf-8"),
                        seq,
                        payload_b64.encode("ascii"),
                        started_at_ms,
                        attempt,
                    )
                )
                return decode_payload(cres["payload_b64"]) if "payload_b64" in cres else out
            except ForkstepError:
                raise
            except Exception as exc:
                fres = take_json(
                    _lib().fs_session_fail_step(
                        self._ptr,
                        step_key.encode("utf-8"),
                        b"ERR_STEP_FAILED",
                        str(exc).encode("utf-8"),
                        1,
                        attempt,
                        started_at_ms,
                    )
                )
                if fres.get("exhausted"):
                    raise ForkstepError(
                        fres.get("error_code", "ERR_STEP_EXHAUSTED"),
                        fres.get("error_message", str(exc)),
                    ) from exc
                delay_ms = int(fres.get("retry_delay_ms", 1))
                await asyncio.sleep(delay_ms / 1000.0)
                attempt += 1

    def step_sync(self, name: str, fn: Callable[[], T]) -> T:
        res = take_json(_lib().fs_session_begin_step(self._ptr, name.encode("utf-8")))
        if res["action"] == "replay":
            return decode_payload(res["payload_b64"])
        step_key = res["step_key"]
        seq = int(res["seq"])
        attempt = 1
        while True:
            started_at_ms = int(res.get("started_at_ms", int(time.time() * 1000)))
            try:
                out = fn()
                cres = take_json(
                    _lib().fs_session_complete_step(
                        self._ptr,
                        step_key.encode("utf-8"),
                        seq,
                        encode_payload(out).encode("ascii"),
                        started_at_ms,
                        attempt,
                    )
                )
                return decode_payload(cres["payload_b64"]) if "payload_b64" in cres else out
            except ForkstepError:
                raise
            except Exception as exc:
                fres = take_json(
                    _lib().fs_session_fail_step(
                        self._ptr,
                        step_key.encode("utf-8"),
                        b"ERR_STEP_FAILED",
                        str(exc).encode("utf-8"),
                        1,
                        attempt,
                        started_at_ms,
                    )
                )
                if fres.get("exhausted"):
                    raise ForkstepError(
                        fres.get("error_code", "ERR_STEP_EXHAUSTED"),
                        fres.get("error_message", str(exc)),
                    ) from exc
                time.sleep(int(fres.get("retry_delay_ms", 1)) / 1000.0)
                attempt += 1

    async def sleep(self, name: str, duration_ms: int) -> None:
        take_json(_lib().fs_session_sleep(self._ptr, name.encode("utf-8"), int(duration_ms)))

    async def wait_for_signal(self, name: str, timeout_ms: int | None = None) -> Any:
        t = int(timeout_ms) if timeout_ms is not None else -1
        res = take_json(_lib().fs_session_wait_for_signal(self._ptr, name.encode("utf-8"), t))
        return decode_payload(res["payload_b64"])

    def now(self) -> int:
        res = take_json(_lib().fs_session_now(self._ptr))
        return int(res["value"])

    def uuid(self) -> str:
        res = take_json(_lib().fs_session_uuid(self._ptr))
        return str(res["value"])

    def record_metric(self, key: str, value: float) -> None:
        take_json(_lib().fs_session_record_metric(self._ptr, key.encode("utf-8"), float(value)))

    def version(self, change_id: str, min_supported: int, max_supported: int) -> int:
        res = take_json(
            _lib().fs_session_version(
                self._ptr,
                change_id.encode("utf-8"),
                int(min_supported),
                int(max_supported),
            )
        )
        return int(res["value"])

    async def parallel(
        self,
        group_name: str,
        tasks: dict[str, Callable[[], T | Awaitable[T]]],
    ) -> dict[str, T]:
        gres = take_json(
            _lib().fs_session_begin_parallel_group(self._ptr, group_name.encode("utf-8"))
        )
        group_key = str(gres["group_key"])

        async def run_branch(branch_name: str, fn: Callable[[], T | Awaitable[T]]) -> tuple[str, T]:
            bres = take_json(
                _lib().fs_session_begin_parallel_branch(
                    self._ptr,
                    group_key.encode("utf-8"),
                    branch_name.encode("utf-8"),
                )
            )
            if bres["action"] == "replay":
                return branch_name, decode_payload(bres["payload_b64"])
            step_key = str(bres["step_key"])
            seq = int(bres["seq"])
            started_at_ms = int(bres.get("started_at_ms", int(time.time() * 1000)))
            out = fn()
            if inspect.isawaitable(out):
                out = await out
            cres = take_json(
                _lib().fs_session_complete_step(
                    self._ptr,
                    step_key.encode("utf-8"),
                    seq,
                    encode_payload(out).encode("ascii"),
                    started_at_ms,
                    1,
                )
            )
            return branch_name, (decode_payload(cres["payload_b64"]) if "payload_b64" in cres else out)

        pairs = await asyncio.gather(
            *(run_branch(name, fn) for name, fn in tasks.items())
        )
        take_json(
            _lib().fs_session_finish_parallel_group(self._ptr, group_key.encode("utf-8"))
        )
        return dict(pairs)


class Runner:
    def __init__(self, store: str, **config: Any) -> None:
        cfg_json = json.dumps(config).encode("utf-8") if config else None
        ptr = _lib().fs_runner_new(store.encode("utf-8"), cfg_json)
        if not ptr:
            raise ForkstepError("ERR_STORAGE", f"failed to initialize runner for store `{store}`")
        self._ptr = ptr

    def __del__(self) -> None:
        ptr = getattr(self, "_ptr", None)
        if ptr:
            _lib().fs_runner_free(ptr)
            self._ptr = None

    def _start_session(self, run_id: str) -> int:
        err_ptr = ctypes.c_void_p()
        sess = _lib().fs_session_start(self._ptr, run_id.encode("utf-8"), ctypes.byref(err_ptr))
        if not sess:
            take_json(err_ptr.value)
        return sess

    async def run(self, run_id: str, workflow_fn: Callable[[WorkflowContext], Awaitable[T]]) -> T:
        sess = self._start_session(run_id)
        ctx = WorkflowContext(sess)
        try:
            res = workflow_fn(ctx)
            if inspect.isawaitable(res):
                res = await res
            take_json(_lib().fs_session_finish(sess, b"ok", b"", b""))
            return res
        except ForkstepError as exc:
            if exc.code == "ERR_RUN_SUSPENDED":
                take_json(_lib().fs_session_finish(sess, b"suspended", b"", b""))
            else:
                take_json(
                    _lib().fs_session_finish(
                        sess, b"err", exc.code.encode("utf-8"), exc.message.encode("utf-8")
                    )
                )
            raise
        except Exception as exc:
            take_json(
                _lib().fs_session_finish(
                    sess, b"err", b"ERR_STORAGE", str(exc).encode("utf-8")
                )
            )
            raise
        finally:
            _lib().fs_session_free(sess)

    def run_sync(self, run_id: str, workflow_fn: Callable[[WorkflowContext], T]) -> T:
        sess = self._start_session(run_id)
        ctx = WorkflowContext(sess)
        try:
            res = workflow_fn(ctx)
            take_json(_lib().fs_session_finish(sess, b"ok", b"", b""))
            return res
        except ForkstepError as exc:
            if exc.code == "ERR_RUN_SUSPENDED":
                take_json(_lib().fs_session_finish(sess, b"suspended", b"", b""))
            else:
                take_json(
                    _lib().fs_session_finish(
                        sess, b"err", exc.code.encode("utf-8"), exc.message.encode("utf-8")
                    )
                )
            raise
        finally:
            _lib().fs_session_free(sess)

    def fork(
        self,
        source_run_id: str,
        *,
        from_step: str | int,
        new_run_id: str,
        overrides: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "from_step": from_step,
            "new_run_id": new_run_id,
        }
        if overrides:
            payload["overrides_b64"] = {k: encode_payload(v) for k, v in overrides.items()}
        res = take_json(
            _lib().fs_runner_fork(
                self._ptr,
                source_run_id.encode("utf-8"),
                json.dumps(payload).encode("utf-8"),
            )
        )
        return res["handle"]

    def signal(self, run_id: str, signal_name: str, payload: Any) -> None:
        take_json(
            _lib().fs_runner_signal(
                self._ptr,
                run_id.encode("utf-8"),
                signal_name.encode("utf-8"),
                encode_payload(payload).encode("ascii"),
            )
        )

    def inspect(self, run_id: str) -> dict[str, Any]:
        res = take_json(_lib().fs_runner_inspect(self._ptr, run_id.encode("utf-8")))
        return res["trace"]

    def list_runs(self) -> list[str]:
        res = take_json(_lib().fs_runner_list_runs(self._ptr))
        return res["runs"]

    def list_due_runs(self, limit: int = 100) -> list[str]:
        res = take_json(_lib().fs_runner_list_due_runs(self._ptr, int(limit)))
        return res["runs"]

    def cancel(self, run_id: str, reason: str | None = None) -> None:
        rsn = reason.encode("utf-8") if reason is not None else None
        take_json(_lib().fs_runner_cancel(self._ptr, run_id.encode("utf-8"), rsn))

    def delete(self, run_id: str, force: bool = False) -> None:
        take_json(
            _lib().fs_runner_delete(self._ptr, run_id.encode("utf-8"), 1 if force else 0)
        )

    def gc_blobs(self, min_age_ms: int | None = None) -> dict[str, Any]:
        arg = -1 if min_age_ms is None else int(min_age_ms)
        res = take_json(_lib().fs_runner_gc_blobs(self._ptr, arg))
        return res["report"]


def create_runner(
    *,
    store: str,
    inline_threshold_bytes: int | None = None,
    lease_ttl_ms: int | None = None,
    replay_mode: str | None = None,
    default_retry: dict[str, Any] | None = None,
    encryption_key_hex: str | None = None,
    encryption_key_id: str | None = None,
    redact_fields: list[str] | None = None,
) -> Runner:
    cfg: dict[str, Any] = {}
    if inline_threshold_bytes is not None:
        cfg["inline_threshold_bytes"] = inline_threshold_bytes
    if lease_ttl_ms is not None:
        cfg["lease_ttl_ms"] = lease_ttl_ms
    if replay_mode is not None:
        cfg["replay_mode"] = replay_mode
    if default_retry is not None:
        cfg["default_retry"] = default_retry
    if encryption_key_hex is not None:
        cfg["encryption_key_hex"] = encryption_key_hex
    if encryption_key_id is not None:
        cfg["encryption_key_id"] = encryption_key_id
    if redact_fields is not None:
        cfg["redact_fields"] = redact_fields
    return Runner(store, **cfg)
