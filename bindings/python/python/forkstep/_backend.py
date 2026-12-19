from __future__ import annotations

import base64
import ctypes
import json
import os
import sys
from pathlib import Path
from typing import Any


class ForkstepError(Exception):
    def __init__(self, code: str, message: str) -> None:
        super().__init__(message)
        self.code = code
        self.message = message


def _find_cdylib() -> Path:
    env_path = os.environ.get("FORKSTEP_FFI_LIB")
    if env_path and Path(env_path).exists():
        return Path(env_path)
    if sys.platform == "darwin":
        name = "libforkstep_ffi.dylib"
    elif sys.platform == "win32":
        name = "forkstep_ffi.dll"
    else:
        name = "libforkstep_ffi.so"

    here = Path(__file__).resolve()
    candidates = [
        here.parents[4] / "target" / "release" / name,
        here.parents[4] / "target" / "debug" / name,
        here.parents[3] / "target" / "release" / name,
        here.parent / name,
    ]
    for c in candidates:
        if c.exists():
            return c
    raise RuntimeError(
        f"Could not locate {name}. Run `cargo build --release -p forkstep-ffi` or set FORKSTEP_FFI_LIB."
    )


_LIB: ctypes.CDLL | None = None


def _lib() -> ctypes.CDLL:
    global _LIB
    if _LIB is not None:
        return _LIB
    lib = ctypes.CDLL(str(_find_cdylib()))

    lib.fs_runner_new.argtypes = [ctypes.c_char_p, ctypes.c_char_p]
    lib.fs_runner_new.restype = ctypes.c_void_p

    lib.fs_runner_free.argtypes = [ctypes.c_void_p]
    lib.fs_runner_free.restype = None

    lib.fs_string_free.argtypes = [ctypes.c_void_p]
    lib.fs_string_free.restype = None

    lib.fs_session_start.argtypes = [
        ctypes.c_void_p,
        ctypes.c_char_p,
        ctypes.POINTER(ctypes.c_void_p),
    ]
    lib.fs_session_start.restype = ctypes.c_void_p

    lib.fs_session_begin_step.argtypes = [ctypes.c_void_p, ctypes.c_char_p]
    lib.fs_session_begin_step.restype = ctypes.c_void_p

    lib.fs_session_complete_step.argtypes = [
        ctypes.c_void_p,
        ctypes.c_char_p,
        ctypes.c_uint64,
        ctypes.c_char_p,
        ctypes.c_int64,
        ctypes.c_uint32,
    ]
    lib.fs_session_complete_step.restype = ctypes.c_void_p

    lib.fs_session_fail_step.argtypes = [
        ctypes.c_void_p,
        ctypes.c_char_p,
        ctypes.c_char_p,
        ctypes.c_char_p,
        ctypes.c_int,
        ctypes.c_uint32,
        ctypes.c_int64,
    ]
    lib.fs_session_fail_step.restype = ctypes.c_void_p

    lib.fs_session_now.argtypes = [ctypes.c_void_p]
    lib.fs_session_now.restype = ctypes.c_void_p

    lib.fs_session_uuid.argtypes = [ctypes.c_void_p]
    lib.fs_session_uuid.restype = ctypes.c_void_p

    lib.fs_session_record_metric.argtypes = [
        ctypes.c_void_p,
        ctypes.c_char_p,
        ctypes.c_double,
    ]
    lib.fs_session_record_metric.restype = ctypes.c_void_p

    lib.fs_session_sleep.argtypes = [
        ctypes.c_void_p,
        ctypes.c_char_p,
        ctypes.c_uint64,
    ]
    lib.fs_session_sleep.restype = ctypes.c_void_p

    lib.fs_session_wait_for_signal.argtypes = [
        ctypes.c_void_p,
        ctypes.c_char_p,
        ctypes.c_int64,
    ]
    lib.fs_session_wait_for_signal.restype = ctypes.c_void_p

    lib.fs_session_finish.argtypes = [
        ctypes.c_void_p,
        ctypes.c_char_p,
        ctypes.c_char_p,
        ctypes.c_char_p,
    ]
    lib.fs_session_finish.restype = ctypes.c_void_p

    lib.fs_session_free.argtypes = [ctypes.c_void_p]
    lib.fs_session_free.restype = None

    lib.fs_runner_fork.argtypes = [ctypes.c_void_p, ctypes.c_char_p, ctypes.c_char_p]
    lib.fs_runner_fork.restype = ctypes.c_void_p

    lib.fs_runner_signal.argtypes = [
        ctypes.c_void_p,
        ctypes.c_char_p,
        ctypes.c_char_p,
        ctypes.c_char_p,
    ]
    lib.fs_runner_signal.restype = ctypes.c_void_p

    lib.fs_runner_inspect.argtypes = [ctypes.c_void_p, ctypes.c_char_p]
    lib.fs_runner_inspect.restype = ctypes.c_void_p

    lib.fs_runner_list_runs.argtypes = [ctypes.c_void_p]
    lib.fs_runner_list_runs.restype = ctypes.c_void_p

    lib.fs_runner_list_due_runs.argtypes = [ctypes.c_void_p, ctypes.c_uint64]
    lib.fs_runner_list_due_runs.restype = ctypes.c_void_p

    lib.fs_runner_cancel.argtypes = [ctypes.c_void_p, ctypes.c_char_p, ctypes.c_char_p]
    lib.fs_runner_cancel.restype = ctypes.c_void_p

    lib.fs_runner_delete.argtypes = [ctypes.c_void_p, ctypes.c_char_p, ctypes.c_int]
    lib.fs_runner_delete.restype = ctypes.c_void_p

    lib.fs_runner_gc_blobs.argtypes = [ctypes.c_void_p, ctypes.c_int64]
    lib.fs_runner_gc_blobs.restype = ctypes.c_void_p

    lib.fs_session_version.argtypes = [
        ctypes.c_void_p,
        ctypes.c_char_p,
        ctypes.c_uint32,
        ctypes.c_uint32,
    ]
    lib.fs_session_version.restype = ctypes.c_void_p

    lib.fs_session_begin_parallel_group.argtypes = [ctypes.c_void_p, ctypes.c_char_p]
    lib.fs_session_begin_parallel_group.restype = ctypes.c_void_p

    lib.fs_session_begin_parallel_branch.argtypes = [
        ctypes.c_void_p,
        ctypes.c_char_p,
        ctypes.c_char_p,
    ]
    lib.fs_session_begin_parallel_branch.restype = ctypes.c_void_p

    lib.fs_session_finish_parallel_group.argtypes = [ctypes.c_void_p, ctypes.c_char_p]
    lib.fs_session_finish_parallel_group.restype = ctypes.c_void_p

    _LIB = lib
    return lib


def take_json(ptr: int | None) -> dict[str, Any]:
    if not ptr:
        raise ForkstepError("ERR_STORAGE", "FFI returned null pointer")
    try:
        raw = ctypes.cast(ptr, ctypes.c_char_p).value
        data = json.loads(raw.decode("utf-8")) if raw else {}
    finally:
        _lib().fs_string_free(ptr)
    if not data.get("ok", False):
        raise ForkstepError(
            data.get("error_code", "ERR_STORAGE"),
            data.get("error_message", "unknown error"),
        )
    return data


def encode_payload(value: Any) -> str:
    raw = json.dumps(value, separators=(",", ":"), sort_keys=True).encode("utf-8")
    return base64.b64encode(raw).decode("ascii")


def decode_payload(b64: str) -> Any:
    raw = base64.b64decode(b64.encode("ascii"))
    return json.loads(raw.decode("utf-8"))
