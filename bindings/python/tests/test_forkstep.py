import asyncio

import pytest
from forkstep import ForkstepError, create_runner


def test_1_async_crash_recovery_fork_overrides_and_inspect(tmp_path):
    db = str(tmp_path / "py_runs.db")
    runner = create_runner(store=db, default_retry={"max_attempts": 1, "initial_ms": 1, "backoff": 1.0})

    calls = {"plan": 0}
    crashed = {"done": False}

    async def wf(ctx):
        plan = await ctx.step("plan", lambda: (calls.__setitem__("plan", calls["plan"] + 1) or "plan-a"))
        ctx.record_metric("tokens_in", 333)

        def run_code():
            if not crashed["done"]:
                crashed["done"] = True
                raise RuntimeError("boom inside code step")
            return f"impl:{plan}"

        return await ctx.step("code", run_code)

    with pytest.raises(ForkstepError) as ei:
        asyncio.run(runner.run("agent-101", wf))
    assert ei.value.code == "ERR_STEP_EXHAUSTED"
    assert calls["plan"] == 1

    # Resume replays "plan" without re-running it
    assert asyncio.run(runner.run("agent-101", wf)) == "impl:plan-a"
    assert calls["plan"] == 1

    # Fork by step name with override
    handle = runner.fork(
        "agent-101",
        from_step="plan",
        new_run_id="agent-101-v2",
        overrides={"plan#0": "plan-override"},
    )
    assert handle["new_run_id"] == "agent-101-v2"
    assert asyncio.run(runner.run("agent-101-v2", wf)) == "impl:plan-override"
    assert calls["plan"] == 1

    # Fork by sequence number
    h_seq = runner.fork("agent-101-v2", from_step=2, new_run_id="agent-101-v3")
    assert h_seq["new_run_id"] == "agent-101-v3"
    assert asyncio.run(runner.run("agent-101-v3", wf)) == "impl:plan-override"

    trace = runner.inspect("agent-101-v3")
    assert trace["status"] == "completed"
    assert len(trace["ancestry"]) == 3


def test_2_sync_run_retries_and_exhaustion(tmp_path):
    db = str(tmp_path / "py_sync.db")
    runner = create_runner(store=db, default_retry={"max_attempts": 3, "initial_ms": 1, "backoff": 1.0})

    attempts = {"n": 0}

    def flaky():
        attempts["n"] += 1
        if attempts["n"] < 3:
            raise RuntimeError("transient error")
        return {"ok": True}

    def sync_wf(ctx):
        a = ctx.step_sync("fetch", flaky)
        return f"sync:{a['ok']}"

    assert runner.run_sync("sync-ok", sync_wf) == "sync:True"
    assert attempts["n"] == 3

    def always_bad(ctx):
        return ctx.step_sync("bad", lambda: (_ for _ in ()).throw(RuntimeError("permanent")))

    with pytest.raises(ForkstepError) as ei:
        runner.run_sync("sync-fail", always_bad)
    assert ei.value.code == "ERR_STEP_EXHAUSTED"


def test_3_strict_vs_lenient_determinism(tmp_path):
    db = str(tmp_path / "py_det.db")
    strict = create_runner(store=db, replay_mode="strict")

    strict.run_sync("det-1", lambda ctx: ctx.step_sync("alpha", lambda: 1))
    with pytest.raises(ForkstepError) as ei:
        strict.run_sync("det-1", lambda ctx: ctx.step_sync("beta", lambda: 2))
    assert ei.value.code == "ERR_NONDETERMINISM"

    lenient = create_runner(store=db, replay_mode="lenient")
    assert lenient.run_sync("det-1", lambda ctx: ctx.step_sync("beta", lambda: 2)) == 2


def test_4_blob_offloading_above_16kib(tmp_path):
    db = str(tmp_path / "py_blob.db")
    runner = create_runner(store=db)
    big = "B" * 32_768

    assert runner.run_sync("blob-1", lambda ctx: ctx.step_sync("big", lambda: big)) == big
    trace = runner.inspect("blob-1")
    step = next(s for s in trace["steps"] if s["step_key"] == "big#0")
    assert step["payload_kind"] == "blob_ref"
    assert step["payload_bytes"] > 16_384

    # Replay returns exact large payload without invoking callback
    replayed = runner.run_sync(
        "blob-1",
        lambda ctx: ctx.step_sync("big", lambda: (_ for _ in ()).throw(RuntimeError("must replay"))),
    )
    assert replayed == big


def test_5_sleep_signal_suspension_clock_uuid_and_list_runs(tmp_path):
    db = str(tmp_path / "py_sig.db")
    runner = create_runner(store=db)

    async def sig_wf(ctx):
        t0 = ctx.now()
        u0 = ctx.uuid()
        await ctx.sleep("zero", 0)
        approved = await ctx.wait_for_signal("approve")
        return {"t0": t0, "u0": u0, "approved": approved}

    with pytest.raises(ForkstepError) as ei:
        asyncio.run(runner.run("sig-1", sig_wf))
    assert ei.value.code == "ERR_RUN_SUSPENDED"

    runner.signal("sig-1", "approve", {"by": "human"})
    out = asyncio.run(runner.run("sig-1", sig_wf))
    assert out["approved"] == {"by": "human"}
    assert len(out["u0"]) == 36

    async def sleep_wf(ctx):
        await ctx.sleep("later", 60_000)

    with pytest.raises(ForkstepError) as ei2:
        asyncio.run(runner.run("sleep-1", sleep_wf))
    assert ei2.value.code == "ERR_RUN_SUSPENDED"

    assert sorted(runner.list_runs()) == ["sig-1", "sleep-1"]


def test_6_lease_fencing(tmp_path):
    db = str(tmp_path / "py_lease.db")
    r_a = create_runner(store=db, lease_ttl_ms=30_000)
    r_b = create_runner(store=db, lease_ttl_ms=30_000)

    def contested():
        with pytest.raises(ForkstepError) as ei:
            r_b.run_sync("leased", lambda ctx: ctx.step_sync("x", lambda: 1))
        assert ei.value.code == "ERR_LEASE_HELD"
        return "ok"

    assert r_a.run_sync("leased", lambda ctx: ctx.step_sync("hold", contested)) == "ok"


def test_7_timeout_wake_index_lifecycle_gc_parallel_version_and_privacy(tmp_path):
    db = str(tmp_path / "py_v2.db")
    runner = create_runner(
        store=db,
        encryption_key_hex="01" * 32,
        encryption_key_id="k1",
        redact_fields=["api_key"],
    )

    # wait_for_signal timeout
    async def sig_timeout_wf(ctx):
        return await ctx.wait_for_signal("never", timeout_ms=40)

    with pytest.raises(ForkstepError) as ei:
        asyncio.run(runner.run("py-timeout", sig_timeout_wf))
    assert ei.value.code == "ERR_RUN_SUSPENDED"

    import time

    time.sleep(0.06)
    assert "py-timeout" in runner.list_due_runs(50)

    with pytest.raises(ForkstepError) as ei2:
        asyncio.run(runner.run("py-timeout", sig_timeout_wf))
    assert ei2.value.code == "ERR_SIGNAL_TIMEOUT"

    # parallel steps + version + redaction
    calls = {"a": 0, "b": 0}
    fail_b = {"yes": True}

    async def par_wf(ctx):
        v = ctx.version("v2-change", 1, 2)
        assert v == 2

        async def do_a():
            calls["a"] += 1
            return {"api_key": "sk-secret", "val": 10}

        async def do_b():
            calls["b"] += 1
            if fail_b["yes"]:
                fail_b["yes"] = False
                raise RuntimeError("transient branch error")
            return {"api_key": "sk-secret-2", "val": 20}

        return await ctx.parallel("fan", {"a": do_a, "b": do_b})

    with pytest.raises(RuntimeError):
        asyncio.run(runner.run("py-par", par_wf))
    res = asyncio.run(runner.run("py-par", par_wf))
    assert calls["a"] == 1
    assert calls["b"] == 2
    assert res["a"]["api_key"] == "[REDACTED]"
    assert res["b"]["api_key"] == "[REDACTED]"  # live == replay!
    assert res["b"]["val"] == 20

    # cancel, delete, gc_blobs
    runner.cancel("py-timeout", reason="cleanup")
    assert runner.inspect("py-timeout")["status"] == "cancelled"
    runner.delete("py-timeout")
    assert "py-timeout" not in runner.list_runs()

    big = "Z" * 32_768
    runner.run_sync("py-gc", lambda ctx: ctx.step_sync("big", lambda: big))
    runner.delete("py-gc")
    report_grace = runner.gc_blobs()
    assert len(report_grace["deleted_blobs"]) == 0
    assert report_grace["skipped_recent_blobs"] >= 1
    report = runner.gc_blobs(min_age_ms=0)
    assert len(report["deleted_blobs"]) >= 1
