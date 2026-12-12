"""API lifecycle regression tests; no simulator installation is required."""

import asyncio
import importlib.util
import logging
from pathlib import Path
from unittest.mock import AsyncMock, Mock, call

import pytest
from fastapi.testclient import TestClient


@pytest.fixture
def api(monkeypatch, caplog, tmp_path):
    monkeypatch.setenv("CAVISE_ADAPTER_STATE_DIR", str(tmp_path))
    spec = importlib.util.spec_from_file_location("component_api", Path(__file__).resolve().parents[1] / "main.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    caplog.set_level(logging.DEBUG, logger=module.logger.name)
    if hasattr(module, "_group_exists"):
        monkeypatch.setattr(module, "_group_exists", lambda pid: False)
    return module


@pytest.fixture
def client(api):
    yield TestClient(api.app)


@pytest.fixture
def process(api, monkeypatch):
    process = Mock(pid=12345, returncode=None)

    async def wait():
        process.returncode = 0
        return 0

    process.wait = AsyncMock(side_effect=wait)
    api.process = process
    if hasattr(api, "os"):
        monkeypatch.setattr(api.os, "killpg", process.send_signal)
    return process


def test_idle(client):
    assert client.get("/v1/status").json()["state"] == "IDLE"
    assert client.post("/v1/stop").json()["state"] == "IDLE"


def test_stop_and_repeat(api, client, process, caplog):
    assert client.post("/v1/stop").json() == {"state": "STOPPED", "pid": 12345, "returncode": 0}
    assert api.process is None
    assert client.post("/v1/stop").status_code == 200
    assert process.send_signal.call_count == 1
    assert "Process stopped" in caplog.text


def test_disappeared_process(api, client, process, caplog):
    process.send_signal.side_effect = ProcessLookupError()
    assert client.post("/v1/stop").status_code == 200
    assert api.process is None
    assert "already exited" in caplog.text


def test_signal_failure_can_retry(api, client, process, caplog):
    process.send_signal.side_effect = PermissionError("private detail")
    response = client.post("/v1/stop")
    assert response.status_code == 500
    assert "private detail" not in response.text
    assert api.process is process and not api.stop_requested
    assert any(record.exc_info for record in caplog.records)
    process.send_signal.side_effect = None
    assert client.post("/v1/stop").status_code == 200


def test_timeout_can_retry(api, client, process, monkeypatch, caplog):
    async def timeout(awaitable, timeout):
        awaitable.close()
        raise asyncio.TimeoutError()

    with monkeypatch.context() as patch:
        patch.setattr(api.asyncio, "wait_for", timeout)
        assert client.post("/v1/stop").status_code == 504
    assert api.process is process and api.stop_requested
    assert "Stop timed out" in caplog.text
    assert client.post("/v1/stop").status_code == 200
    assert process.send_signal.call_count == 1


def test_start_and_duplicate(api, client, monkeypatch, caplog):
    spawn = AsyncMock(return_value=Mock(pid=12345, returncode=None))
    monkeypatch.setattr(api.asyncio, "create_subprocess_exec", spawn)
    monkeypatch.setattr(Path, "is_file", lambda path: True)
    assert client.post("/v1/run?scenario=demo").status_code in (200, 202)
    assert client.get("/v1/status").json()["pid"] == 12345
    assert client.post("/v1/run?scenario=demo").status_code in (200, 409)
    assert spawn.await_count == 1
    assert "started" in caplog.text


def test_start_failure_can_retry(api, client, monkeypatch, caplog):
    spawn = AsyncMock(side_effect=FileNotFoundError("private executable"))
    monkeypatch.setattr(api.asyncio, "create_subprocess_exec", spawn)
    monkeypatch.setattr(Path, "is_file", lambda path: True)
    response = client.post("/v1/run?scenario=demo")
    assert response.status_code == 500
    assert "private executable" not in response.text
    assert api.process is None
    assert any(record.exc_info for record in caplog.records)
    spawn.side_effect = None
    spawn.return_value = Mock(pid=12345, returncode=None)
    assert client.post("/v1/run?scenario=demo").status_code in (200, 202)


def test_missing_config(client, monkeypatch, caplog):
    monkeypatch.setattr(Path, "is_file", lambda path: False)
    assert client.post("/v1/run?scenario=missing").status_code == 404
    assert "rejected" in caplog.text


def test_failed_exit_preserved(api, client, process):
    process.returncode = 1
    process.wait = AsyncMock(return_value=1)
    assert client.post("/v1/stop").json()["state"] == "FAILED"
    assert client.get("/v1/status").json()["state"] == "FAILED"


def test_nested_scenario(api, client, monkeypatch):
    spawn = AsyncMock(return_value=Mock(pid=12345, returncode=None))
    monkeypatch.setattr(api.asyncio, "create_subprocess_exec", spawn)
    monkeypatch.setattr(Path, "is_file", lambda path: True)
    assert client.post("/v1/run?scenario=advcp-scenarios/advcp_check").status_code == 200
    assert spawn.call_args.args[-1] == "/home/sumo/assets/advcp-scenarios/advcp_check/advcp_check.sumocfg"


def test_status_available_while_stopping(api, process):
    async def check():
        entered = asyncio.Event()
        finish = asyncio.Event()

        async def wait():
            entered.set()
            await finish.wait()
            process.returncode = 0

        process.wait = wait
        task = asyncio.create_task(api.stop())
        await entered.wait()
        try:
            result = await asyncio.wait_for(api.status(), timeout=1)
            assert result["state"] == "STOPPING"
        finally:
            finish.set()
            await task

    asyncio.run(check())


def test_shutdown_stops_tracked_process(api, process):
    with TestClient(api.app):
        pass
    assert api.process is None
    process.send_signal.assert_called_once_with(process.pid, api.signal.SIGINT)
    process.wait.assert_awaited_once()


def test_shutdown_kills_after_timeout(api, process, monkeypatch, tmp_path):
    """Escalation can release the reservation only after the group exits."""

    async def timeout(awaitable, timeout):
        awaitable.close()
        raise asyncio.TimeoutError()

    monkeypatch.setattr(api.asyncio, "wait_for", timeout)
    with TestClient(api.app):
        # SQLite belongs to the API thread. Simulate an existing reservation on disk.
        storage = api.Occupancy(tmp_path)
        storage.reserve()
        storage.started(process.pid)
        storage.close()
    assert process.send_signal.call_args_list == [call(process.pid, api.signal.SIGINT), call(process.pid, api.signal.SIGKILL)]
    process.kill.assert_not_called()
    process.wait.assert_awaited_once()
    assert process.returncode == 0
    restored = api.Occupancy(tmp_path)
    assert not restored.uncertain
    restored.close()


def test_shutdown_after_process_disappears(api, process, monkeypatch):
    async def timeout(awaitable, timeout):
        awaitable.close()
        raise asyncio.TimeoutError()

    monkeypatch.setattr(api.asyncio, "wait_for", timeout)
    process.kill.side_effect = ProcessLookupError()
    with TestClient(api.app):
        pass
    process.wait.assert_awaited_once()


def test_completed_group_identity_is_not_reused(api, client, process, monkeypatch):
    """Once group completion is observed, a recycled numeric PGID cannot regain ownership."""
    process.returncode = 0
    response = client.get("/v1/status")
    assert response.json()["state"] == "STOPPED"
    monkeypatch.setattr(api, "_group_exists", lambda pid: True)
    response = client.post("/v1/stop")
    assert response.json()["state"] == "STOPPED"
    process.send_signal.assert_not_called()
    assert api.process is None


def test_reaped_launcher_never_signals_unverified_group(api, client, process, monkeypatch):
    """An existing group after launcher exit is uncertain; stop and shutdown must not signal it."""
    process.returncode = 0
    monkeypatch.setattr(api, "_group_exists", lambda pid: True)

    async def timeout(awaitable, timeout):
        awaitable.close()
        raise asyncio.TimeoutError()

    monkeypatch.setattr(api.asyncio, "wait_for", timeout)
    response = client.get("/v1/status")
    assert response.json()["state"] == "UNKNOWN"
    response = client.post("/v1/stop")
    assert response.status_code == 504
    with TestClient(api.app):
        pass
    process.send_signal.assert_not_called()


def test_status_releases_durable_intent_on_natural_exit(api, process, tmp_path, monkeypatch):
    """A supervisor may skip stop after seeing FAILED, so a restart must be safe immediately."""
    process.returncode = 1
    monkeypatch.setattr(Path, "is_file", lambda path: True)
    monkeypatch.setattr(api.asyncio, "create_subprocess_exec", AsyncMock(return_value=process))
    api.process = None
    with TestClient(api.app) as client:
        assert client.post("/v1/run?scenario=demo").status_code == 200
        assert client.get("/v1/status").json()["state"] == "FAILED"
        restored = api.Occupancy(tmp_path)
        assert not restored.uncertain
        restored.close()
    process.send_signal.assert_not_called()


def test_interrupted_spawn_blocks_reuse(api, monkeypatch, tmp_path):
    """Cancellation can lose the child handle. Keep the reservation until verified cleanup."""
    spawn = AsyncMock(side_effect=asyncio.CancelledError)
    signal_group = Mock()
    monkeypatch.setattr(api.asyncio, "create_subprocess_exec", spawn)
    monkeypatch.setattr(api.os, "killpg", signal_group)
    monkeypatch.setattr(Path, "is_file", lambda path: True)

    async def check():
        async with api.application_lifespan(api.app):
            with pytest.raises(asyncio.CancelledError):
                await api.run("demo")
            assert (await api.status())["state"] == "UNKNOWN"
            with pytest.raises(api.HTTPException) as start_error:
                await api.run("demo")
            assert start_error.value.status_code == 409
            with pytest.raises(api.HTTPException) as stop_error:
                await api.stop()
            assert stop_error.value.status_code == 409

    asyncio.run(check())
    spawn.assert_awaited_once()
    signal_group.assert_not_called()
    restored = api.Occupancy(tmp_path)
    assert restored.uncertain
    restored.close()
