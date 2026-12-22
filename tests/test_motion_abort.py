"""init() and park() of roof and telescope while the other one is still running, and waits that never end."""

import asyncio
import time
from unittest.mock import AsyncMock, MagicMock

import pytest
from pybrotlib.components.roof import RoofStatus
from pybrotlib.components.telescope import TelescopeStatus
from pyobs.events import RoofOpenedEvent
from pyobs.utils import exceptions as exc

import pyobs_brot.brotroof
from pyobs_brot import BrotRaDecTelescope, BrotRoof


def make_roof(status: RoofStatus) -> tuple[BrotRoof, MagicMock, MagicMock]:
    roof = BrotRoof(host="localhost", name="roof")
    hw = MagicMock()
    hw.status = status
    hw.open = AsyncMock()
    hw.close = AsyncMock()
    hw._telemetry.TELESCOPE.STATUS.LOCAL_MODE = 0
    roof.brot.roof = hw
    roof.mqtt._connected = True
    roof.mqtt._last_message_at = time.monotonic()
    roof.is_weather_good = MagicMock(return_value=True)  # type: ignore[method-assign]
    comm = MagicMock()
    comm.send_event = AsyncMock()
    comm.set_state = AsyncMock()
    roof._comm = comm
    return roof, hw, comm


@pytest.mark.asyncio
async def test_init_aborts_running_park() -> None:
    """The night of 2026-12-21: weather flips back to good while the roof closes."""
    roof, hw, comm = make_roof(RoofStatus.OPEN)
    park = asyncio.create_task(roof.park())
    await asyncio.sleep(0.05)
    hw.status = RoofStatus.CLOSING

    init = asyncio.create_task(roof.init())
    await asyncio.sleep(0.05)
    hw.status = RoofStatus.OPEN
    await asyncio.wait_for(init, 5.0)

    with pytest.raises(exc.AbortedError):
        await park
    hw.open.assert_awaited_once()

    # and the next park() closes the roof again
    park = asyncio.create_task(roof.park())
    await asyncio.sleep(0.05)
    hw.status = RoofStatus.CLOSED
    await asyncio.wait_for(park, 5.0)
    assert hw.close.await_count == 2


@pytest.mark.asyncio
async def test_park_aborts_init_even_if_roof_still_reads_closed() -> None:
    roof, hw, comm = make_roof(RoofStatus.CLOSED)
    init = asyncio.create_task(roof.init())
    await asyncio.sleep(0.05)

    await asyncio.wait_for(roof.park(), 5.0)

    with pytest.raises(exc.InitAbortedError):
        await init
    hw.close.assert_awaited_once()


@pytest.mark.asyncio
async def test_park_gives_up(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(pyobs_brot.brotroof, "MOTION_TIMEOUT", 0.05)
    roof, hw, comm = make_roof(RoofStatus.OPEN)

    with pytest.raises(exc.ParkError):
        await asyncio.wait_for(roof.park(), 5.0)
    assert not roof._motion_lock.locked()


@pytest.mark.asyncio
async def test_init_on_open_roof_sends_event() -> None:
    roof, hw, comm = make_roof(RoofStatus.OPEN)

    await roof.init()

    hw.open.assert_not_awaited()
    assert isinstance(comm.send_event.await_args.args[0], RoofOpenedEvent)


def make_telescope(ready_state: float, status: TelescopeStatus) -> tuple[BrotRaDecTelescope, MagicMock]:
    scope = BrotRaDecTelescope(host="localhost", name="test")
    hw = MagicMock()
    hw.status = status
    hw.power_on = AsyncMock()
    hw.park = AsyncMock()
    hw._telemetry.TELESCOPE.READY_STATE = ready_state
    hw._telemetry.TELESCOPE.STATUS.LOCAL_MODE = 0
    scope.brot.telescope = hw
    scope.mqtt._connected = True
    scope.mqtt._last_message_at = time.monotonic()
    scope.is_weather_good = MagicMock(return_value=True)  # type: ignore[method-assign]
    return scope, hw


@pytest.mark.asyncio
async def test_telescope_park_aborts_init_even_if_it_still_reads_parked() -> None:
    scope, hw = make_telescope(0.0, TelescopeStatus.PARKED)
    init = asyncio.create_task(scope.init())
    await asyncio.sleep(0.05)

    await asyncio.wait_for(scope.park(), 5.0)

    with pytest.raises(exc.InitAbortedError):
        await init
    hw.park.assert_awaited_once()


@pytest.mark.asyncio
async def test_telescope_init_waits_for_running_park() -> None:
    scope, hw = make_telescope(1.0, TelescopeStatus.ONLINE)
    park = asyncio.create_task(scope.park())
    await asyncio.sleep(0.05)

    init = asyncio.create_task(scope.init())
    await asyncio.sleep(0.05)
    hw.power_on.assert_not_awaited()

    hw._telemetry.TELESCOPE.READY_STATE = 0.0
    hw.status = TelescopeStatus.PARKED
    await asyncio.wait_for(park, 5.0)
    await asyncio.sleep(0.05)
    hw.power_on.assert_awaited_once()
    hw._telemetry.TELESCOPE.READY_STATE = 1.0
    await asyncio.wait_for(init, 5.0)
