"""A command the PLC refuses (e.g. cabinet key on Local) fails at once with the PLC's reason, not after a timeout."""

import asyncio
import dataclasses
import time
from unittest.mock import AsyncMock

import pytest
from pybrotlib.transport import LogLine, Transport
from pybrotlib.transport.transport import REFUSAL_REPEAT
from pyobs.utils import exceptions as exc

from pyobs_brot import BrotDome, BrotRaDecTelescope, BrotRoof
from pyobs_brot._settle import check_settling_alive, refusal_check, wait_until_settled
from pyobs_brot.brottelescope import BrotAltAzTelescope

LOCAL = "cabinet switch on Local"


def _refuse(transport: Transport, verb: str, reason: str = LOCAL) -> None:
    transport._emit_log(LogLine(topic="MONETN/Log", level="WARNING", message=f"MQTT {verb} refused: {reason}"))


def _alive(transport: Transport) -> Transport:
    transport._connected = True
    transport._last_message_at = time.monotonic()
    return transport


def _refusing(transport: Transport, verb: str, reason: str = LOCAL) -> AsyncMock:
    """A command mock that makes the PLC answer with a refusal of `verb`."""

    async def send(*args: object) -> None:
        _refuse(transport, verb, reason)

    return AsyncMock(side_effect=send)


# --- _settle helpers


def test_refusal_check_local_raises_local_error() -> None:
    transport = Transport()
    check = refusal_check(transport, "power", exc.InitError, local_error=exc.InitRefusedError)
    check()  # nothing refused yet
    _refuse(transport, "power")
    with pytest.raises(exc.InitRefusedError, match="cabinet key is on Local"):
        check()


def test_refusal_check_other_reason_raises_error() -> None:
    transport = Transport()
    check = refusal_check(transport, "power", exc.InitError, local_error=exc.InitRefusedError)
    _refuse(transport, "power", "unrecognized value (want 1 or 2): power=3")
    with pytest.raises(exc.InitError, match="unrecognized value"):
        check()


def test_refusal_check_without_local_error_uses_error() -> None:
    transport = Transport()
    check = refusal_check(transport, ("elevationoffset", "azimuthoffset"), exc.MoveError)
    _refuse(transport, "azimuthoffset")
    with pytest.raises(exc.MoveError, match="azimuthoffset"):
        check()


def test_refusal_check_ignores_other_verbs_and_old_refusals() -> None:
    transport = Transport()
    _refuse(transport, "power")
    old = transport._refusals["power"]
    transport._refusals["power"] = dataclasses.replace(old, at=old.at - REFUSAL_REPEAT - 1.0)
    check = refusal_check(transport, "power", exc.InitError)
    _refuse(transport, "park")
    check()


@pytest.mark.asyncio
async def test_wait_until_settled_raises_refusal() -> None:
    transport = _alive(Transport())
    check = refusal_check(transport, "dome_close", exc.ParkError)
    _refuse(transport, "dome_close")
    with pytest.raises(exc.ParkError, match="Local"):
        await wait_until_settled(lambda: False, transport, poll_interval=0.001, refused=check)


@pytest.mark.asyncio
async def test_refusal_wins_over_stalled_telemetry() -> None:
    transport = Transport()  # not connected: would be a stall
    check = refusal_check(transport, "park", exc.ParkError)
    _refuse(transport, "park")
    with pytest.raises(exc.ParkError, match="Local"):
        await check_settling_alive(transport, refused=check)


# --- telescope


def _telescope() -> BrotRaDecTelescope:
    scope = BrotRaDecTelescope(host="localhost", name="test")
    scope._error_state = AsyncMock()  # type: ignore[method-assign]
    _alive(scope.mqtt)
    return scope


@pytest.fixture
def fast_sleep(monkeypatch: pytest.MonkeyPatch) -> None:
    sleep = asyncio.sleep

    async def no_sleep(seconds: float) -> None:
        await sleep(0.001)

    monkeypatch.setattr("pyobs_brot.brottelescope.asyncio.sleep", no_sleep)


@pytest.mark.asyncio
@pytest.mark.usefixtures("fast_sleep")
async def test_init_refused_on_local() -> None:
    scope = _telescope()
    scope.brot.telescope.power_on = _refusing(scope.mqtt, "power")  # type: ignore[method-assign]
    with pytest.raises(exc.InitRefusedError, match="Local"):
        await asyncio.wait_for(scope.init(), 2.0)


@pytest.mark.asyncio
@pytest.mark.usefixtures("fast_sleep")
async def test_park_refused_on_local() -> None:
    scope = _telescope()
    scope.brot.telescope._telemetry.TELESCOPE.READY_STATE = 1.0
    scope.brot.telescope.park = _refusing(scope.mqtt, "park")  # type: ignore[method-assign]
    with pytest.raises(exc.ParkError, match="Local"):
        await asyncio.wait_for(scope.park(), 2.0)


@pytest.mark.asyncio
@pytest.mark.usefixtures("fast_sleep")
@pytest.mark.parametrize(
    ("move", "command", "verb"), [("_move_radec", "track", "track"), ("_move_altaz", "move", "slew")]
)
async def test_move_refused_on_local(move: str, command: str, verb: str) -> None:
    scope = BrotAltAzTelescope(host="localhost", name="test")
    _alive(scope.mqtt)
    scope.brot.telescope._telemetry.TELESCOPE.MOTION_STATE = 1.0  # would wait for the full MOVE_TIMEOUT
    setattr(scope.brot.telescope, command, _refusing(scope.mqtt, verb))
    with pytest.raises(exc.MoveError, match="Local"):
        await asyncio.wait_for(getattr(scope, move)(45.0, 90.0, asyncio.Event()), 2.0)


@pytest.mark.asyncio
async def test_focus_refused() -> None:
    scope = _telescope()
    scope.brot.telescope._telemetry.TELESCOPE.READY_STATE = 1.0
    scope.brot.focus.set = _refusing(scope.mqtt, "focus", "outside the focus range")  # type: ignore[method-assign]
    with pytest.raises(exc.MoveError, match="outside the focus range"):
        await asyncio.wait_for(scope.set_focus(99.0), 2.0)


# --- roof and dome


@pytest.mark.asyncio
async def test_roof_open_refused_on_local() -> None:
    roof = BrotRoof(host="localhost", name="roof")
    _alive(roof.mqtt)
    roof.brot.roof.open = _refusing(roof.mqtt, "dome_open")  # type: ignore[method-assign]
    with pytest.raises(exc.InitRefusedError, match="Local"):
        await asyncio.wait_for(roof.init(), 5.0)


@pytest.mark.asyncio
async def test_roof_close_refused_on_local() -> None:
    roof = BrotRoof(host="localhost", name="roof")
    _alive(roof.mqtt)
    roof.brot.roof._telemetry.AUXILIARY.DOME.REALPOS = 1.0  # open
    roof.brot.roof.close = _refusing(roof.mqtt, "dome_close")  # type: ignore[method-assign]
    with pytest.raises(exc.ParkError, match="Local"):
        await asyncio.wait_for(roof.park(), 5.0)


@pytest.mark.asyncio
async def test_dome_open_refused_on_local(monkeypatch: pytest.MonkeyPatch) -> None:
    sleep = asyncio.sleep

    async def no_sleep(seconds: float) -> None:
        await sleep(0.001)

    monkeypatch.setattr("pyobs_brot.brotdome.asyncio.sleep", no_sleep)
    dome = BrotDome(host="localhost", name="dome")
    _alive(dome.mqtt)
    dome.brot.dome.open = _refusing(dome.mqtt, "dome_open")  # type: ignore[method-assign]
    with pytest.raises(exc.InitRefusedError, match="Local"):
        await asyncio.wait_for(dome.init(), 2.0)


# --- key on Local according to telemetry


@pytest.mark.asyncio
async def test_telescope_park_sends_nothing_on_local() -> None:
    scope = _telescope()
    scope.brot.telescope._telemetry.TELESCOPE.READY_STATE = 1.0
    scope.brot.telescope._telemetry.TELESCOPE.STATUS.LOCAL_MODE = 1
    scope.brot.telescope.park = AsyncMock()  # type: ignore[method-assign]
    with pytest.raises(exc.ParkError, match="Local"):
        await scope.park()
    scope.brot.telescope.park.assert_not_called()


@pytest.mark.asyncio
async def test_roof_park_sends_nothing_on_local() -> None:
    roof = BrotRoof(host="localhost", name="roof")
    roof.brot.roof._telemetry.AUXILIARY.DOME.REALPOS = 1.0  # open
    roof.brot.roof._telemetry.TELESCOPE.STATUS.LOCAL_MODE = 1
    roof.brot.roof.close = AsyncMock()  # type: ignore[method-assign]
    before = roof.motion_status()
    with pytest.raises(exc.ParkError, match="Local"):
        await roof.park()
    roof.brot.roof.close.assert_not_called()
    assert roof.motion_status() == before


@pytest.mark.asyncio
async def test_dome_park_sends_nothing_on_local() -> None:
    dome = BrotDome(host="localhost", name="dome")
    dome.brot.dome._telemetry.AUXILIARY.DOME.READY_STATE = 8.0  # tracking, not parked yet
    dome.brot.dome._telemetry.TELESCOPE.STATUS.LOCAL_MODE = 1
    dome.brot.dome.stop_tracking = AsyncMock()  # type: ignore[method-assign]
    before = dome.motion_status()
    with pytest.raises(exc.ParkError, match="Local"):
        await dome.park()
    dome.brot.dome.stop_tracking.assert_not_called()
    assert dome.motion_status() == before
