"""BrotAltAzDerotatorTelescope: IRotation on top of the PLC's derotator offset."""

import asyncio
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from pyobs.interfaces import IRotation, RotationState
from pyobs.utils import exceptions as exc
from pyobs.utils.enums import MotionStatus

from pyobs_brot.brottelescope import BrotAltAzDerotatorTelescope, BrotAltAzTelescope


def _telemetry(offset: float = 0.0, currpos: float = 0.0, motion_state: float = 0.0) -> Any:
    return SimpleNamespace(
        TELESCOPE=SimpleNamespace(MOTION_STATE=motion_state, READY_STATE=1.0),
        POSITION=SimpleNamespace(INSTRUMENTAL=SimpleNamespace(DEROT=SimpleNamespace(OFFSET=offset, CURRPOS=currpos))),
    )


def _telescope(offset: float = 0.0, tracking: bool = False, rate: float = 0.5) -> BrotAltAzDerotatorTelescope:
    telescope = BrotAltAzDerotatorTelescope(host="localhost", name="telescope", derotator_offset_rate=rate)
    # TELESCOPE.MOTION_STATE 8.0 is tracking
    telescope.brot.telescope._telemetry = _telemetry(offset, motion_state=8.0 if tracking else 0.0)

    async def set_offset_derot(value: float) -> None:
        # the PLC reports the requested offset at once
        telescope.brot.telescope._telemetry.POSITION.INSTRUMENTAL.DEROT.OFFSET = value

    telescope.brot.telescope.set_offset_derot = AsyncMock(side_effect=set_offset_derot)  # type: ignore[method-assign]
    telescope.comm.set_state = AsyncMock()  # type: ignore[method-assign]
    return telescope


@pytest.fixture
def no_wait(monkeypatch: pytest.MonkeyPatch) -> list[float]:
    """Record the ramp waits instead of sleeping, and pretend the telemetry is fresh."""
    sleeps: list[float] = []
    sleep = asyncio.sleep
    clock = [0.0]

    async def fake_sleep(seconds: float) -> None:
        sleeps.append(seconds)
        clock[0] += seconds
        await sleep(0)

    def monotonic() -> float:
        return clock[0]

    monkeypatch.setattr("pyobs_brot.brottelescope.asyncio.sleep", fake_sleep)
    monkeypatch.setattr("pyobs_brot.brottelescope.time.monotonic", monotonic)
    monkeypatch.setattr("pyobs_brot.brottelescope.check_settling_alive", AsyncMock())
    monkeypatch.setattr("pyobs_brot._settle._check_alive", MagicMock())
    return sleeps


def test_interfaces() -> None:
    assert issubclass(BrotAltAzDerotatorTelescope, IRotation)
    assert not issubclass(BrotAltAzTelescope, IRotation)
    assert "IRotation" in BrotAltAzDerotatorTelescope.MOTION_STATUS_INTERFACES
    assert "IRotation" not in BrotAltAzTelescope.MOTION_STATUS_INTERFACES


def test_motion_status_has_irotation() -> None:
    telescope = BrotAltAzDerotatorTelescope(host="localhost", name="telescope")
    assert telescope.motion_status("IRotation") == MotionStatus.UNKNOWN


def test_rate_must_be_positive() -> None:
    with pytest.raises(ValueError):
        BrotAltAzDerotatorTelescope(host="localhost", name="telescope", derotator_offset_rate=0.0)


def test_ramp_time_only_while_tracking() -> None:
    assert _telescope(offset=10.0, tracking=False)._derotator_ramp_time(40.0) == 0.0
    # 30 deg at 0.5 deg/s plus the margin
    assert _telescope(offset=10.0, tracking=True)._derotator_ramp_time(40.0) == pytest.approx(60.0 + 5.0)
    assert _telescope(offset=10.0, tracking=True, rate=1.0)._derotator_ramp_time(-20.0) == pytest.approx(30.0 + 5.0)


@pytest.mark.asyncio
async def test_set_rotation_announces_timeout() -> None:
    telescope = _telescope(offset=0.0, tracking=True)
    timeout = await BrotAltAzDerotatorTelescope.set_rotation.timeout(telescope, angle=10.0)  # type: ignore[attr-defined]
    assert timeout == pytest.approx(20.0 + 5.0 + 10.0 + 10.0)


@pytest.mark.asyncio
async def test_set_rotation_not_tracking_returns_without_ramp(no_wait: list[float]) -> None:
    telescope = _telescope(offset=0.0, tracking=False)

    await telescope.set_rotation(25.0)

    telescope.brot.telescope.set_offset_derot.assert_awaited_with(25.0)  # type: ignore[attr-defined]
    assert sum(no_wait) == 0.0
    interface, state = telescope.comm.set_state.await_args.args  # type: ignore[attr-defined]
    assert interface is IRotation
    assert isinstance(state, RotationState)
    assert state.rotation == pytest.approx(25.0)


@pytest.mark.asyncio
async def test_set_rotation_tracking_waits_for_ramp(no_wait: list[float]) -> None:
    telescope = _telescope(offset=0.0, tracking=True)

    await telescope.set_rotation(5.0)

    # 5 deg at 0.5 deg/s + 5 s margin = 15 s, slept in steps of at most 1 s
    assert sum(no_wait) == pytest.approx(15.0)
    assert max(no_wait) <= 1.0


@pytest.mark.asyncio
async def test_set_rotation_rejects_out_of_range() -> None:
    telescope = _telescope()
    with pytest.raises(ValueError):
        await telescope.set_rotation(361.0)
    telescope.brot.telescope.set_offset_derot.assert_not_awaited()  # type: ignore[attr-defined]


@pytest.mark.asyncio
async def test_set_rotation_fails_if_plc_does_not_report(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("pyobs_brot.brottelescope.DEROT_ACCEPT_TIMEOUT", 0.05)
    monkeypatch.setattr("pyobs_brot._settle._check_alive", MagicMock())
    telescope = _telescope()
    telescope.brot.telescope.set_offset_derot = AsyncMock()  # type: ignore[method-assign]

    with pytest.raises(exc.MoveError, match="did not report"):
        await telescope.set_rotation(10.0)
    assert telescope.motion_status("IRotation") == MotionStatus.ERROR


@pytest.mark.asyncio
async def test_stop_motion_irotation_is_noop() -> None:
    telescope = _telescope()
    telescope.brot.telescope.stop = AsyncMock()  # type: ignore[method-assign]

    await telescope.stop_motion(device="IRotation")

    telescope.brot.telescope.stop.assert_not_awaited()


@pytest.mark.asyncio
async def test_update_publishes_rotation_state(monkeypatch: pytest.MonkeyPatch) -> None:
    telescope = _telescope(offset=12.0)
    telescope.brot.telescope._telemetry.POSITION.INSTRUMENTAL.DEROT.CURRPOS = -116.4
    monkeypatch.setattr(BrotAltAzTelescope, "_update", AsyncMock())

    await telescope._update()

    interface, state = telescope.comm.set_state.await_args.args  # type: ignore[attr-defined]
    assert interface is IRotation
    assert state.rotation == pytest.approx(12.0)
    assert state.position == pytest.approx(-116.4)
