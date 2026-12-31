"""Unit tests for the non-hardware logic in the BROT telescope drivers: constructor
state, focus-offset composition, and the RA/Dec offset scaling + convergence wait.

The BROT/MQTT backend (self.brot) is mocked out; hardware I/O itself is out of scope.
"""

import asyncio
import functools
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from pyobs.interfaces import IFocuser, IOffsetsRaDec
from pyobs.modules.telescope.basetelescope import BaseTelescope
from pyobs.utils import exceptions as exc
from pyobs.utils.enums import MotionStatus

from pyobs_brot import BrotRaDecTelescope
from pyobs_brot._settle import wait_until_settled
from pyobs_brot.brottelescope import BrotAltAzDerotatorTelescope, BrotAltAzTelescope


def test_constructor_defaults() -> None:
    telescope = BrotRaDecTelescope(host="localhost", name="telescope")
    assert telescope.temperatures == {}
    assert telescope.focus_offset == 0.0
    assert telescope._roof == "None"
    assert telescope.weather is None


def test_constructor_builds_weather_publisher_when_configured() -> None:
    telescope = BrotRaDecTelescope(
        host="localhost",
        name="telescope",
        weather_source="pyobs",
        weather_url="https://weather.example.org",
    )
    assert telescope.weather is not None
    assert telescope.weather.site == "telescope"


def test_constructor_threads_kwargs_cooperatively() -> None:
    """Regression test for the cooperative-super()-chain fix: BrotBaseTelescope used to call
    BaseTelescope.__init__() then a separate, redundant FitsNamespaceMixin.__init__(self,
    **kwargs) -- BaseTelescope's own cooperative chain already reaches FitsNamespaceMixin (it's
    the last base), so the second call re-threads the same kwargs (location, comm, ...) through
    a chain that's now cooperative all the way to object.__init__(), which raises on any
    leftover. This is exactly the shape deployed in pyobs-monet's telescope configs (host, name,
    fits_headers, temperatures, comm, location, timezone all set)."""
    telescope = BrotRaDecTelescope(
        host="localhost",
        name="telescope",
        fits_headers={"TEL-FOCL": (8400.0, "Focal length")},
        temperatures={"M1": "TEMP_M1"},
        location={"longitude": 20.81, "latitude": -32.37, "elevation": 1798.0},
        timezone="Africa/Johannesburg",
    )
    assert telescope.motion_status().name == "UNKNOWN"
    assert telescope.temperatures == {"M1": "TEMP_M1"}


def test_constructor_temperatures_and_roof() -> None:
    telescope = BrotRaDecTelescope(
        host="localhost",
        name="telescope",
        temperatures={"ccd": "T1"},
        roof="some-roof",
    )
    assert telescope.temperatures == {"ccd": "T1"}
    assert telescope._roof == "some-roof"


@pytest.mark.asyncio
async def test_set_focus_offset_composes_and_publishes() -> None:
    telescope = BrotRaDecTelescope(host="localhost", name="telescope")
    telescope.brot.focus = MagicMock()
    telescope.brot.focus.position = 10.0
    telescope.brot.focus.set = AsyncMock()
    telescope.brot.telescope._telemetry.TELESCOPE.READY_STATE = 1.0
    telescope._wait_for_focus = AsyncMock()  # type: ignore[method-assign]
    telescope.comm.set_state = AsyncMock()  # type: ignore[method-assign]

    await telescope.set_focus_offset(0.25)

    # the hardware call adds the offset onto the current position...
    telescope.brot.focus.set.assert_awaited_once_with(10.25)
    assert telescope.focus_offset == 0.25

    # ...and the published focus subtracts the offset back out of the commanded position, even though the
    # (mocked) CURRPOS hasn't caught up yet
    assert telescope.comm.set_state.await_args is not None
    interface, state = telescope.comm.set_state.await_args.args
    assert interface is IFocuser
    assert (state.focus, state.focus_offset) == (10.0, 0.25)


def _focus_telescope(currpos: float, target_distance: float) -> BrotRaDecTelescope:
    telescope = BrotRaDecTelescope(host="localhost", name="telescope")
    telescope.brot.focus = MagicMock()
    telescope.brot.focus.position = currpos
    telescope.brot.focus.set = AsyncMock()
    telescope.brot.telescope._telemetry.POSITION.INSTRUMENTAL.FOCUS.TARGETDISTANCE = target_distance
    telescope.brot.telescope._telemetry.TELESCOPE.READY_STATE = 1.0
    telescope._wait_for_focus = AsyncMock()  # type: ignore[method-assign]
    telescope.comm.set_state = AsyncMock()  # type: ignore[method-assign]
    return telescope


@pytest.mark.asyncio
async def test_focus_position_uses_commanded_target_when_settled() -> None:
    # CURRPOS still shows the previous position after the move
    telescope = _focus_telescope(currpos=10.0, target_distance=0.0)
    assert telescope._focus_position == 10.0  # nothing commanded yet

    await telescope.set_focus(10.1)

    assert telescope._focus_position == pytest.approx(10.1)
    set_state = telescope.comm.set_state
    assert isinstance(set_state, AsyncMock) and set_state.await_args is not None
    interface, state = set_state.await_args.args
    assert interface is IFocuser
    assert state.focus == pytest.approx(10.1)


@pytest.mark.asyncio
async def test_set_focus_offset_replaces_old_offset() -> None:
    telescope = _focus_telescope(currpos=10.0, target_distance=0.0)
    await telescope.set_focus_offset(0.45)
    await telescope.set_focus_offset(0.0)
    assert telescope._focus_position == pytest.approx(10.0)
    await telescope.set_focus_offset(0.2)
    await telescope.set_focus_offset(0.3)
    assert telescope._focus_position == pytest.approx(10.3)
    assert telescope.focus_offset == 0.3


@pytest.mark.asyncio
async def test_focus_position_uses_currpos_while_moving() -> None:
    telescope = _focus_telescope(currpos=10.0, target_distance=0.0)
    await telescope.set_focus(10.1)
    telescope.brot.telescope._telemetry.POSITION.INSTRUMENTAL.FOCUS.TARGETDISTANCE = 0.5
    assert telescope._focus_position == 10.0


@pytest.mark.asyncio
async def test_focus_position_forgets_target_if_move_fails() -> None:
    telescope = _focus_telescope(currpos=10.0, target_distance=0.0)
    await telescope.set_focus(10.1)
    telescope._wait_for_focus = AsyncMock(side_effect=TimeoutError)  # type: ignore[method-assign]
    with pytest.raises(TimeoutError):
        await telescope.set_focus(10.2)
    assert telescope._focus_position == 10.0


# fast_moves patches asyncio.sleep, tests that really have to let time pass need the original
_real_sleep = asyncio.sleep


@pytest.fixture
def fresh_telemetry(monkeypatch: pytest.MonkeyPatch) -> None:
    """wait_until_settled() fails on a stalled stream, which a mocked transport always has."""
    monkeypatch.setattr("pyobs_brot._settle._check_alive", MagicMock())


def _real_wait_focus_telescope(currpos: float, target_distance: float) -> BrotRaDecTelescope:
    """Like _focus_telescope(), but with the real _wait_for_focus()."""
    telescope = _focus_telescope(currpos, target_distance)
    del telescope._wait_for_focus  # type: ignore[attr-defined]
    telescope._change_motion_status = AsyncMock()  # type: ignore[method-assign]
    return telescope


@pytest.mark.asyncio
@pytest.mark.usefixtures("fast_moves", "fresh_telemetry")
@pytest.mark.parametrize("move", ["set_focus", "set_focus_offset"])
async def test_focus_waits_for_position_not_just_target_distance(move: str, monkeypatch: pytest.MonkeyPatch) -> None:
    # stale telemetry: the old target is still published, so TARGETDISTANCE is ~0 although M2 has to move
    monkeypatch.setattr("pyobs_brot.brottelescope.SETTLE_DELAY", 0.0)
    telescope = _real_wait_focus_telescope(currpos=38.85, target_distance=0.0)
    arg = 47.9 if move == "set_focus" else 9.05

    task = asyncio.create_task(getattr(telescope, move)(arg))
    await _real_sleep(0.2)
    assert not task.done()
    assert telescope._focus_target is None

    focus: Any = telescope.brot.focus
    focus.position = 47.9
    await asyncio.wait_for(task, 2.0)
    assert telescope._focus_target == pytest.approx(47.9)
    assert telescope._change_motion_status.await_args.args[0] == MotionStatus.POSITIONED  # type: ignore[attr-defined]


@pytest.mark.asyncio
@pytest.mark.usefixtures("fast_moves", "fresh_telemetry")
async def test_focus_waits_for_target_distance_too(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("pyobs_brot.brottelescope.SETTLE_DELAY", 0.0)
    telescope = _real_wait_focus_telescope(currpos=47.9, target_distance=5.0)

    task = asyncio.create_task(telescope.set_focus(47.9))
    await _real_sleep(0.2)
    assert not task.done()

    telescope.brot.telescope._telemetry.POSITION.INSTRUMENTAL.FOCUS.TARGETDISTANCE = 0.0
    await asyncio.wait_for(task, 2.0)


@pytest.mark.asyncio
@pytest.mark.usefixtures("fast_moves", "fresh_telemetry")
async def test_focus_must_stay_arrived(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("pyobs_brot.brottelescope.SETTLE_DELAY", 0.3)
    telescope = _real_wait_focus_telescope(currpos=10.0, target_distance=0.0)

    start = asyncio.get_running_loop().time()
    await asyncio.wait_for(telescope.set_focus(10.0), 2.0)
    assert asyncio.get_running_loop().time() - start >= 0.3


@pytest.mark.asyncio
@pytest.mark.usefixtures("fast_moves", "fresh_telemetry")
async def test_focus_fails_with_error_state_if_it_never_arrives(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("pyobs_brot.brottelescope.FOCUS_TIMEOUT_MARGIN", 0.1)
    telescope = _real_wait_focus_telescope(currpos=38.85, target_distance=0.0)
    telescope.focus_speed = 1000.0

    with pytest.raises(exc.MoveError, match="did not reach"):
        await asyncio.wait_for(telescope.set_focus(47.9), 2.0)
    assert telescope._focus_target is None
    assert telescope._change_motion_status.await_args.args[0] == MotionStatus.ERROR  # type: ignore[attr-defined]


@pytest.mark.asyncio
async def test_focus_fails_if_telescope_not_ready() -> None:
    telescope = _real_wait_focus_telescope(currpos=10.0, target_distance=0.0)
    telescope.brot.telescope._telemetry.TELESCOPE.READY_STATE = 0.0

    with pytest.raises(exc.MoveError, match="not ready"):
        await telescope.set_focus(11.0)
    focus: Any = telescope.brot.focus
    focus.set.assert_not_awaited()
    assert telescope._change_motion_status.await_args.args[0] == MotionStatus.ERROR  # type: ignore[attr-defined]


@pytest.mark.asyncio
@pytest.mark.parametrize("shown_by", ["lock", "status"])
async def test_focus_refused_while_parking_is_no_error(shown_by: str) -> None:
    """The night of 2026-12-30: bad weather parks the telescope during a focus series."""
    telescope = BrotRaDecTelescope(host="localhost", name="telescope")
    telescope.brot.focus = MagicMock()
    telescope.brot.focus.position = 10.0
    telescope.brot.focus.set = AsyncMock()
    telescope.brot.telescope._telemetry.TELESCOPE.READY_STATE = 1.0
    telescope.comm.set_state = AsyncMock()  # type: ignore[method-assign]
    telescope.comm.send_event = AsyncMock()  # type: ignore[method-assign]
    await telescope._change_motion_status(MotionStatus.TRACKING)
    statuses: list[MotionStatus] = []

    async def refuse(*args: Any) -> None:
        # park() starts while the focus is moving
        if shown_by == "lock":
            await telescope._startup_lock.acquire()
        else:
            await telescope._change_motion_status(MotionStatus.PARKING)
        raise exc.MoveError("PLC refused focus: telescope not online")

    telescope._wait_for_focus = refuse  # type: ignore[method-assign, assignment]
    telescope.comm.send_event.side_effect = lambda event: statuses.append(event.status)

    with pytest.raises(exc.MoveError, match="refused"):
        await telescope.set_focus(11.0)

    assert MotionStatus.ERROR not in statuses
    assert telescope.motion_status() != MotionStatus.ERROR

    # and the status is right again as soon as _update() has seen the parked telescope
    await telescope._change_motion_status(MotionStatus.PARKED)
    assert telescope.motion_status() == telescope.motion_status("IFocuser") == MotionStatus.PARKED


@pytest.mark.asyncio
@pytest.mark.usefixtures("fast_moves", "fresh_telemetry")
async def test_focus_resends_command(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        "pyobs_brot.brottelescope.wait_until_settled", functools.partial(wait_until_settled, resend_interval=0.05)
    )
    monkeypatch.setattr("pyobs_brot.brottelescope.SETTLE_DELAY", 0.0)
    telescope = _real_wait_focus_telescope(currpos=10.0, target_distance=0.0)

    task = asyncio.create_task(telescope.set_focus(11.0))
    await _real_sleep(0.3)
    focus: Any = telescope.brot.focus
    focus.position = 11.0
    await asyncio.wait_for(task, 2.0)
    assert focus.set.await_count >= 2


@pytest.mark.asyncio
async def test_focus_timeouts_follow_distance() -> None:
    telescope = _focus_telescope(currpos=38.85, target_distance=0.0)

    # 9.05 mm at 0.1 mm/s
    set_focus_timeout = await BrotRaDecTelescope.set_focus.timeout(telescope, focus=47.9)  # type: ignore[attr-defined]
    assert set_focus_timeout == pytest.approx(90.5 + 30.0 + 10.0)

    offset_timeout = await BrotRaDecTelescope.set_focus_offset.timeout(telescope, offset=9.05)  # type: ignore[attr-defined]
    assert offset_timeout == pytest.approx(90.5 + 30.0 + 10.0)


def _radec_settle_telemetry(
    ha_off: float = 0.0, dec_off: float = 0.0, ha_dist: float = 0.0, dec_dist: float = 0.0, motion_state: float = 8.0
) -> Any:
    return SimpleNamespace(
        TELESCOPE=SimpleNamespace(MOTION_STATE=motion_state),
        POSITION=SimpleNamespace(
            INSTRUMENTAL=SimpleNamespace(
                HA=SimpleNamespace(OFFSET=ha_off, TARGETDISTANCE=ha_dist),
                DEC=SimpleNamespace(OFFSET=dec_off, TARGETDISTANCE=dec_dist),
            )
        ),
    )


def _radec_telescope(telemetry: Any) -> BrotRaDecTelescope:
    telescope = BrotRaDecTelescope(host="localhost", name="telescope")
    telescope.brot.telescope.set_offset_ha = AsyncMock()  # type: ignore[method-assign]
    telescope.brot.telescope.set_offset_dec = AsyncMock()  # type: ignore[method-assign]
    telescope.brot.telescope._telemetry = telemetry
    telescope.comm.set_state = AsyncMock()  # type: ignore[method-assign]
    return telescope


@pytest.mark.asyncio
@pytest.mark.usefixtures("fast_moves", "fresh_telemetry")
async def test_set_offsets_radec_sends_scaled_and_sign_flipped_offsets(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("pyobs_brot.brottelescope.SETTLE_DELAY", 0.0)
    # HA offset in the telemetry is sign-flipped, too
    telescope = _radec_telescope(_radec_settle_telemetry(-0.001, 0.002))

    await telescope.set_offsets_radec(0.001, 0.002)

    # HA is sign-flipped (RA east is HA west) and both are scaled deg -> arcsec
    telescope.brot.telescope.set_offset_ha.assert_awaited_once_with(-3.6)  # type: ignore[attr-defined]
    telescope.brot.telescope.set_offset_dec.assert_awaited_once_with(7.2)  # type: ignore[attr-defined]
    assert telescope.comm.set_state.await_args is not None  # type: ignore[attr-defined]
    interface, state = telescope.comm.set_state.await_args.args  # type: ignore[attr-defined]
    assert interface is IOffsetsRaDec
    assert (state.ra, state.dec) == (0.001, 0.002)


@pytest.mark.asyncio
@pytest.mark.usefixtures("fast_moves", "fresh_telemetry")
async def test_set_offsets_radec_waits_for_offsets_despite_zero_target_distance(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Stale telemetry: old offsets and a TARGETDISTANCE of 0 must not count as arrived."""
    monkeypatch.setattr("pyobs_brot.brottelescope.SETTLE_DELAY", 0.0)
    telescope = _radec_telescope(_radec_settle_telemetry(0.0, 0.0))

    task = asyncio.create_task(telescope.set_offsets_radec(0.001, 0.002))
    await _real_sleep(0.2)
    assert not task.done()

    # DEC arrived, HA not yet
    telescope.brot.telescope._telemetry = _radec_settle_telemetry(0.0, 0.002)
    await _real_sleep(0.2)
    assert not task.done()

    telescope.brot.telescope._telemetry = _radec_settle_telemetry(-0.001, 0.002)
    await asyncio.wait_for(task, 2.0)


@pytest.mark.asyncio
async def test_set_offsets_radec_settled_despite_tracking_lag(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("pyobs_brot.brottelescope.SETTLE_DELAY", 0.0)
    telescope = _radec_telescope(_radec_settle_telemetry(-0.001, 0.002, ha_dist=0.0, dec_dist=55.0 / 3600.0))

    results: list[bool] = []

    async def fake_wait(condition: Any, *args: Any, **kwargs: Any) -> None:
        results.append(condition())

    monkeypatch.setattr("pyobs_brot.brottelescope.wait_until_settled", fake_wait)
    monkeypatch.setattr("pyobs_brot.brottelescope.asyncio.sleep", AsyncMock())
    await telescope.set_offsets_radec(0.001, 0.002)
    assert results == [True]


@pytest.mark.asyncio
@pytest.mark.usefixtures("fast_moves", "fresh_telemetry")
async def test_set_offsets_radec_waits_while_slewing(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("pyobs_brot.brottelescope.SETTLE_DELAY", 0.0)
    telescope = _radec_telescope(_radec_settle_telemetry(-0.001, 0.002, motion_state=1.0))

    task = asyncio.create_task(telescope.set_offsets_radec(0.001, 0.002))
    await _real_sleep(0.2)
    assert not task.done()

    telescope.brot.telescope._telemetry = _radec_settle_telemetry(-0.001, 0.002)
    await asyncio.wait_for(task, 2.0)


@pytest.mark.asyncio
@pytest.mark.usefixtures("fast_moves", "fresh_telemetry")
async def test_set_offsets_radec_must_stay_arrived(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("pyobs_brot.brottelescope.SETTLE_DELAY", 0.3)
    telescope = _radec_telescope(_radec_settle_telemetry(-0.001, 0.002))

    start = asyncio.get_running_loop().time()
    await asyncio.wait_for(telescope.set_offsets_radec(0.001, 0.002), 2.0)
    assert asyncio.get_running_loop().time() - start >= 0.3


@pytest.mark.asyncio
@pytest.mark.usefixtures("fast_moves", "fresh_telemetry")
@pytest.mark.parametrize("move", ["radec", "altaz"])
async def test_set_offsets_fail_if_they_never_arrive(move: str, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("pyobs_brot.brottelescope.OFFSET_TIMEOUT", 0.2)
    if move == "radec":
        telescope: Any = _radec_telescope(_radec_settle_telemetry(0.0, 0.0))
    else:
        telescope = _altaz_telescope(_altaz_settle_telemetry(0.0, 0.0))

    with pytest.raises(exc.MoveError, match="did not settle"):
        await asyncio.wait_for(getattr(telescope, f"set_offsets_{move}")(0.001, 0.002), 2.0)
    telescope.comm.set_state.assert_not_awaited()  # type: ignore[attr-defined]


@pytest.mark.asyncio
async def test_set_offsets_radec_announces_timeout() -> None:
    telescope = _radec_telescope(_radec_settle_telemetry())
    assert await BrotRaDecTelescope.set_offsets_radec.timeout(telescope, dra=0.001, ddec=0.002) == 120  # type: ignore[attr-defined]


@pytest.mark.asyncio
async def test_update_plc_offline_sets_error_and_not_ready() -> None:
    from pyobs.interfaces import IReady
    from pyobs.utils.enums import MotionStatus

    telescope = BrotRaDecTelescope(host="localhost", name="telescope")
    telescope.comm.set_state = AsyncMock()  # type: ignore[method-assign]
    telescope.mqtt.plc_online = False

    await telescope._update()

    assert telescope.motion_status() == MotionStatus.ERROR
    assert telescope.comm.set_state.await_args is not None
    interface, state = telescope.comm.set_state.await_args.args
    assert interface is IReady
    assert state.ready is False


def test_dut1_publisher_off_by_default() -> None:
    telescope = BrotRaDecTelescope(host="localhost", name="telescope")
    assert telescope.dut1 is None
    assert telescope.mqtt.multi_field_commands is False


def test_dut1_publisher_and_multi_field_commands_configured() -> None:
    telescope = BrotRaDecTelescope(
        host="localhost", name="telescope", publish_dut1=True, dut1_interval=30.0, multi_field_commands=True
    )
    assert telescope.dut1 is not None
    assert telescope.dut1.site == "telescope"
    assert telescope.dut1.interval == 30.0
    assert telescope.mqtt.multi_field_commands is True


def _altaz_telemetry(
    alt_off: float,
    az_off: float,
    alt: float,
    pnt_alt: float,
    pnt_az: float,
    derot_off: float = 0.0,
    derot_pos: float = 0.0,
) -> Any:
    return SimpleNamespace(
        POSITION=SimpleNamespace(
            INSTRUMENTAL=SimpleNamespace(
                ALT=SimpleNamespace(OFFSET=alt_off),
                AZ=SimpleNamespace(OFFSET=az_off),
                HA=SimpleNamespace(OFFSET=0.0),
                DEC=SimpleNamespace(OFFSET=0.0),
                DEROT=SimpleNamespace(OFFSET=derot_off, CURRPOS=derot_pos),
            ),
            HORIZONTAL=SimpleNamespace(ALT=alt),
        ),
        POINTING=SimpleNamespace(
            OFFSETS=SimpleNamespace(ALT=pnt_alt, AZ=pnt_az, HA=0.0, DEC=0.0),
            MODEL=SimpleNamespace(TYPE=None, ID=None, SOURCE=None, TERMS={}),
        ),
    )


def test_raw_axis_offsets_divide_az_by_cos_alt_and_add_pointing_offsets() -> None:
    telescope = BrotAltAzTelescope(host="localhost", name="telescope")
    telescope.brot.telescope._telemetry = _altaz_telemetry(-3.0, -1.5, 60.0, 0.25, 0.5)  # type: ignore[assignment]

    alt_off, az_off = telescope._raw_axis_offsets()

    assert alt_off == pytest.approx(-2.75)
    assert az_off == pytest.approx(-1.5 / 0.5 + 0.5)  # cos(60 deg) = 0.5


@pytest.mark.asyncio
async def test_altaz_fits_header_contains_raw_axis_offsets() -> None:
    telescope = BrotAltAzTelescope(host="localhost", name="telescope")
    telescope.brot.telescope._telemetry = _altaz_telemetry(-3.0, -1.5, 60.0, 0.0, 0.0)  # type: ignore[assignment]
    telescope.brot.focus = MagicMock()
    telescope.brot.focus.position = 12

    header = await telescope.get_fits_header_before()

    assert header["ALTOFF"].value == pytest.approx(-3.0)
    assert header["AZOFF"].value == pytest.approx(-3.0)


def _derot_header_telescope(cls: Any) -> Any:
    telescope = cls(host="localhost", name="telescope")
    telescope.brot.telescope._telemetry = _altaz_telemetry(  # type: ignore[assignment]
        0.0, 0.0, 60.0, 0.0, 0.0, derot_off=40.0, derot_pos=131.6
    )
    telescope.brot.focus = MagicMock()
    telescope.brot.focus.position = 12
    return telescope


@pytest.mark.asyncio
async def test_derotator_fits_header_contains_offset_and_angle() -> None:
    header = await _derot_header_telescope(BrotAltAzDerotatorTelescope).get_fits_header_before()

    assert header["DEROTOFF"].value == pytest.approx(40.0)
    assert header["TEL-DERO"].value == pytest.approx(131.6)


@pytest.mark.asyncio
@pytest.mark.parametrize("cls", [BrotAltAzTelescope, BrotRaDecTelescope])
async def test_no_derotator_fits_header_without_derotator(cls: Any) -> None:
    telescope = _derot_header_telescope(cls)
    telescope.brot.telescope._telemetry.POSITION.EQUATORIAL = SimpleNamespace(RA_ICRS=0.0, DEC_ICRS=0.0)
    telescope.brot.telescope._telemetry.POSITION.INSTRUMENTAL.FOCUS = SimpleNamespace(TARGETDISTANCE=0.0)

    header = await telescope.get_fits_header_before()

    assert "DEROTOFF" not in header
    assert "TEL-DERO" not in header


@pytest.mark.asyncio
async def test_add_pointing_measurement_logs_raw_axis_offsets() -> None:
    telescope = BrotAltAzTelescope(host="localhost", name="telescope")
    telescope.brot.telescope._telemetry = _altaz_telemetry(-3.0, -1.5, 60.0, 0.0, 0.0)  # type: ignore[assignment]
    telescope.brot.telescope._telemetry.OBJECT = SimpleNamespace(HORIZONTAL=SimpleNamespace(ALT=60.0, AZ=10.0))
    telescope._pointing_log = AsyncMock()  # type: ignore[assignment]

    await telescope.add_pointing_measurement()

    telescope._pointing_log.assert_awaited_once()
    assert telescope._pointing_log.await_args is not None
    kwargs = telescope._pointing_log.await_args.kwargs
    assert kwargs["AltOff"] == pytest.approx(-3.0)
    assert kwargs["AzOff"] == pytest.approx(-3.0)


def _altaz_settle_telemetry(
    alt_off: float = 0.0, az_off: float = 0.0, alt_dist: float = 0.0, az_dist: float = 0.0, motion_state: float = 8.0
) -> Any:
    return SimpleNamespace(
        TELESCOPE=SimpleNamespace(MOTION_STATE=motion_state),
        POSITION=SimpleNamespace(
            INSTRUMENTAL=SimpleNamespace(
                ALT=SimpleNamespace(OFFSET=alt_off, TARGETDISTANCE=alt_dist),
                AZ=SimpleNamespace(OFFSET=az_off, TARGETDISTANCE=az_dist),
            )
        ),
    )


def _altaz_telescope(telemetry: Any) -> BrotAltAzTelescope:
    telescope = BrotAltAzTelescope(host="localhost", name="telescope")
    telescope.brot.telescope.set_offset_alt = AsyncMock()  # type: ignore[method-assign]
    telescope.brot.telescope.set_offset_az = AsyncMock()  # type: ignore[method-assign]
    telescope.brot.telescope._telemetry = telemetry
    telescope.comm.set_state = AsyncMock()  # type: ignore[method-assign]
    return telescope


async def _evaluate_settle_condition(
    telescope: BrotAltAzTelescope, monkeypatch: pytest.MonkeyPatch, dalt: float = 0.1, daz: float = 0.2
) -> list[bool]:
    """Run set_offsets_altaz with a wait_until_settled that evaluates the condition once and returns."""
    results: list[bool] = []

    async def fake_wait(condition: Any, *args: Any, **kwargs: Any) -> None:
        results.append(condition())

    monkeypatch.setattr("pyobs_brot.brottelescope.wait_until_settled", fake_wait)
    await telescope.set_offsets_altaz(dalt, daz)
    return results


@pytest.mark.asyncio
async def test_set_offsets_altaz_settled_when_offsets_arrived_despite_tracking_lag(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The az axis lags its setpoint by about 3" while tracking, so TARGETDISTANCE alone would never settle."""
    monkeypatch.setattr("pyobs_brot.brottelescope.SETTLE_DELAY", 0.0)
    telescope = _altaz_telescope(_altaz_settle_telemetry(0.1, 0.2, alt_dist=1.0 / 3600.0, az_dist=3.3 / 3600.0))

    assert await _evaluate_settle_condition(telescope, monkeypatch) == [True]


@pytest.mark.asyncio
async def test_set_offsets_altaz_not_settled_before_offsets_arrived(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("pyobs_brot.brottelescope.SETTLE_DELAY", 0.0)
    telescope = _altaz_telescope(_altaz_settle_telemetry(0.1, 0.0))  # AZ offset still the old one

    assert await _evaluate_settle_condition(telescope, monkeypatch) == [False]


@pytest.mark.asyncio
async def test_set_offsets_altaz_not_settled_while_slewing(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("pyobs_brot.brottelescope.SETTLE_DELAY", 0.0)
    telescope = _altaz_telescope(_altaz_settle_telemetry(0.1, 0.2, motion_state=1.0))

    assert await _evaluate_settle_condition(telescope, monkeypatch) == [False]


@pytest.mark.asyncio
async def test_set_offsets_altaz_not_settled_before_settle_delay(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("pyobs_brot.brottelescope.SETTLE_DELAY", 100.0)
    telescope = _altaz_telescope(_altaz_settle_telemetry(0.1, 0.2))

    assert await _evaluate_settle_condition(telescope, monkeypatch) == [False]


@pytest.mark.asyncio
async def test_set_offsets_altaz_logs_settle_time(
    caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("pyobs_brot.brottelescope.SETTLE_DELAY", 0.0)
    telescope = _altaz_telescope(_altaz_settle_telemetry(0.1, 0.2, az_dist=3.0 / 3600.0))

    with caplog.at_level("INFO", logger="pyobs_brot.brottelescope"):
        await telescope.set_offsets_altaz(0.1, 0.2)

    messages = [r.getMessage() for r in caplog.records]
    assert any(m.startswith("Offsets settled after") and 'AZ=3.0"' in m for m in messages)
    telescope.comm.set_state.assert_awaited_once()  # type: ignore[attr-defined]


@pytest.mark.asyncio
async def test_set_offsets_altaz_logs_state_when_settling_fails(
    caplog: pytest.LogCaptureFixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    telescope = _altaz_telescope(_altaz_settle_telemetry(0.1, 0.0, az_dist=5.0 / 3600.0))

    async def fail(condition: Any, *args: Any, **kwargs: Any) -> None:
        condition()  # poll once so the last state is recorded
        raise asyncio.CancelledError

    monkeypatch.setattr("pyobs_brot.brottelescope.wait_until_settled", fail)

    with caplog.at_level("INFO", logger="pyobs_brot.brottelescope"):
        with pytest.raises(asyncio.CancelledError):
            await telescope.set_offsets_altaz(0.1, 0.2)

    warnings = [r.getMessage() for r in caplog.records if r.levelname == "WARNING"]
    assert any("did not settle" in m and 'AZ=0.0" (want 720.0")' in m and 'AZ=5.0"' in m for m in warnings)
    telescope.comm.set_state.assert_not_awaited()  # type: ignore[attr-defined]


def _model_telescope(**model: Any) -> BrotAltAzTelescope:
    telescope = BrotAltAzTelescope(host="localhost", name="telescope")
    telemetry = _altaz_telemetry(0.0, 0.0, 60.0, 0.0, 0.0)
    telemetry.POINTING.MODEL = SimpleNamespace(**{"TYPE": None, "ID": None, "SOURCE": None, "TERMS": {}, **model})
    telescope.brot.telescope._telemetry = telemetry  # type: ignore[assignment]
    telescope.brot.focus = MagicMock()
    telescope.brot.focus.position = 12
    return telescope


@pytest.mark.asyncio
async def test_fits_header_has_pointing_model_cards() -> None:
    telescope = _model_telescope(
        TYPE="ALTAZ9", ID="2026-12-18", SOURCE="mqtt", TERMS={"AOFF": 0.25, "AN_A": -0.001, "TF": 0.0}
    )

    header = await telescope.get_fits_header_before()

    assert header["PMODTYPE"].value == "ALTAZ9"
    assert header["PMODID"].value == "2026-12-18"
    assert header["PMODSRC"].value == "mqtt"
    assert header["PM_AOFF"].value == pytest.approx(0.25)
    assert header["PM_AN_A"].value == pytest.approx(-0.001)
    assert header["PM_TF"].value == 0.0


@pytest.mark.asyncio
async def test_fits_header_has_no_pointing_model_cards_if_not_published() -> None:
    telescope = _model_telescope()

    header = await telescope.get_fits_header_before()

    assert not [key for key in header if key.startswith(("PMOD", "PM_"))]


@pytest.mark.asyncio
async def test_fits_header_default_model_has_no_id_card() -> None:
    # an empty id means the values built into the PLC
    telescope = _model_telescope(TYPE="ALTAZ9", ID="", SOURCE="default", TERMS={"AOFF": 0.0})

    header = await telescope.get_fits_header_before()

    assert "PMODID" not in header
    assert header["PMODSRC"].value == "default"
    assert header["PM_AOFF"].value == 0.0


@pytest.mark.asyncio
async def test_fits_header_skips_terms_that_are_no_fits_keyword(caplog: pytest.LogCaptureFixture) -> None:
    telescope = _model_telescope(TYPE="EQ", TERMS={"AOFF": 1.0, "C_mAl_tau": 2.0, "A B": 3.0})

    with caplog.at_level("WARNING"):
        header = await telescope.get_fits_header_before()
        await telescope.get_fits_header_before()

    assert header["PM_AOFF"].value == 1.0
    assert not [key for key in header if key.startswith("PM_") and key != "PM_AOFF"]
    # one warning per skipped name, not one per frame
    warnings = [r.getMessage() for r in caplog.records if "does not fit a FITS keyword" in r.getMessage()]
    assert sorted(warnings) == [
        "Pointing model term A B does not fit a FITS keyword, not written to the header.",
        "Pointing model term C_mAl_tau does not fit a FITS keyword, not written to the header.",
    ]


@pytest.mark.asyncio
async def test_radec_fits_header_has_pointing_model_cards() -> None:
    telescope = BrotRaDecTelescope(host="localhost", name="telescope")
    telescope.brot.telescope = MagicMock()
    telescope.brot.telescope.pointing_model = SimpleNamespace(
        TYPE="ALTAZ9", ID="x", SOURCE="stored", TERMS={"AOFF": 0.5}
    )
    telescope.brot.focus = MagicMock()
    telescope.brot.focus.position = 12

    async def base(self: Any, namespaces: Any = None, **kwargs: Any) -> dict[str, Any]:
        return {}

    with patch.object(BaseTelescope, "get_fits_header_before", base):
        header = await telescope.get_fits_header_before()

    assert header["PM_AOFF"].value == 0.5
    assert header["PMODSRC"].value == "stored"


def _moving_telescope(motion_state: float) -> BrotAltAzTelescope:
    telescope = _altaz_telescope(_altaz_settle_telemetry(motion_state=motion_state))
    telescope.brot.telescope.track = AsyncMock()  # type: ignore[method-assign]
    telescope.brot.telescope.move = AsyncMock()  # type: ignore[method-assign]
    telescope._change_motion_status = AsyncMock()  # type: ignore[method-assign]
    return telescope


@pytest.fixture
def fast_moves(monkeypatch: pytest.MonkeyPatch) -> None:
    """Skip the waits before and between polls, and pretend the telemetry is fresh."""
    sleep = asyncio.sleep

    async def no_sleep(seconds: float) -> None:
        await sleep(0.001)

    monkeypatch.setattr("pyobs_brot.brottelescope.asyncio.sleep", no_sleep)
    monkeypatch.setattr("pyobs_brot.brottelescope.check_settling_alive", AsyncMock())


@pytest.mark.asyncio
@pytest.mark.usefixtures("fast_moves")
@pytest.mark.parametrize("move", ["_move_radec", "_move_altaz"])
async def test_move_times_out_if_plc_stays_slewing(move: str, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("pyobs_brot.brottelescope.MOVE_TIMEOUT", 0.05)
    telescope = _moving_telescope(1.0)

    with pytest.raises(exc.MoveError, match="did not finish"):
        await asyncio.wait_for(getattr(telescope, move)(45.0, 90.0, asyncio.Event()), 2.0)


@pytest.mark.asyncio
@pytest.mark.usefixtures("fast_moves")
@pytest.mark.parametrize("move", ["_move_radec", "_move_altaz"])
async def test_move_is_aborted_by_abort_event(move: str) -> None:
    telescope = _moving_telescope(1.0)
    abort = asyncio.Event()
    task = asyncio.create_task(getattr(telescope, move)(45.0, 90.0, abort))
    await asyncio.wait([task], timeout=0.05)
    assert not task.done()

    abort.set()

    with pytest.raises(exc.AbortedError):
        await asyncio.wait_for(task, 2.0)


@pytest.mark.asyncio
@pytest.mark.usefixtures("fast_moves")
async def test_move_altaz_waits_until_stopped() -> None:
    telescope = _moving_telescope(1.0)
    task = asyncio.create_task(telescope._move_altaz(45.0, 90.0, asyncio.Event()))
    await asyncio.wait([task], timeout=0.05)
    assert not task.done()

    telescope.brot.telescope._telemetry.TELESCOPE.MOTION_STATE = 0.0

    await asyncio.wait_for(task, 2.0)
    telescope._change_motion_status.assert_not_awaited()  # type: ignore[attr-defined]


@pytest.mark.asyncio
@pytest.mark.usefixtures("fast_moves")
async def test_move_radec_returns_once_tracking() -> None:
    telescope = _moving_telescope(8.0)

    await asyncio.wait_for(telescope._move_radec(45.0, 20.0, asyncio.Event()), 2.0)


@pytest.mark.asyncio
@pytest.mark.usefixtures("fast_moves")
async def test_move_altaz_sets_error_on_unknown_state() -> None:
    telescope = _moving_telescope(-1.0)

    await asyncio.wait_for(telescope._move_altaz(45.0, 90.0, asyncio.Event()), 2.0)

    telescope._change_motion_status.assert_awaited_once_with(MotionStatus.ERROR)  # type: ignore[attr-defined]


@pytest.mark.asyncio
async def test_published_altaz_offsets_follow_telemetry(monkeypatch: pytest.MonkeyPatch) -> None:
    """The PLC clears the offsets on a new target, the published state must not keep the old ones."""
    monkeypatch.setattr("pyobs_brot.brottelescope.BrotBaseTelescope._update", AsyncMock())
    telescope = _altaz_telescope(_altaz_settle_telemetry(0.1, 0.2))

    await telescope._update()
    telescope.brot.telescope._telemetry = _altaz_settle_telemetry(0.0, 0.0)
    await telescope._update()

    states = [c.args[1] for c in telescope.comm.set_state.await_args_list]  # type: ignore[attr-defined]
    assert [(s.alt, s.az) for s in states] == [(0.1, 0.2), (0.0, 0.0)]


@pytest.mark.asyncio
async def test_published_altaz_offsets_unchanged_while_plc_offline(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("pyobs_brot.brottelescope.BrotBaseTelescope._update", AsyncMock())
    telescope = _altaz_telescope(_altaz_settle_telemetry(0.1, 0.2))
    telescope.mqtt = MagicMock(plc_online=False)

    await telescope._update()

    telescope.comm.set_state.assert_not_awaited()  # type: ignore[attr-defined]


@pytest.mark.asyncio
async def test_missing_temperature_sensor_warns_only_after_grace(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setattr("pyobs_brot.brottelescope.BrotBaseTelescope._change_motion_status", AsyncMock())
    telescope = BrotRaDecTelescope(host="localhost", name="telescope", temperatures={"M1": "TEMP_M1"})
    telescope.comm.set_state = AsyncMock()  # type: ignore[method-assign]
    telescope.brot = MagicMock()
    telescope.brot.focus.position = 0.0
    telescope.mqtt = SimpleNamespace(  # type: ignore[assignment]
        plc_online=True, telemetry=SimpleNamespace(AUXILIARY=SimpleNamespace(SENSOR={}))
    )

    await telescope._update()
    assert "not found in telemetry" not in caplog.text

    telescope._temperature_check_after = 0.0
    await telescope._update()
    await telescope._update()
    assert caplog.text.count("not found in telemetry") == 1
