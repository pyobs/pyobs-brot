import asyncio
import logging
import math
import re
import time
from collections.abc import Awaitable, Callable, Coroutine
from typing import Any, ClassVar

import numpy as np
from pybrotlib import BROT  # type: ignore
from pybrotlib.components.telescope import MotionState, TelescopeStatus  # type: ignore
from pybrotlib.weather import Dut1Publisher  # type: ignore
from pyobs.interfaces import (
    AltAzOffsetState,
    AltAzState,
    FitsHeaderEntry,
    FocuserState,
    IFocuser,
    IOffsetsAltAz,
    IOffsetsRaDec,
    IPointingAltAz,
    IPointingRaDec,
    IPointingSeries,
    IReady,
    IRotation,
    ITemperatures,
    RaDecOffsetState,
    RaDecState,
    ReadyState,
    RotationState,
    SensorReading,
    TemperaturesState,
)
from pyobs.mixins import FitsNamespaceMixin
from pyobs.modules import timeout
from pyobs.modules.telescope.basetelescope import BaseTelescope
from pyobs.utils import exceptions as exc
from pyobs.utils.enums import MotionStatus
from pyobs.utils.parallel import run_abortable
from pyobs.utils.publisher import CsvPublisher
from pyobs.utils.threads import LockWithAbort
from pyobs.utils.time import Time

from ._local import KeyTransport, SkipWhileLocked, follow_key, is_locked, raise_if_locked
from ._settle import (
    RefusalCheck,
    check_not_local,
    check_settling_alive,
    refusal_check,
    wait_until_settled,
)
from ._weather import build_weather_publisher

log = logging.getLogger(__name__)

# valid FITS keyword: upper case letters, digits, hyphen, underscore, at most 8 characters
_FITS_KEYWORD = re.compile(r"^[A-Z0-9_-]{1,8}$")


# focus axis counts as settled below this target distance [mm]
MAX_FOCUS_TARGET_DISTANCE = 0.01

# seconds added to the computed duration of a focus move, for slow telemetry and start-up of the move
FOCUS_TIMEOUT_MARGIN = 30.0

# seconds between progress messages while waiting for offsets to settle
SETTLE_LOG_INTERVAL = 5.0

# telemetry arrives value by value, so sensors can be missing right after startup
TEMPERATURE_SENSOR_GRACE = 60.0

# alt/az offsets count as arrived if the telemetry is within this of the commanded value [deg]
OFFSET_TOLERANCE = 0.5 / 3600.0

# seconds the offsets have to stay arrived and the telescope not slewing before they count as settled
SETTLE_DELAY = 2.0

# seconds after which waiting for offsets to settle is given up (shorter than the @timeout announced to callers)
OFFSET_TIMEOUT = 110.0

# TELESCOPE.MOTION_STATE while slewing
SLEWING_STATE = 1.0

# seconds after which waiting for a move to finish is given up
MOVE_TIMEOUT = 5 * 60.0

# seconds after which powering up or parking the telescope is given up
STARTUP_TIMEOUT = 5 * 60.0

# seconds the PLC gets to report a new derotator offset in its telemetry
DEROT_ACCEPT_TIMEOUT = 10.0

# seconds added to the computed duration of a derotator offset ramp: the PLC holds a new offset until the derotator
# has locked on the track (MONETcommon#246), and the telemetry has only the requested offset (MONETcommon#338)
DEROT_RAMP_MARGIN = 5.0

# a derotator offset counts as reported if the telemetry is within this of the commanded value [deg]
DEROT_OFFSET_TOLERANCE = 1e-3

# with the PLC's derotator feedback (MONETcommon >= 0.41.0): the derotator counts as settled if the applied offset is
# the commanded one and it is within this of its target [deg]
DEROT_SETTLE_TOLERANCE = 0.01

# with the PLC's derotator feedback: waiting for the ramp is given up after this factor times the computed ramp time
DEROT_RAMP_TIMEOUT_FACTOR = 1.5


async def calc_set_focus_timeout(telescope: "BrotBaseTelescope", focus: float, **kwargs: Any) -> float:
    """Timeout for set_focus(): the expected duration of the move, plus some time for the caller."""
    return telescope._focus_move_time(focus + telescope.focus_offset) + 10.0


async def calc_set_focus_offset_timeout(telescope: "BrotBaseTelescope", offset: float, **kwargs: Any) -> float:
    """Timeout for set_focus_offset(): the expected duration of the move, plus some time for the caller."""
    target = telescope._focus_position - telescope.focus_offset + offset
    return telescope._focus_move_time(target) + 10.0


async def calc_set_rotation_timeout(telescope: "BrotAltAzDerotatorTelescope", angle: float, **kwargs: Any) -> float:
    """Timeout for set_rotation(): the longest wait for the offset ramp, plus some time for the caller."""
    return telescope._derotator_wait_time(angle) + DEROT_ACCEPT_TIMEOUT + 10.0


class BrotBaseTelescope(
    BaseTelescope,
    IFocuser,
    ITemperatures,
    IPointingRaDec,
    IPointingAltAz,
    IPointingSeries,
    FitsNamespaceMixin,
):
    # interfaces with their own motion status, extended by subclasses
    MOTION_STATUS_INTERFACES: ClassVar[list[str]] = ["ITelescope", "IFocuser"]

    def __init__(
        self,
        host: str,
        name: str,
        port: int = 1883,
        temperatures: dict[str, str] | None = None,
        keepalive: int = 60,
        roof: str = "None",
        dome: str = "None",
        weather_source: str | None = None,
        weather_url: str | None = None,
        weather_path: str | None = None,
        weather_interval: float = 60.0,
        weather_max_age: float | None = 300.0,
        ra_in_hours: bool = False,
        multi_field_commands: bool = False,
        publish_dut1: bool = False,
        dut1_interval: float = 60.0,
        focus_speed: float = 0.1,
        lock_on_local: bool = False,
        **kwargs: Any,
    ):
        """
        Args:
            focus_speed: Speed of the focus axis [mm/s], used to compute how long a focus move may take.
            lock_on_local: Send nothing to the PLC while the cabinet key is on Local or its position is unknown, and set
                the module to local mode on Local. Only for PLCs that publish TELESCOPE.STATUS.LOCAL_MODE.
        """
        super().__init__(
            motion_status_interfaces=list(self.MOTION_STATUS_INTERFACES),
            wait_for_dome=None if dome == "None" else dome,
            **kwargs,
        )

        self.mqtt = KeyTransport(
            host,
            port,
            ra_in_hours=ra_in_hours,
            multi_field_commands=multi_field_commands,
            lock_on_local=lock_on_local,
        )
        publisher_transport = SkipWhileLocked(self.mqtt) if lock_on_local else self.mqtt
        self.brot = BROT(self.mqtt, name)
        self._skipped_model_terms: set[str] = set()
        self.weather = build_weather_publisher(
            publisher_transport,
            name,
            source=weather_source,
            url=weather_url,
            path=weather_path,
            interval=weather_interval,
            max_age=weather_max_age,
        )
        # like the weather publisher, enable this on one BROT module per site only
        self.dut1 = Dut1Publisher(publisher_transport, name, interval=dut1_interval) if publish_dut1 else None
        self.temperatures: dict[str, str] = {} if temperatures is None else temperatures
        self._missing_temperature_sensors: set[str] = set()
        self._temperature_readings: dict[str, float] = {}
        self._temperature_check_after = time.monotonic() + TEMPERATURE_SENSOR_GRACE
        self.focus_offset = 0.0
        self.focus_speed = focus_speed
        # last commanded focus incl. offset, see _focus_position
        self._focus_target: float | None = None
        self._roof = roof

        # only one of init() and park() at a time: park() aborts a running init(), init() waits for a running park()
        self._startup_lock = asyncio.Lock()
        self._abort_startup = asyncio.Event()

        self.add_background_task(self._update_task)

    @property
    def _position_radec(self) -> tuple[float, float] | None:
        try:
            ra = self.brot.telescope._telemetry.POSITION.EQUATORIAL.RA_ICRS
            dec = self.brot.telescope._telemetry.POSITION.EQUATORIAL.DEC_ICRS
            return ra, dec
        except Exception:
            return None

    @property
    def _focus_position(self) -> float:
        """Focus position incl. offset.

        CURRPOS in the telemetry lags behind, so right after a move it often still shows the previous
        position. Once the focus axis has settled, the last target commanded by this module is used instead.
        This assumes that nobody else moves the focus.
        """
        if self._focus_target is not None and self._focus_settled():
            return self._focus_target
        return float(self.brot.focus.position)

    def _focus_move_time(self, target: float) -> float:
        """Seconds a move of the focus axis to `target` may take, from the current position and `focus_speed`."""
        return abs(target - float(self.brot.focus.position)) / self.focus_speed + FOCUS_TIMEOUT_MARGIN

    def _focus_settled(self) -> bool:
        return bool(
            self.brot.telescope._telemetry.POSITION.INSTRUMENTAL.FOCUS.TARGETDISTANCE <= MAX_FOCUS_TARGET_DISTANCE
        )

    async def open(self) -> None:
        await BaseTelescope.open(self)
        asyncio.create_task(self.mqtt.run())
        if self.weather is not None:
            asyncio.create_task(self.weather.run())
        if self.dut1 is not None:
            asyncio.create_task(self.dut1.run())
        await asyncio.sleep(2)

        # publish initial states
        await self.comm.set_state(IReady, ReadyState(ready=False))
        await self.comm.set_state(
            IFocuser, FocuserState(focus=self._focus_position - self.focus_offset, focus_offset=self.focus_offset)
        )
        await self.comm.set_state(IOffsetsRaDec, RaDecOffsetState(ra=0.0, dec=0.0))
        await self.comm.set_state(IOffsetsAltAz, AltAzOffsetState(alt=0.0, az=0.0))

        # placeholder -- real readings only exist once the MQTT client has had a chance to
        # receive telemetry, which _update_task() (started above) hasn't had time to do yet
        await self.comm.set_state(ITemperatures, TemperaturesState(readings=[]))

    async def close(self) -> None:
        await BaseTelescope.close(self)
        if self.weather is not None:
            await self.weather.close()
        if self.dut1 is not None:
            await self.dut1.close()
        await self.mqtt.close()

    async def _update_task(self) -> None:
        await asyncio.sleep(2)
        while True:
            try:
                await self._update()
                await asyncio.sleep(0.1)
            except asyncio.CancelledError:
                break

    async def _update(self) -> None:
        await follow_key(self, self.mqtt)

        # the broker can stay up while the PLC is gone, leaving telemetry frozen: don't report it as current
        if self.mqtt.plc_online is False:
            await self._error_state("PLC is offline.", log_once=True)
            await self.comm.set_state(IReady, ReadyState(ready=False))
            return

        match self.brot.telescope.status:
            case TelescopeStatus.PARKED:
                await self._change_motion_status(MotionStatus.PARKED)
                await self.comm.set_state(IReady, ReadyState(ready=False))
            case TelescopeStatus.INITIALIZING | TelescopeStatus.CALIBRATING:
                await self._change_motion_status(MotionStatus.INITIALIZING)
                await self.comm.set_state(IReady, ReadyState(ready=False))
            case TelescopeStatus.PARKING:
                await self._change_motion_status(MotionStatus.PARKING)
                await self.comm.set_state(IReady, ReadyState(ready=False))
            case TelescopeStatus.ONLINE:
                if self.brot.telescope.motion_state == MotionState.SLEWING:
                    await self._change_motion_status(MotionStatus.SLEWING)
                elif self.brot.telescope.motion_state == MotionState.TRACKING:
                    await self._change_motion_status(MotionStatus.TRACKING)
                else:
                    await self._change_motion_status(MotionStatus.POSITIONED)
                await self.comm.set_state(IReady, ReadyState(ready=not is_locked(self.mqtt)))
            case TelescopeStatus.ERROR:
                await self._error_state(log_once=True)
                await self.comm.set_state(IReady, ReadyState(ready=False))
            case _:
                # Unknown/new firmware states must not leave a previously published ready=True in place.
                await self._change_motion_status(MotionStatus.UNKNOWN)
                await self.comm.set_state(IReady, ReadyState(ready=False))

        # publish pointing state
        ra = self.brot.telescope._telemetry.POSITION.EQUATORIAL.RA_ICRS
        dec = self.brot.telescope._telemetry.POSITION.EQUATORIAL.DEC_ICRS
        await self.comm.set_state(IPointingRaDec, RaDecState(ra=ra, dec=dec))
        alt = self.brot.telescope._telemetry.POSITION.HORIZONTAL.ALT
        az = self.brot.telescope._telemetry.POSITION.HORIZONTAL.AZ
        await self.comm.set_state(IPointingAltAz, AltAzState(alt=alt, az=az))

        # publish focus state
        await self.comm.set_state(
            IFocuser,
            FocuserState(focus=self._focus_position - self.focus_offset, focus_offset=self.focus_offset),
        )

        # publish temperatures
        readings = []
        missing = []
        for name, loc in self.temperatures.items():
            found = False
            for sensor in self.mqtt.telemetry.AUXILIARY.SENSOR.values():
                if sensor.NAME == loc:
                    readings.append(SensorReading(name=name, value=sensor.VALUE))
                    self._temperature_readings[name] = sensor.VALUE
                    found = True
            if not found:
                missing.append(f"{name} ({loc})")

        missing_set = set(missing)
        if missing_set != self._missing_temperature_sensors and (
            not missing_set or time.monotonic() >= self._temperature_check_after
        ):
            if missing_set:
                log.warning("Temperature sensor(s) not found in telemetry: %s", ", ".join(missing))
            else:
                log.info("All configured temperature sensors found in telemetry again.")
            self._missing_temperature_sensors = missing_set

        if readings:
            await self.comm.set_state(ITemperatures, TemperaturesState(readings=readings))

    async def _error_state(self, mess: str = "Telescope is in error state.", log_once: bool = False) -> None:
        if not log_once or self.motion_status() != MotionStatus.ERROR:
            log.error(mess)
        await self._change_motion_status(MotionStatus.ERROR)

    async def _wait_for_tracking(self, refused: RefusalCheck | None = None) -> None:
        await asyncio.sleep(2)
        while True:
            match self.brot.telescope._telemetry.TELESCOPE.MOTION_STATE:
                case 0.0 | 1.0:
                    pass
                case 8.0:
                    return
                case -1.0:
                    await self._error_state("The telescope experienced an error during track command.")
                    return
                case _:
                    pass
            await check_settling_alive(self.mqtt, refused=refused)
            await asyncio.sleep(1)

    async def _wait_for_move(self, move: Coroutine[Any, Any, None], abort_event: asyncio.Event) -> None:
        """Run a move until it is done, gets aborted or takes longer than MOVE_TIMEOUT.

        The PLC does not always leave its slewing state, and @timeout only tells remote callers how long to wait, so
        without this the move would hold the motion lock until the module is restarted.

        Args:
            move: Coroutine that sends the command and returns once the telescope has arrived.
            abort_event: Set by the next motion command, which is waiting for the lock.

        Raises:
            AbortedError: If another motion command took over.
            MoveError: If the move did not finish in time.
        """
        timed_out = exc.MoveError(f"Move did not finish within {MOVE_TIMEOUT:.0f}s.")
        try:
            await run_abortable(
                move,
                abort_event,
                MOVE_TIMEOUT,
                aborted=exc.AbortedError("Move was aborted by another motion command."),
                timed_out=timed_out,
            )
        except exc.MoveError as e:
            if e is timed_out:
                log.error("Move timed out in motion state %s.", self.brot.telescope._telemetry.TELESCOPE.MOTION_STATE)
            raise

    async def _move_radec(self, ra: float, dec: float, abort_event: asyncio.Event) -> None:
        async def move() -> None:
            refused = refusal_check(self.mqtt, "track", exc.MoveError)
            await self.brot.telescope.track(ra, dec)
            await self._sleep_unless_refused(10, refused)
            await self._wait_for_tracking(refused)

        await self._wait_for_move(move(), abort_event)

    async def _move_altaz(self, alt: float, az: float, abort_event: asyncio.Event) -> None:
        async def move() -> None:
            refused = refusal_check(self.mqtt, "slew", exc.MoveError)
            await self.brot.telescope.move(alt, az)
            await self._sleep_unless_refused(5, refused)
            await self._wait_for_position(refused)

        await self._wait_for_move(move(), abort_event)

    async def _sleep_unless_refused(self, seconds: float, refused: RefusalCheck) -> None:
        """Sleep, but raise as soon as the PLC refuses the command (it answers within a second)."""
        # in steps, not against the clock, so that tests can replace asyncio.sleep
        for _ in range(math.ceil(seconds / 0.5)):
            refused()
            await asyncio.sleep(0.5)
        refused()

    async def _wait_for_position(self, refused: RefusalCheck | None = None) -> None:
        while True:
            match self.brot.telescope._telemetry.TELESCOPE.MOTION_STATE:
                case 0.0:
                    return
                case 1.0 | 8.0:
                    pass
                case _:
                    await self._change_motion_status(MotionStatus.ERROR)
                    return
            await check_settling_alive(self.mqtt, refused=refused)
            await asyncio.sleep(1)

    async def _set_tracking_rate(self, ra_rate: float, dec_rate: float) -> None:
        raise NotImplementedError

    @timeout(calc_set_focus_timeout)
    async def set_focus(self, focus: float, **kwargs: Any) -> None:
        target = focus + self.focus_offset
        await self._move_focus(target)
        await self._change_motion_status(MotionStatus.POSITIONED, interface="IFocuser")
        await self.comm.set_state(IFocuser, FocuserState(focus=focus, focus_offset=self.focus_offset))

    @timeout(calc_set_focus_offset_timeout)
    async def set_focus_offset(self, offset: float, **kwargs: Any) -> None:
        # base position without the old offset, the new offset replaces it
        base = self._focus_position - self.focus_offset
        target = base + offset
        await self._move_focus(target)
        self.focus_offset = offset
        await self._change_motion_status(MotionStatus.POSITIONED, interface="IFocuser")
        await self.comm.set_state(
            IFocuser, FocuserState(focus=self._focus_position - self.focus_offset, focus_offset=offset)
        )

    async def _move_focus(self, target: float) -> None:
        """Move the focus axis to `target` and wait until it has arrived.

        Sets the IFocuser motion status to SLEWING and to ERROR if the move fails. On success the status is left
        for the caller to set. A move that fails because the telescope is parking or initializing is no error of the
        telescope: ERROR would hide the PARKING from others, and _update() sets the status once that is done.
        """
        await self._change_motion_status(MotionStatus.SLEWING, interface="IFocuser")
        self._focus_target = None
        try:
            # the PLC silently ignores focus commands unless it is ready, which would look like a finished move
            ready_state = self.brot.telescope._telemetry.TELESCOPE.READY_STATE
            if ready_state != 1.0:
                raise exc.MoveError(f"Cannot move focus, telescope is not ready (READY_STATE={ready_state}).")
            deadline = self._focus_move_time(target)
            refused = refusal_check(self.mqtt, "focus", exc.MoveError)
            await self.brot.focus.set(target)
            await self._wait_for_focus(target, deadline, refused)
        except exc.ModuleLocalError:
            # somebody on site took over, the focus is fine
            if not self._is_starting_or_parking():
                await self._change_motion_status(MotionStatus.IDLE, interface="IFocuser")
            raise
        except BaseException:
            if not self._is_starting_or_parking():
                await self._change_motion_status(MotionStatus.ERROR, interface="IFocuser")
            raise
        self._focus_target = target

    def _is_starting_or_parking(self) -> bool:
        """Whether the telescope is initializing or parking. The lock is held before the telemetry shows it, the
        status also covers what was not started by this module."""
        return self._startup_lock.locked() or self.motion_status() in (MotionStatus.INITIALIZING, MotionStatus.PARKING)

    async def _settle_offsets(
        self,
        axes: tuple[str, str],
        wanted: tuple[float, float],
        resend: Callable[[], Awaitable[None]],
        verbs: tuple[str, str],
    ) -> tuple[float, float]:
        """Send offsets and wait until the telemetry shows them and the telescope has settled.

        The axes lag their setpoint while tracking (about 3" in az), so TARGETDISTANCE never gets small enough, and
        right after the command it may still belong to the old target. Instead wait for the new offsets to show up in
        the telemetry, for the telescope to stop slewing and then give it a moment to settle.

        Args:
            axes: Names of the two axes in POSITION.INSTRUMENTAL, e.g. ("ALT", "AZ").
            wanted: Commanded offsets for these axes [deg], as published in the telemetry.
            resend: Sends both offsets to the PLC, called once now and again if the command seems to be lost.
            verbs: The PLC command verbs `resend` sends, to fail at once if the PLC refuses them.

        Returns:
            The target distances of both axes [deg] when the offsets settled.

        Raises:
            MoveError: If the offsets did not settle within OFFSET_TIMEOUT, the telemetry stalled or the PLC refused
                them.
        """
        refused = refusal_check(self.mqtt, verbs, exc.MoveError)
        await resend()
        await asyncio.sleep(1.0)
        start = time.monotonic()
        last_log = start
        matched_since: float | None = None
        state = (0.0, 0.0, 0.0, 0.0, 0.0)  # offsets, target distances, motion state

        def describe(elapsed: float, what: str) -> tuple[str, tuple[Any, ...]]:
            return (
                f'{what} (%.0fs): offset {axes[0]}=%.1f" (want %.1f"), {axes[1]}=%.1f" (want %.1f"), '
                f'target distance {axes[0]}=%.1f", {axes[1]}=%.1f", motion state %s.',
                (
                    elapsed,
                    state[0] * 3600.0,
                    wanted[0] * 3600.0,
                    state[1] * 3600.0,
                    wanted[1] * 3600.0,
                    state[2] * 3600.0,
                    state[3] * 3600.0,
                    state[4],
                ),
            )

        def settled() -> bool:
            nonlocal last_log, matched_since, state
            telemetry = self.brot.telescope._telemetry
            instrumental = telemetry.POSITION.INSTRUMENTAL
            first, second = getattr(instrumental, axes[0]), getattr(instrumental, axes[1])
            state = (
                first.OFFSET,
                second.OFFSET,
                first.TARGETDISTANCE,
                second.TARGETDISTANCE,
                telemetry.TELESCOPE.MOTION_STATE,
            )
            now = time.monotonic()
            arrived = abs(state[0] - wanted[0]) <= OFFSET_TOLERANCE and abs(state[1] - wanted[1]) <= OFFSET_TOLERANCE
            if not arrived or state[4] == SLEWING_STATE:
                matched_since = None
            elif matched_since is None:
                matched_since = now
            done = matched_since is not None and now - matched_since >= SETTLE_DELAY
            if not done and now - last_log >= SETTLE_LOG_INTERVAL:
                message, args = describe(now - start, "Waiting for offsets to settle")
                log.info(message, *args)
                last_log = now
            return done

        try:
            try:
                await asyncio.wait_for(
                    wait_until_settled(settled, self.mqtt, resend=resend, poll_interval=0.1, refused=refused),
                    timeout=OFFSET_TIMEOUT,
                )
            except TimeoutError:
                raise exc.MoveError(f"Offsets did not settle within {OFFSET_TIMEOUT:.0f}s.") from None
        except (asyncio.CancelledError, exc.PyobsError):
            message, args = describe(time.monotonic() - start, "Offsets did not settle after")
            log.warning(message, *args)
            raise
        log.info(
            'Offsets settled after %.1fs, target distance %s=%.1f", %s=%.1f".',
            time.monotonic() - start,
            axes[0],
            state[2] * 3600.0,
            axes[1],
            state[3] * 3600.0,
        )
        return state[2], state[3]

    async def _wait_for_focus(self, target: float, deadline: float, refused: RefusalCheck | None = None) -> None:
        """Wait until M2 has arrived at `target` and stayed there for SETTLE_DELAY.

        The telemetry may still show the old target when this is called, so TARGETDISTANCE alone is not enough: the
        measured position has to be close to the target as well.

        Raises:
            MoveError: If M2 did not arrive within `deadline` seconds, the telemetry stalled or the PLC refused the
                command (`refused`).
        """
        start = time.monotonic()
        last_log = start
        arrived_since: float | None = None

        def settled() -> bool:
            nonlocal last_log, arrived_since
            now = time.monotonic()
            position = float(self.brot.focus.position)
            if abs(position - target) <= MAX_FOCUS_TARGET_DISTANCE and self._focus_settled():
                if arrived_since is None:
                    arrived_since = now
            else:
                arrived_since = None
            done = arrived_since is not None and now - arrived_since >= SETTLE_DELAY
            if not done and now - last_log >= SETTLE_LOG_INTERVAL:
                log.info("Waiting for focus (%.0fs): position %.3f mm, target %.3f mm.", now - start, position, target)
                last_log = now
            return done

        try:
            await asyncio.wait_for(
                wait_until_settled(
                    settled,
                    self.mqtt,
                    resend=lambda: self.brot.focus.set(target),
                    poll_interval=0.1,
                    refused=refused,
                ),
                timeout=deadline,
            )
        except TimeoutError:
            raise exc.MoveError(
                f"Focus did not reach {target:.3f} mm within {deadline:.0f}s, position is "
                f"{float(self.brot.focus.position):.3f} mm."
            ) from None

    @timeout(120)
    async def init(self, **kwargs: Any) -> None:
        # weather?
        if not self.is_weather_good():
            raise exc.InitRefusedError("Weather seems to be bad.")

        # not aborting a running park(): what the PLC does with a power up while parking is unknown
        async with self._startup_lock:
            # parking may have taken a while
            if not self.is_weather_good():
                raise exc.InitRefusedError("Weather seems to be bad.")
            await run_abortable(
                self._power_on(),
                self._abort_startup,
                STARTUP_TIMEOUT,
                aborted=exc.InitAbortedError("Startup of telescope was aborted by another command."),
                timed_out=exc.InitError(f"Telescope did not initialize within {STARTUP_TIMEOUT:.0f}s."),
            )

    async def _power_on(self) -> None:
        match self.brot.telescope.status:
            case TelescopeStatus.PARKED:
                pass
            case TelescopeStatus.ONLINE:
                log.info("Telescope is already online.")
                return
            case TelescopeStatus.ERROR:
                await self._error_state("Telescope can not be initialized, it has errors.")
                raise exc.InitError("Telescope can not be initialized, it has errors.")

        raise_if_locked(self.mqtt)

        # a startup is already running: join it instead of requesting another one
        pending = self.brot.telescope._telemetry.TELESCOPE.READY_STATE in (0.7, 0.8)
        refused: RefusalCheck | None = None
        if pending:
            log.info("Telescope is already initializing, waiting for it...")
        else:
            log.info("Initializing telescope...")
            # key on Local: nothing was started and the telescope is fine, so not an InitError (core #1031)
            refused = refusal_check(self.mqtt, "power", exc.InitError, local_error=exc.InitRefusedError)
            await self.brot.telescope.power_on()
        while True:
            match self.brot.telescope._telemetry.TELESCOPE.READY_STATE:
                case 1.0:
                    log.info("Telescope powered up and initialized.")
                    return
                case -1.0:
                    await self._error_state("Error during powerup of telescope.")
                    raise exc.InitError("Error during powerup of telescope.")
                case 0.7 | 0.8:
                    pending = True
                case 0.0 | 0.3 | -2.0 if pending:
                    # startup was aborted or parked after it began: -2.0 is "not operational, not parked". Deliberate,
                    # so not an InitError (a MotionError): it must not count towards error escalation (core #1031)
                    raise exc.InitAbortedError("Startup of telescope was interrupted.")
                case _:
                    # stale values right after the command, before the PLC reports 0.7
                    pass
            await check_settling_alive(self.mqtt, refused=refused)
            await asyncio.sleep(1)

    @timeout(180)
    async def park(self, **kwargs: Any) -> None:
        interrupted = self._startup_lock.locked()
        async with LockWithAbort(self._startup_lock, self._abort_startup):
            await run_abortable(
                self._power_off(interrupted),
                self._abort_startup,
                STARTUP_TIMEOUT,
                aborted=exc.AbortedError("Parking the telescope was aborted by another command."),
                timed_out=exc.ParkError(f"Telescope did not park within {STARTUP_TIMEOUT:.0f}s."),
            )

    async def _power_off(self, interrupted: bool) -> None:
        match self.brot.telescope.status:
            # after an interrupted init() the telemetry may still say PARKED with the power up under way
            case TelescopeStatus.PARKED if not interrupted:
                log.info("Telescope is already parked.")
                return
            case TelescopeStatus.ONLINE:
                pass
            case TelescopeStatus.ERROR:
                await self._error_state("Telescope can not be parked, it has errors.")
                raise exc.ParkError("Telescope can not be parked, it has errors.")

        raise_if_locked(self.mqtt)
        check_not_local(self.brot.telescope._telemetry, exc.ParkError)

        log.info("Parking telescope...")
        refused = refusal_check(self.mqtt, "park", exc.ParkError)
        await self.brot.telescope.park()
        while True:
            match self.brot.telescope._telemetry.TELESCOPE.READY_STATE:
                case 0.0:
                    log.info("Parked telescope.")
                    return
                case -1.0:
                    await self._error_state("Error during parking of the telescope.")
                    raise exc.ParkError("Error during parking of the telescope.")
                case _:
                    pass
            await check_settling_alive(self.mqtt, refused=refused)
            await asyncio.sleep(1)

    @timeout(20)
    async def stop_motion(self, device: str | None = None, **kwargs: Any) -> None:
        if self._startup_lock.locked():
            self._abort_startup.set()
        await self.brot.telescope.stop()
        while True:
            match self.brot.telescope._telemetry.TELESCOPE.MOTION_STATE:
                case 0.0:
                    log.info("Stopped telescope.")
                    return
                case 1.0 | 8.0:
                    pass
                case _:
                    await self._error_state("Error during stopping of the telescope.")
                    return
            await check_settling_alive(self.mqtt)
            await asyncio.sleep(1)

    def _pointing_model_header(self) -> dict[str, FitsHeaderEntry]:
        """FITS cards for the pointing model the PLC reports as active, so every frame records which model it was
        taken with. Empty if the PLC does not publish one.

        A term whose name does not make a valid FITS keyword (``PM_`` plus the name, upper case, at most 8 characters)
        is skipped, with one warning per name.
        """
        model = self.brot.telescope.pointing_model
        if model is None:
            return {}

        hdr: dict[str, FitsHeaderEntry] = {}
        if model.TYPE:
            hdr["PMODTYPE"] = FitsHeaderEntry(model.TYPE, "Type of the active pointing model")
        if model.ID:
            hdr["PMODID"] = FitsHeaderEntry(model.ID, "ID of the active pointing model")
        if model.SOURCE:
            hdr["PMODSRC"] = FitsHeaderEntry(model.SOURCE, "Source of the pointing model (default/stored/mqtt)")
        for name, value in model.TERMS.items():
            keyword = f"PM_{name.upper()}"
            if not _FITS_KEYWORD.match(keyword):
                if name not in self._skipped_model_terms:
                    self._skipped_model_terms.add(name)
                    log.warning("Pointing model term %s does not fit a FITS keyword, not written to the header.", name)
                continue
            hdr[keyword] = FitsHeaderEntry(value, f"Pointing model term {name} [deg]")
        return hdr

    async def start_pointing_series(self, **kwargs: Any) -> None:
        pass

    async def stop_pointing_series(self, **kwargs: Any) -> None:
        pass

    async def get_fits_header_before(
        self, namespaces: list[str] | None = None, **kwargs: Any
    ) -> dict[str, FitsHeaderEntry]:
        kwargs.setdefault("sender", "")
        hdr = await BaseTelescope.get_fits_header_before(self, namespaces, **kwargs)

        hdr["FOCOFF"] = FitsHeaderEntry(self.focus_offset, "Focus offset [mm]")

        tel = self.brot.telescope._telemetry
        hdr["PNTHAOF"] = FitsHeaderEntry(tel.POINTING.OFFSETS.HA, "Pointing model HA correction")
        hdr["PNTDCOF"] = FitsHeaderEntry(tel.POINTING.OFFSETS.DEC, "Pointing model Dec correction")

        hdr.update(self._pointing_model_header())

        for name, value in self._temperature_readings.items():
            hdr[f"TEMP-{name.upper()}"] = FitsHeaderEntry(value, f"Temperature of {name} sensor [C]")

        return hdr


class BrotRaDecTelescope(BrotBaseTelescope, IOffsetsRaDec):
    def __init__(
        self,
        pointing_file: str = "/pyobs/pointing.csv",
        **kwargs: Any,
    ):
        BrotBaseTelescope.__init__(self, **kwargs)
        self._pointing_log = None if pointing_file is None else CsvPublisher(pointing_file)

    @timeout(120)
    async def set_offsets_radec(self, dra: float, ddec: float, **kwargs: Any) -> None:
        # RA east is HA west, so the HA offset has its sign flipped
        ha_offset = -1.0 * dra * 3600
        dec_offset = ddec * 3600

        async def resend() -> None:
            await self.brot.telescope.set_offset_ha(ha_offset)
            await self.brot.telescope.set_offset_dec(dec_offset)

        await self._settle_offsets(("HA", "DEC"), (-dra, ddec), resend, ("hourangleoffset", "declinationoffset"))
        await self.comm.set_state(IOffsetsRaDec, RaDecOffsetState(ra=dra, dec=ddec))

    async def get_fits_header_before(
        self, namespaces: list[str] | None = None, sender: str = "", **kwargs: Any
    ) -> dict[str, FitsHeaderEntry]:
        hdr = await BrotBaseTelescope.get_fits_header_before(self, namespaces=namespaces, sender=sender, **kwargs)
        tel = self.brot.telescope._telemetry
        hdr["TEL-FOCU"] = FitsHeaderEntry(self._focus_position, "Focus position [mm]")
        hdr["HAOFF"] = FitsHeaderEntry(tel.POSITION.INSTRUMENTAL.HA.OFFSET, "Hour Angle offset")
        hdr["DECOFF"] = FitsHeaderEntry(tel.POSITION.INSTRUMENTAL.DEC.OFFSET, "Declination offset")
        return self._filter_fits_namespace(hdr, sender=sender, namespaces=namespaces, **kwargs)

    async def add_pointing_measurement(self, **kwargs: Any) -> None:
        telemetry = self.brot.telescope._telemetry
        data = {
            "Time": Time.now().isot,
            "Ha": telemetry.OBJECT.EQUATORIAL.HA_APPARENT,
            "Dec": telemetry.OBJECT.EQUATORIAL.DEC_APPARENT,
            "HaOff": telemetry.POSITION.INSTRUMENTAL.HA.OFFSET
            / np.cos(np.radians(telemetry.OBJECT.EQUATORIAL.DEC_APPARENT))
            + telemetry.POINTING.OFFSETS.HA,
            "DecOff": telemetry.POSITION.INSTRUMENTAL.DEC.OFFSET + telemetry.POINTING.OFFSETS.DEC,
        }
        if self._pointing_log is not None:
            await self._pointing_log(**data)
        log.info("Pointing measurement written.")


class BrotAltAzTelescope(BrotBaseTelescope, IOffsetsAltAz, IPointingSeries):
    def __init__(
        self,
        pointing_file: str = "/pyobs/pointing.csv",
        **kwargs: Any,
    ):
        BrotBaseTelescope.__init__(self, **kwargs)
        self._pointing_log = None if pointing_file is None else CsvPublisher(pointing_file)

    async def _update(self) -> None:
        await super()._update()

        # The PLC clears the offsets on a new target. Callers add their correction to the published offsets, so these
        # have to follow the telemetry and not just the last set_offsets_altaz().
        if self.mqtt.plc_online is False:
            return
        axes = self.brot.telescope._telemetry.POSITION.INSTRUMENTAL
        await self.comm.set_state(IOffsetsAltAz, AltAzOffsetState(alt=axes.ALT.OFFSET, az=axes.AZ.OFFSET))

    @timeout(120)
    async def set_offsets_altaz(self, dalt: float, daz: float, **kwargs: Any) -> None:
        alt_offset = dalt * 3600
        az_offset = daz * 3600

        async def resend() -> None:
            await self.brot.telescope.set_offset_alt(alt_offset)
            await self.brot.telescope.set_offset_az(az_offset)

        await self._settle_offsets(("ALT", "AZ"), (dalt, daz), resend, ("elevationoffset", "azimuthoffset"))
        await self.comm.set_state(IOffsetsAltAz, AltAzOffsetState(alt=dalt, az=daz))

    async def get_fits_header_before(
        self, namespaces: list[str] | None = None, sender: str = "", **kwargs: Any
    ) -> dict[str, FitsHeaderEntry]:
        tel = self.brot.telescope._telemetry
        hdr = await BrotBaseTelescope.get_fits_header_before(self, namespaces=namespaces, sender=sender, **kwargs)
        hdr["TEL-FOCU"] = FitsHeaderEntry(self._focus_position, "Focus position [mm]")
        hdr["HAOFF"] = FitsHeaderEntry(tel.POSITION.INSTRUMENTAL.HA.OFFSET, "Hour Angle offset")
        hdr["DECOFF"] = FitsHeaderEntry(tel.POSITION.INSTRUMENTAL.DEC.OFFSET, "Declination offset")
        alt_off, az_off = self._raw_axis_offsets()
        hdr["ALTOFF"] = FitsHeaderEntry(alt_off, "Raw altitude axis offset incl. pointing offsets [deg]")
        hdr["AZOFF"] = FitsHeaderEntry(az_off, "Raw azimuth axis offset incl. pointing offsets [deg]")
        return self._filter_fits_namespace(hdr, sender=sender, namespaces=namespaces, **kwargs)

    def _raw_axis_offsets(self) -> tuple[float, float]:
        """Raw axis offsets as needed for fitting a pointing model.

        The azimuth offset in the telescope is an on-sky value, so it is divided by cos(alt) to get the offset on the
        axis, then the pointing offsets are added. Same convention as in BROTgui.

        Returns:
            Tuple of (alt, az) offsets on the axes in degrees.
        """
        telemetry = self.brot.telescope._telemetry
        alt_off = telemetry.POSITION.INSTRUMENTAL.ALT.OFFSET + telemetry.POINTING.OFFSETS.ALT
        az_off = (
            telemetry.POSITION.INSTRUMENTAL.AZ.OFFSET / np.cos(np.radians(telemetry.POSITION.HORIZONTAL.ALT))
            + telemetry.POINTING.OFFSETS.AZ
        )
        return float(alt_off), float(az_off)

    async def add_pointing_measurement(self, **kwargs: Any) -> None:
        telemetry = self.brot.telescope._telemetry
        alt_off, az_off = self._raw_axis_offsets()
        data = {
            "Time": Time.now().isot,
            "Az": telemetry.OBJECT.HORIZONTAL.AZ,
            "Alt": telemetry.OBJECT.HORIZONTAL.ALT,
            "AzOff": az_off,
            "AltOff": alt_off,
        }
        if self._pointing_log is not None:
            await self._pointing_log(**data)
        log.info("Pointing measurement written.")


class BrotAltAzDerotatorTelescope(BrotAltAzTelescope, IRotation):
    """A BROT alt/az telescope with a derotator.

    The PLC tracks the derotator itself; :meth:`set_rotation` sets the offset on top of the tracked angle, as defined
    by :class:`~pyobs.interfaces.IRotation`. The offset stays until the next :meth:`set_rotation`.
    """

    MOTION_STATUS_INTERFACES: ClassVar[list[str]] = [*BrotAltAzTelescope.MOTION_STATUS_INTERFACES, "IRotation"]

    def __init__(self, derotator_offset_rate: float = 0.5, **kwargs: Any):
        """
        Args:
            derotator_offset_rate: Rate [deg/s] at which the PLC ramps a new derotator offset during a track
                (fDerotatorOffsetRate), used to compute how long set_rotation() waits.
        """
        if derotator_offset_rate <= 0.0:
            raise ValueError("derotator_offset_rate must be positive.")
        BrotAltAzTelescope.__init__(self, **kwargs)
        self.derotator_offset_rate = derotator_offset_rate

    def _derotator_ramp_time(self, angle: float) -> float:
        """Seconds the PLC needs to apply a new offset: a ramp while tracking, at once otherwise."""
        if self.brot.telescope.motion_state != MotionState.TRACKING:
            return 0.0
        delta = abs(angle - float(self.brot.telescope.offset_derot))
        return delta / self.derotator_offset_rate + DEROT_RAMP_MARGIN

    def _derotator_wait_time(self, angle: float) -> float:
        """Longest time set_rotation() waits for the ramp: the computed ramp time without the PLC's feedback, some
        more with it, since then it waits for the real end of the ramp."""
        ramp = self._derotator_ramp_time(angle)
        if ramp > 0.0 and self.brot.telescope.has_derot_feedback:
            return DEROT_RAMP_TIMEOUT_FACTOR * ramp + DEROT_RAMP_MARGIN
        return ramp

    def _derotator_settled(self, angle: float) -> bool:
        tel = self.brot.telescope
        return (
            abs(float(tel.offset_derot_applied) - angle) <= DEROT_OFFSET_TOLERANCE
            and float(tel.derot_target_distance) <= DEROT_SETTLE_TOLERANCE
        )

    @timeout(calc_set_rotation_timeout)
    async def set_rotation(self, angle: float, **kwargs: Any) -> None:
        """Sets the derotator offset on top of the tracked angle.

        While tracking, this waits for the PLC to ramp to the new offset. If the PLC publishes the applied offset and
        the derotator's target distance (MONETcommon >= 0.41.0), it waits for those; otherwise for a time computed
        from derotator_offset_rate. Such a PLC also refuses an offset the derotator can't reach during the track.

        Raises:
            ValueError: If the angle is outside +-360 deg.
            MoveError: If the PLC refuses or does not report the new offset, or the ramp does not finish in time.
        """
        if not -360.0 <= angle <= 360.0:
            raise ValueError(f"Derotator offset {angle} outside +-360 deg.")

        tel = self.brot.telescope
        tracking = tel.motion_state == MotionState.TRACKING
        feedback = tel.has_derot_feedback
        old = float(tel.offset_derot)
        ramp = self._derotator_ramp_time(angle)
        log.info("Setting derotator offset to %.3f deg...", angle)
        await self._change_motion_status(MotionStatus.SLEWING, interface="IRotation")
        try:
            refused = refusal_check(self.mqtt, "derotatoroffset", exc.MoveError)
            await tel.set_offset_derot(angle)
            try:
                await asyncio.wait_for(
                    wait_until_settled(
                        lambda: abs(float(tel.offset_derot) - angle) <= DEROT_OFFSET_TOLERANCE,
                        self.mqtt,
                        resend=lambda: tel.set_offset_derot(angle),
                        refused=refused,
                    ),
                    DEROT_ACCEPT_TIMEOUT,
                )
            except TimeoutError:
                if feedback and tracking and abs(float(tel.offset_derot) - old) <= DEROT_OFFSET_TOLERANCE:
                    raise exc.MoveError(
                        f"PLC refused the derotator offset {angle:.3f} deg: out of the derotator's reach during "
                        f"this track (see the PLC log)."
                    ) from None
                raise exc.MoveError("PLC did not report the new derotator offset.") from None

            if tracking and feedback:
                # wait for the PLC to report the end of the ramp
                timeout = self._derotator_wait_time(angle)
                try:
                    await asyncio.wait_for(
                        wait_until_settled(lambda: self._derotator_settled(angle), self.mqtt, refused=refused), timeout
                    )
                except TimeoutError:
                    raise exc.MoveError(
                        f"Derotator did not settle within {timeout:.0f} s: applied offset "
                        f"{float(tel.offset_derot_applied):.3f} deg, {float(tel.derot_target_distance):.3f} deg "
                        f"from target."
                    ) from None
            else:
                # no feedback from the PLC (or not tracking, then ramp is 0): wait for the computed ramp time
                deadline = time.monotonic() + ramp
                while time.monotonic() < deadline:
                    await check_settling_alive(self.mqtt, refused=refused)
                    await asyncio.sleep(min(1.0, max(0.0, deadline - time.monotonic())))
        except exc.ModuleLocalError:
            # somebody on site took over, the derotator is fine
            await self._change_motion_status(self.motion_status(), interface="IRotation")
            raise
        except Exception:
            await self._change_motion_status(MotionStatus.ERROR, interface="IRotation")
            raise

        await self._change_motion_status(self.motion_status(), interface="IRotation")
        await self._publish_rotation_state()
        log.info("Derotator offset set.")

    async def stop_motion(self, device: str | None = None, **kwargs: Any) -> None:
        """Stops the telescope. The derotator follows the mount and has no stop of its own, so stopping only
        IRotation does nothing."""
        if device == "IRotation":
            return
        await BrotAltAzTelescope.stop_motion(self, device, **kwargs)

    async def _publish_rotation_state(self) -> None:
        tel = self.brot.telescope
        await self.comm.set_state(IRotation, RotationState(rotation=tel.offset_derot, position=tel.derot_angle))

    async def _update(self) -> None:
        await BrotAltAzTelescope._update(self)
        if self.mqtt.plc_online is False:
            return
        await self._publish_rotation_state()

    async def get_fits_header_before(
        self, namespaces: list[str] | None = None, sender: str = "", **kwargs: Any
    ) -> dict[str, FitsHeaderEntry]:
        hdr = await BrotAltAzTelescope.get_fits_header_before(self, namespaces=namespaces, sender=sender, **kwargs)
        # the offset in the setpoint: differs from the requested one during a ramp, published since MONETcommon 0.41.0
        tel = self.brot.telescope
        derotoff = tel.offset_derot_applied if tel.has_derot_feedback else tel.offset_derot
        hdr["DEROTOFF"] = FitsHeaderEntry(derotoff, "Derotator offset [deg]")
        hdr["TEL-DERO"] = FitsHeaderEntry(self.brot.telescope.derot_angle, "Derotator angle [deg]")
        return self._filter_fits_namespace(hdr, sender=sender, namespaces=namespaces, **kwargs)


__all__ = ["BrotRaDecTelescope", "BrotAltAzTelescope", "BrotAltAzDerotatorTelescope"]
