import asyncio
import logging
from collections.abc import Coroutine
from typing import Any

from pybrotlib import BROT
from pybrotlib.components.dome import DomeShutterStatus, DomeStatus
from pyobs.events import RoofClosingEvent, RoofOpenedEvent
from pyobs.interfaces import AltAzState, FitsHeaderEntry, IDome, IPointingAltAz
from pyobs.modules import timeout
from pyobs.modules.roof.basedome import BaseDome
from pyobs.utils import exceptions as exc
from pyobs.utils.enums import MotionStatus
from pyobs.utils.parallel import run_abortable
from pyobs.utils.threads import LockWithAbort

from ._local import KeyTransport, follow_key, raise_if_locked
from ._settle import check_not_local, check_settling_alive, refusal_check

log = logging.getLogger(__name__)

# seconds after which opening or closing the dome is given up
MOTION_TIMEOUT = 300.0


class BrotDome(BaseDome, IDome):
    def __init__(
        self,
        host: str,
        name: str,
        port: int = 1883,
        keepalive: int = 60,
        lock_on_local: bool = False,
        **kwargs: Any,
    ):
        """
        Args:
            lock_on_local: Send nothing to the PLC while the cabinet key is on Local or its position is unknown, and set
                the module to local mode on Local. Only for PLCs that publish TELESCOPE.STATUS.LOCAL_MODE.
        """
        BaseDome.__init__(self, **kwargs)
        self.mqtt = KeyTransport(host, port, lock_on_local=lock_on_local)
        self.brot = BROT(self.mqtt, name)

        # only one of init() and park() at a time, the latest one wins
        self._motion_lock = asyncio.Lock()
        self._abort_motion = asyncio.Event()

        self.add_background_task(self._update_status)

    async def open(self) -> None:
        await BaseDome.open(self)
        asyncio.create_task(self.mqtt.run())
        await asyncio.sleep(2)
        await self.comm.register_event(RoofOpenedEvent)
        await self.comm.register_event(RoofClosingEvent)
        await self.comm.set_state(IPointingAltAz, AltAzState(alt=0.0, az=self.brot.dome.azimuth))
        if self.brot.dome.status == DomeStatus.ERROR:
            await self._error_state()
        elif self.brot.dome.in_motion:
            await self._change_motion_status(MotionStatus.SLEWING)
            log.info("Dome is already in motion. Please make sure it is not used by another instance!")
        elif self.brot.dome.status == DomeStatus.PARKED and self.brot.dome.shutter == DomeShutterStatus.CLOSED:
            await self._change_motion_status(MotionStatus.PARKED)
            log.info("Dome is closed and parked.")
        else:
            await self._change_motion_status(MotionStatus.POSITIONED)
            log.info("Dome is already online. Please make sure it is not used by another instance!")

    async def _update_status(self) -> None:
        while True:
            try:
                await follow_key(self, self.mqtt)
                current_state = self.motion_status()
                new_state = current_state
                if self.mqtt.plc_online is False:
                    # the broker can stay up while the PLC is gone, leaving telemetry frozen
                    if current_state != MotionStatus.ERROR:
                        await self._error_state("PLC is offline.")
                    await asyncio.sleep(1)
                    continue
                if current_state == MotionStatus.INITIALIZING:
                    pass
                elif current_state == MotionStatus.PARKING:
                    pass
                elif self.brot.dome.status == DomeStatus.ERROR:
                    new_state = MotionStatus.ERROR
                elif self.brot.dome.status == DomeStatus.PARKED and self.brot.dome.shutter == DomeShutterStatus.CLOSED:
                    new_state = MotionStatus.PARKED
                elif self.brot.dome.in_motion:
                    new_state = MotionStatus.SLEWING
                else:
                    new_state = MotionStatus.POSITIONED
                if new_state != current_state:
                    await self._change_motion_status(new_state)
                await self.comm.set_state(IPointingAltAz, AltAzState(alt=0.0, az=self.brot.dome.azimuth))
            except asyncio.CancelledError:
                return
            except Exception:
                pass
            await asyncio.sleep(1)

    @timeout(300)
    async def init(self, **kwargs: Any) -> None:
        # weather?
        if not self.is_weather_good():
            raise exc.InitRefusedError("Weather seems to be bad.")

        log.info("Opening roof")
        interrupted = self._motion_lock.locked()
        async with LockWithAbort(self._motion_lock, self._abort_motion):
            await self._run_motion(
                self._open_dome(interrupted),
                aborted=exc.InitAbortedError("Opening the dome was aborted by another command."),
                timed_out=exc.InitError(f"Dome did not open within {MOTION_TIMEOUT:.0f}s."),
            )

    async def _run_motion(
        self, action: Coroutine[Any, Any, None], aborted: exc.PyobsError, timed_out: exc.PyobsError
    ) -> None:
        try:
            await run_abortable(action, self._abort_motion, MOTION_TIMEOUT, aborted=aborted, timed_out=timed_out)
        except (exc.AbortedError, exc.InitAbortedError):
            # the command that took over sets the status
            raise
        except Exception:
            # _update_status() leaves INITIALIZING and PARKING alone, so end them here
            if self.motion_status() in (MotionStatus.INITIALIZING, MotionStatus.PARKING):
                await self._change_motion_status(MotionStatus.IDLE)
            raise

    async def _open_dome(self, interrupted: bool) -> None:
        # after an interrupted park() the telemetry may still say OPEN with the close command under way
        is_open = self.brot.dome.shutter == DomeShutterStatus.OPEN and not interrupted
        if is_open and self.brot.dome.status == DomeStatus.TRACKING:
            # tell others anyway, they may wait for it, e.g. to initialize the telescope
            await self._change_motion_status(MotionStatus.POSITIONED)
            await self.comm.send_event(RoofOpenedEvent())
            return
        elif self.brot.dome.status == DomeStatus.ERROR:
            await self._error_state("Dome is in error state. Cannot open.")
            raise exc.InitError("Dome is in error state. Cannot open.")

        raise_if_locked(self.mqtt)
        await self._change_motion_status(MotionStatus.INITIALIZING)

        # key on Local: nothing was started and the dome is fine, so not an InitError
        refused = refusal_check(self.mqtt, "dome_open", exc.InitError, local_error=exc.InitRefusedError)
        await self.brot.dome.open()
        while True:
            match self.brot.dome.shutter:
                case DomeShutterStatus.OPEN:
                    log.info("Dome is open.")
                    break
                case _:
                    pass
            await check_settling_alive(self.mqtt, refused=refused)
            await asyncio.sleep(1)
        refused = refusal_check(self.mqtt, "dome_track", exc.InitError, local_error=exc.InitRefusedError)
        await self.brot.dome.start_tracking()
        while True:
            match self.brot.dome.status:
                case DomeStatus.TRACKING:
                    log.info("Dome is tracking the telescope azimuth.")
                    break
                case DomeStatus.ERROR:
                    await self._error_state()
                    raise exc.InitError("Dome entered error state while starting tracking.")
                case _:
                    pass
            await check_settling_alive(self.mqtt, refused=refused)
            await asyncio.sleep(1)
        await self._change_motion_status(MotionStatus.POSITIONED)
        await self.comm.send_event(RoofOpenedEvent())

    @timeout(300)
    async def park(self, **kwargs: Any) -> None:
        interrupted = self._motion_lock.locked()
        async with LockWithAbort(self._motion_lock, self._abort_motion):
            await self._run_motion(
                self._close_dome(interrupted),
                aborted=exc.AbortedError("Closing the dome was aborted by another command."),
                timed_out=exc.ParkError(f"Dome did not close within {MOTION_TIMEOUT:.0f}s."),
            )

    async def _close_dome(self, interrupted: bool) -> None:
        closed = self.brot.dome.status == DomeStatus.PARKED and self.brot.dome.shutter == DomeShutterStatus.CLOSED
        if closed and not interrupted:
            return
        elif self.brot.dome.status == DomeStatus.ERROR:
            await self._error_state("Dome is in error state. Cannot close/park.")
            raise exc.ParkError("Dome is in error state. Cannot close/park.")
        raise_if_locked(self.mqtt)
        check_not_local(self.brot.dome._telemetry, exc.ParkError)

        await self._change_motion_status(MotionStatus.PARKING)
        await self.comm.send_event(RoofClosingEvent())
        refused = refusal_check(self.mqtt, "dome_track", exc.ParkError)
        await self.brot.dome.stop_tracking()
        while True:
            match self.brot.dome.status:
                case DomeStatus.TRACKING:
                    pass
                case DomeStatus.ERROR:
                    await self._error_state()
                    raise exc.ParkError("Dome entered error state while stopping tracking.")
                case _:
                    break
            await check_settling_alive(self.mqtt, refused=refused)
            await asyncio.sleep(1)
        refused = refusal_check(self.mqtt, "dome_close", exc.ParkError)
        await self.brot.dome.close()
        while True:
            match self.brot.dome.shutter:
                case DomeShutterStatus.CLOSED:
                    log.info("Dome shutter is closed.")
                    break
                case _:
                    pass
            await check_settling_alive(self.mqtt, refused=refused)
            await asyncio.sleep(1)
        refused = refusal_check(self.mqtt, "dome_park", exc.ParkError)
        await self.brot.dome.park()
        while True:
            match self.brot.dome.status:
                case DomeStatus.PARKED:
                    log.info("Dome is parked.")
                    break
                case DomeStatus.ERROR:
                    await self._error_state()
                    raise exc.ParkError("Dome entered error state while parking.")
                case _:
                    pass
            await check_settling_alive(self.mqtt, refused=refused)
            await asyncio.sleep(1)
        await self._change_motion_status(MotionStatus.PARKED)

    async def stop_motion(self, device: str | None = None, **kwargs: Any) -> None:
        pass  # no stopping of the roof possible

    async def move_altaz(self, alt: float, az: float, **kwargs: Any) -> None:
        pass  # dome tracks telescope automatically

    async def _error_state(self, mess: str = "Dome is in error state.") -> None:
        log.error(mess)
        await self._change_motion_status(MotionStatus.ERROR)

    async def get_fits_header_before(
        self, namespaces: list[str] | None = None, **kwargs: Any
    ) -> dict[str, FitsHeaderEntry]:
        """Returns FITS header for the current status of this module."""

        hdr = await BaseDome.get_fits_header_before(self, namespaces, **kwargs)
        hdr["DOMESHUT"] = FitsHeaderEntry(self.brot.dome.shutter.name, "Dome shutter status")
        return hdr


__all__ = ["BrotDome"]
