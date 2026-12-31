import asyncio
import logging
from typing import Any

from pybrotlib import BROT
from pybrotlib.components.roof import RoofStatus
from pyobs.events import RoofClosingEvent, RoofOpenedEvent
from pyobs.modules import timeout
from pyobs.modules.roof.baseroof import BaseRoof
from pyobs.utils import exceptions as exc
from pyobs.utils.enums import MotionStatus
from pyobs.utils.parallel import run_abortable
from pyobs.utils.threads import LockWithAbort

from ._local import KeyTransport, follow_key, raise_if_locked
from ._settle import check_not_local, refusal_check, wait_until_settled

log = logging.getLogger(__name__)

# seconds after which opening or closing the roof is given up
MOTION_TIMEOUT = 300.0


class BrotRoof(BaseRoof):
    def __init__(
        self,
        host: str,
        name: str,
        port: int = 1883,
        lock_on_local: bool = False,
        **kwargs: Any,
    ):
        """
        Args:
            lock_on_local: Send nothing to the PLC while the cabinet key is on Local or its position is unknown, and set
                the module to local mode on Local. Only for PLCs that publish TELESCOPE.STATUS.LOCAL_MODE.
        """
        BaseRoof.__init__(self, **kwargs)
        self.mqtt = KeyTransport(host, port, lock_on_local=lock_on_local)
        self.brot = BROT(self.mqtt, name)

        # only one of init() and park() at a time, the latest one wins
        self._motion_lock = asyncio.Lock()
        self._abort_motion = asyncio.Event()

        # add thread for pulling the status constantly
        self.add_background_task(self._update_status_task)

    async def open(self) -> None:
        await BaseRoof.open(self)
        asyncio.create_task(self.mqtt.run())

        await self.comm.register_event(RoofOpenedEvent)
        await self.comm.register_event(RoofClosingEvent)

    async def _update_status_task(self) -> None:
        while True:
            await follow_key(self, self.mqtt)
            if self.mqtt.connected:
                await self._update_status()
            await asyncio.sleep(1)

    async def _update_status(self) -> None:
        # the broker can stay up while the PLC is gone, leaving telemetry frozen: don't report it as current
        if self.mqtt.plc_online is False:
            await self._error_state("PLC is offline.", log_once=True)
            return

        # check whats up
        match self.brot.roof.status:
            case RoofStatus.ERROR:
                await self._error_state(log_once=True)
            case RoofStatus.CLOSED:
                await self._change_motion_status(MotionStatus.PARKED)
            case RoofStatus.OPENING:
                await self._change_motion_status(MotionStatus.INITIALIZING)
            case RoofStatus.CLOSING:
                await self._change_motion_status(MotionStatus.PARKING)
            case RoofStatus.OPEN:
                await self._change_motion_status(MotionStatus.POSITIONED)
            case RoofStatus.STOPPED:
                await self._change_motion_status(MotionStatus.IDLE)

    @timeout(300)
    async def init(self, **kwargs: Any) -> None:
        # weather?
        if not self.is_weather_good():
            raise exc.InitRefusedError("Weather seems to be bad.")

        log.info("Opening roof")
        interrupted = self._motion_lock.locked()
        async with LockWithAbort(self._motion_lock, self._abort_motion):
            await run_abortable(
                self._open_roof(interrupted),
                self._abort_motion,
                MOTION_TIMEOUT,
                aborted=exc.InitAbortedError("Opening the roof was aborted by another command."),
                timed_out=exc.InitError(f"Roof did not open within {MOTION_TIMEOUT:.0f}s."),
            )

    async def _open_roof(self, interrupted: bool) -> None:
        # after an interrupted park() the telemetry may still say OPEN with the close command under way
        if self.brot.roof.status == RoofStatus.OPEN and not interrupted:
            # tell others anyway, they may wait for it, e.g. to initialize the telescope
            await self._change_motion_status(MotionStatus.POSITIONED)
            await self.comm.send_event(RoofOpenedEvent())
            return
        elif self.brot.roof.status == RoofStatus.ERROR:
            await self._error_state("Roof is in error state. Cannot open.")
            raise exc.InitError("Roof is in error state. Cannot open.")

        raise_if_locked(self.mqtt)
        await self._change_motion_status(MotionStatus.INITIALIZING)

        # send open command; key on Local: nothing was started and the roof is fine, so not an InitError
        refused = refusal_check(self.mqtt, "dome_open", exc.InitError, local_error=exc.InitRefusedError)
        await self.brot.roof.open()
        await wait_until_settled(
            lambda: self.brot.roof.status == RoofStatus.OPEN, self.mqtt, poll_interval=1.0, refused=refused
        )
        log.info("Roof is open.")

        await self._change_motion_status(MotionStatus.POSITIONED)
        await self.comm.send_event(RoofOpenedEvent())

    @timeout(300)
    async def park(self, **kwargs: Any) -> None:
        interrupted = self._motion_lock.locked()
        async with LockWithAbort(self._motion_lock, self._abort_motion):
            await run_abortable(
                self._close_roof(interrupted),
                self._abort_motion,
                MOTION_TIMEOUT,
                aborted=exc.AbortedError("Closing the roof was aborted by another command."),
                timed_out=exc.ParkError(f"Roof did not close within {MOTION_TIMEOUT:.0f}s."),
            )

    async def _close_roof(self, interrupted: bool) -> None:
        # after an interrupted init() the telemetry may still say CLOSED with the open command under way
        if self.brot.roof.status == RoofStatus.CLOSED and not interrupted:
            return
        elif self.brot.roof.status == RoofStatus.ERROR:
            await self._error_state("Roof is in error state. Cannot close.")
            raise exc.ParkError("Roof is in error state. Cannot close.")
        raise_if_locked(self.mqtt)
        check_not_local(self.brot.roof._telemetry, exc.ParkError)

        await self._change_motion_status(MotionStatus.PARKING)
        await self.comm.send_event(RoofClosingEvent())

        # close roof
        refused = refusal_check(self.mqtt, "dome_close", exc.ParkError)
        await self.brot.roof.close()
        await wait_until_settled(
            lambda: self.brot.roof.status == RoofStatus.CLOSED, self.mqtt, poll_interval=1.0, refused=refused
        )
        log.info("Roof is closed.")

        await self._change_motion_status(MotionStatus.PARKED)

    async def stop_motion(self, device: str | None = None, **kwargs: Any) -> None:
        if self._motion_lock.locked():
            self._abort_motion.set()
        await self.brot.roof.stop()

    async def _error_state(self, mess: str = "Roof is in error state.", log_once: bool = False) -> None:
        if not log_once or self.motion_status() != MotionStatus.ERROR:
            log.error(mess)
        await self._change_motion_status(MotionStatus.ERROR)


__all__ = ["BrotRoof"]
