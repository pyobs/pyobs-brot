"""The Local/Remote key of the telescope cabinet, for sites where pyobs may only send commands in Remote."""

import logging
from typing import Any

from pybrotlib.transport import MQTTTransport, Transport
from pyobs.modules import Module
from pyobs.utils import exceptions as exc
from pyobs.utils.enums import ModuleState

log = logging.getLogger(__name__)

KEY_FIELD = "TELESCOPE.STATUS.LOCAL_MODE"

# The PLC publishes the key position at least every 5 s. Older than this [s], the position counts as unknown.
KEY_MAX_AGE = 20.0


class KeyTransport(MQTTTransport):
    """MQTT transport that, with ``lock_on_local``, sends nothing to the PLC unless the key is known to be on Remote.

    This is the one place all commands of a module go through, including stop, retries and the clean-up after an abort.
    """

    def __init__(self, *args: Any, lock_on_local: bool = False, **kwargs: Any) -> None:
        super().__init__(*args, **kwargs)
        self.lock_on_local = lock_on_local

    @property
    def key_is_local(self) -> bool | None:
        """Whether the key is on Local, None if unknown (not connected, PLC offline, no or old telemetry)."""
        age = self.field_age(KEY_FIELD)
        if not self.connected or self.plc_online is False or age is None or age > KEY_MAX_AGE:
            return None
        return self.telemetry.TELESCOPE.STATUS.LOCAL_MODE != 0

    @property
    def locked(self) -> bool:
        """Whether nothing may be sent. An unknown key position counts as Local."""
        return self.lock_on_local and self.key_is_local is not False

    async def publish(self, topic: str, message: str, qos: int = 1) -> None:
        raise_if_locked(self)
        await super().publish(topic, message, qos)


class SkipWhileLocked(Transport):
    """For the weather and UT1-UTC publishers: drops their messages while the transport is locked.

    They run all the time, so an error would end them or fill the log.
    """

    def __init__(self, transport: KeyTransport) -> None:
        super().__init__(command_channel=transport.command_channel)
        self._transport = transport

    async def publish(self, topic: str, message: str, qos: int = 1) -> None:
        if not self._transport.locked:
            await self._transport.publish(topic, message, qos)


def is_locked(transport: Transport) -> bool:
    return isinstance(transport, KeyTransport) and transport.locked


def raise_if_locked(transport: Transport) -> None:
    """Raise ModuleLocalError if nothing may be sent to the PLC."""
    if isinstance(transport, KeyTransport) and transport.locked:
        if transport.key_is_local is None:
            raise exc.ModuleLocalError("Position of the cabinet key is unknown, not sending any command.")
        raise exc.ModuleLocalError("Cabinet key is on Local, not sending any command.")


async def follow_key(module: Module, transport: Transport) -> None:
    """Set the state of the module to LOCAL while the key is on Local, and back to READY on Remote.

    Only for a known position: a short loss of the connection locks the transport, but does not change the state, since
    that would pause the robot until somebody starts it again. Other states (STARTING, ERROR) are left alone.
    """
    if not isinstance(transport, KeyTransport) or not transport.lock_on_local:
        return
    local = transport.key_is_local
    state = await module.get_state()
    if local is True and state == ModuleState.READY:
        log.warning("Cabinet key is on Local, not sending any commands to the PLC.")
        await module.set_state(ModuleState.LOCAL)
    elif local is False and state == ModuleState.LOCAL:
        log.info("Cabinet key is on Remote again.")
        await module.set_state(ModuleState.READY)
