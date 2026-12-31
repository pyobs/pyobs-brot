"""With lock_on_local nothing at all is sent to the PLC unless the cabinet key is known to be on Remote."""

import asyncio
import time
from typing import Any
from unittest.mock import AsyncMock, MagicMock

import pytest
from pyobs.events import RoofClosingEvent, RoofOpenedEvent
from pyobs.interfaces import IReady
from pyobs.utils import exceptions as exc
from pyobs.utils.enums import ModuleState, MotionStatus

from pyobs_brot import BrotDome, BrotRaDecTelescope, BrotRoof
from pyobs_brot._local import KEY_FIELD, KEY_MAX_AGE, KeyTransport, SkipWhileLocked, follow_key
from pyobs_brot._settle import wait_until_settled


def _key(transport: KeyTransport, local: bool | None) -> None:
    """Put the transport into the state after a telemetry message with this key position, None for no message."""
    transport._connected = True
    transport._connected_event.set()
    transport._last_message_at = time.monotonic()
    transport.telemetry.TELESCOPE.STATUS.LOCAL_MODE = int(bool(local))
    transport._field_times.clear()
    if local is not None:
        transport._field_times[KEY_FIELD] = time.monotonic()


def _transport(local: bool | None, lock_on_local: bool = True) -> KeyTransport:
    transport = KeyTransport("localhost", 1883, lock_on_local=lock_on_local)
    transport._client = MagicMock(publish=AsyncMock())
    _key(transport, local)
    return transport


def _sent(transport: KeyTransport) -> int:
    return transport._client.publish.await_count  # type: ignore[union-attr]


def _module(cls: type, local: bool | None, **kwargs: Any) -> Any:
    module = cls(host="localhost", name="50cm", lock_on_local=True, **kwargs)
    module.mqtt._client = MagicMock(publish=AsyncMock())
    module.comm.set_state = AsyncMock()
    module.comm.send_event = AsyncMock()
    module._state = ModuleState.READY
    _key(module.mqtt, local)
    return module


# --- transport


@pytest.mark.asyncio
async def test_remote_sends_local_and_unknown_do_not() -> None:
    transport = _transport(False)
    await transport.publish("50cm/Telescope/SET", "command stop=1")
    assert _sent(transport) == 1
    for local in (True, None):
        _key(transport, local)
        with pytest.raises(exc.ModuleLocalError):
            await transport.publish("50cm/Telescope/SET", "command stop=1")
    assert _sent(transport) == 1


@pytest.mark.asyncio
async def test_old_position_and_offline_plc_count_as_unknown() -> None:
    transport = _transport(False)
    transport._field_times[KEY_FIELD] = time.monotonic() - KEY_MAX_AGE - 1.0
    assert transport.key_is_local is None and transport.locked
    _key(transport, False)
    transport.plc_online = False
    assert transport.key_is_local is None and transport.locked


@pytest.mark.asyncio
async def test_without_option_everything_is_sent() -> None:
    transport = _transport(True, lock_on_local=False)
    await transport.publish("MONETN/Telescope/SET", "command stop=1")
    assert _sent(transport) == 1


@pytest.mark.asyncio
async def test_publishers_are_skipped_without_an_error() -> None:
    transport = _transport(True)
    publisher = SkipWhileLocked(transport)
    await publisher.publish("50cm/Telescope/SET", "command temperature=1.0")
    assert _sent(transport) == 0
    _key(transport, False)
    await publisher.publish("50cm/Telescope/SET", "command temperature=1.0")
    assert _sent(transport) == 1


@pytest.mark.asyncio
async def test_turning_the_key_ends_a_wait_and_stops_resending() -> None:
    transport = _transport(False)
    resend = AsyncMock()

    async def turn() -> None:
        await asyncio.sleep(0.01)
        _key(transport, True)

    task = asyncio.create_task(turn())
    with pytest.raises(exc.ModuleLocalError):
        await wait_until_settled(lambda: False, transport, resend=resend, resend_interval=60, poll_interval=0.002)
    await task
    resend.assert_not_awaited()


# --- modules


@pytest.mark.asyncio
@pytest.mark.parametrize("local", [True, None])
@pytest.mark.parametrize(
    ("cls", "method", "args"),
    [
        (BrotRaDecTelescope, "stop_motion", ()),
        (BrotRaDecTelescope, "init", ()),
        (BrotRaDecTelescope, "park", ()),
        (BrotRaDecTelescope, "set_focus", (1.0,)),
        (BrotRaDecTelescope, "set_offsets_radec", (0.1, 0.1)),
        (BrotDome, "init", ()),
        (BrotDome, "park", ()),
        (BrotRoof, "init", ()),
        (BrotRoof, "park", ()),
        (BrotRoof, "stop_motion", ()),
    ],
)
async def test_no_command_is_sent(cls: type, method: str, args: tuple[Any, ...], local: bool | None) -> None:
    module = _module(cls, local)
    telescope = module.mqtt.telemetry.TELESCOPE
    # parked and closed for init, otherwise ready and open, so that there is something to do
    telescope.READY_STATE = 0.0 if method == "init" else 1.0
    module.mqtt.telemetry.AUXILIARY.DOME.REALPOS = 0.0 if method == "init" else 1.0
    module.mqtt.telemetry.AUXILIARY.DOME.READY_STATE = 0.0 if method == "init" else 8.0
    with pytest.raises(exc.ModuleLocalError):
        await getattr(module, method)(*args)
    assert _sent(module.mqtt) == 0
    events = [type(c.args[0]) for c in module.comm.send_event.await_args_list]
    assert RoofClosingEvent not in events and RoofOpenedEvent not in events


@pytest.mark.asyncio
async def test_module_follows_the_key() -> None:
    module = _module(BrotRoof, True)
    await follow_key(module, module.mqtt)
    assert module._state == ModuleState.LOCAL
    # a lost connection does not change anything
    _key(module.mqtt, None)
    await follow_key(module, module.mqtt)
    assert module._state == ModuleState.LOCAL
    _key(module.mqtt, False)
    await follow_key(module, module.mqtt)
    assert module._state == ModuleState.READY
    _key(module.mqtt, None)
    await follow_key(module, module.mqtt)
    assert module._state == ModuleState.READY


@pytest.mark.asyncio
@pytest.mark.parametrize("state", [ModuleState.STARTING, ModuleState.ERROR])
async def test_starting_and_error_are_left_alone(state: ModuleState) -> None:
    module = _module(BrotRoof, True)
    module._state = state
    await follow_key(module, module.mqtt)
    assert module._state == state


@pytest.mark.asyncio
@pytest.mark.parametrize(("local", "ready"), [(True, False), (None, False), (False, True)])
async def test_telescope_is_only_ready_in_remote(local: bool | None, ready: bool) -> None:
    module = _module(BrotRaDecTelescope, local)
    module._change_motion_status = AsyncMock()
    module.mqtt.telemetry.TELESCOPE.READY_STATE = 1.0
    await module._update()
    states = [c.args[1].ready for c in module.comm.set_state.await_args_list if c.args[0] is IReady]
    assert states == [ready]


@pytest.mark.asyncio
async def test_focus_is_not_in_error_after_the_key_was_turned() -> None:
    module = _module(BrotRaDecTelescope, True)
    module.mqtt.telemetry.TELESCOPE.READY_STATE = 1.0
    module._change_motion_status = AsyncMock()
    with pytest.raises(exc.ModuleLocalError):
        await module.set_focus(1.0)
    assert module._change_motion_status.await_args_list[-1].args[0] == MotionStatus.IDLE


@pytest.mark.asyncio
async def test_focus_does_not_hide_parking_after_the_key_was_turned() -> None:
    module = _module(BrotRaDecTelescope, True)
    module.mqtt.telemetry.TELESCOPE.READY_STATE = 1.0
    module._is_starting_or_parking = lambda: True
    module._change_motion_status = AsyncMock()
    with pytest.raises(exc.ModuleLocalError):
        await module.set_focus(1.0)
    assert [c.args[0] for c in module._change_motion_status.await_args_list] == [MotionStatus.SLEWING]
