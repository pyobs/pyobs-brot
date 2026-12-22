import asyncio
import time
from collections.abc import Awaitable, Callable, Coroutine, Iterable
from typing import Any

from pybrotlib.telemetry import Telemetry
from pybrotlib.transport.transport import Transport
from pyobs.utils import exceptions as exc

DEFAULT_RESEND_INTERVAL = 20.0
DEFAULT_STALE_AFTER = 5.0
DEFAULT_POLL_INTERVAL = 0.1

# raises if the PLC refused the command a wait loop is waiting for, see refusal_check()
RefusalCheck = Callable[[], None]


def refusal_check(
    transport: Transport,
    verbs: str | Iterable[str],
    error: type[exc.PyobsError],
    local_error: type[exc.PyobsError] | None = None,
) -> RefusalCheck:
    """Create a check for a PLC refusal of the command that is about to be sent.

    Call it right before sending the command: the time of the call is the start of the window in which a refusal
    counts (see pybrotlib's Transport.last_refusal()). The returned function raises ``local_error`` (or ``error`` if
    not given) when the cabinet key is on Local, and ``error`` for any other refusal, both with the PLC's reason.

    Args:
        transport: The transport the command goes through.
        verbs: The command verbs to watch, e.g. "power" or ("elevationoffset", "azimuthoffset").
        error: Exception raised for a refusal.
        local_error: Exception raised for a refusal because the cabinet key is on Local.
    """
    since = time.monotonic()
    watched = [verbs] if isinstance(verbs, str) else list(verbs)

    def check() -> None:
        refusal = transport.last_refusal(watched, since)
        if refusal is None:
            return
        if refusal.local:
            raise (local_error or error)(f"PLC refused {refusal.verb}: cabinet key is on Local.")
        raise error(f"PLC refused {refusal.verb}: {refusal.reason}")

    return check


def check_not_local(telemetry: Telemetry, error: type[exc.PyobsError]) -> None:
    """Raise `error` if the telemetry says the cabinet key is on Local, so that no command is sent at all.

    A PLC that does not publish the key position reads as not Local, then only refusal_check() catches it.
    """
    if telemetry.TELESCOPE.STATUS.LOCAL_MODE == 1:
        raise error("Cabinet key is on Local, not sending any command.")


def _check_alive(transport: Transport, stale_after: float, refused: RefusalCheck | None = None) -> None:
    # a refusal explains a missing reaction better than anything else, so check it first
    if refused is not None:
        refused()
    # plc_online is None for PLCs without last-will support: unknown, fall through to the stall check
    if transport.plc_online is False:
        raise exc.MoveError("PLC went offline while waiting to settle.")
    age = transport.telemetry_age()
    if not transport.connected or age is None or age > stale_after:
        raise exc.MoveError("Telemetry stream stalled while waiting to settle.")


async def wait_until_settled(
    condition: Callable[[], bool],
    transport: Transport,
    *,
    resend: Callable[[], Awaitable[None]] | None = None,
    resend_interval: float = DEFAULT_RESEND_INTERVAL,
    stale_after: float = DEFAULT_STALE_AFTER,
    poll_interval: float = DEFAULT_POLL_INTERVAL,
    refused: RefusalCheck | None = None,
) -> None:
    """Wait for `condition()` to become true, driven by `transport`'s telemetry.

    Unlike a bare polling loop, this fails fast with a distinct `MoveError` when the
    telemetry stream has stalled (disconnected, or no message for `stale_after` seconds)
    instead of silently spinning on frozen data until an outer method timeout fires. If
    `resend` is given, it is called every `resend_interval` seconds while still waiting,
    to recover from a command that was silently dropped -- only safe for idempotent
    absolute-setpoint commands, not one-shot triggers. If `refused` is given (see
    `refusal_check`), it is called on every poll, so a command the PLC refused fails at once.
    """
    last_resend = time.monotonic()
    while not condition():
        _check_alive(transport, stale_after, refused)
        if resend is not None and time.monotonic() - last_resend >= resend_interval:
            await resend()
            last_resend = time.monotonic()
        await asyncio.sleep(poll_interval)


async def run_abortable(
    action: Coroutine[Any, Any, None],
    abort_event: asyncio.Event,
    timeout: float,
    aborted: exc.PyobsError,
    timed_out: exc.PyobsError,
) -> None:
    """Run an action until it is done, gets aborted or takes longer than `timeout`.

    @timeout only tells remote callers how long to wait, so without this a wait for a state that never comes would
    hang forever.

    Args:
        action: Coroutine that sends the commands and returns once they are done.
        abort_event: Set by the next command, which is waiting for the lock.
        timeout: Seconds after which the action is given up.
        aborted: Raised if another command took over.
        timed_out: Raised if the action did not finish in time.
    """
    action_task = asyncio.create_task(action)
    abort_task = asyncio.create_task(abort_event.wait())
    try:
        done, _ = await asyncio.wait({action_task, abort_task}, timeout=timeout, return_when=asyncio.FIRST_COMPLETED)
    finally:
        action_task.cancel()
        abort_task.cancel()
        # let the action unwind before the lock is released
        await asyncio.gather(action_task, abort_task, return_exceptions=True)

    if action_task in done:
        action_task.result()
    elif abort_task in done:
        raise aborted
    else:
        raise timed_out


async def check_settling_alive(
    transport: Transport, stale_after: float = DEFAULT_STALE_AFTER, refused: RefusalCheck | None = None
) -> None:
    """Raise MoveError if `transport`'s telemetry has stalled, or the error of `refused` if the PLC refused the
    command (see `refusal_check`).

    For polling loops that need their own per-iteration logic beyond a single boolean
    condition (e.g. also detecting a hardware ERROR state) -- call this once per iteration
    alongside the loop's own checks, instead of using `wait_until_settled`.
    """
    _check_alive(transport, stale_after, refused)
