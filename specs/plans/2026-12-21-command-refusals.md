# Plan: fail at once when the PLC refuses a command (cabinet key on Local)

Status: implemented and released in 2.14.0 (2026-12-21), installed on MONET/N. Needs `pybrotlib>=1.12.0`. The PLC
side is tested on MONET/N with the key on Local; the module path (e.g. `init()` -> `InitRefusedError`) is not.

Repos: pyobs-brot, pybrotlib (`BROTLib/pyBROT`, `specs/plans/2026-12-21-command-refusals.md`)

Issues: none for pyobs-brot. Related: [BROTLib/MONETcommon#346](https://github.com/BROTLib/MONETcommon/issues/346)
(publish `TELESCOPE.STATUS.LOCAL_MODE`).

## Problem

With the cabinet key on Local, the MONET PLCs refuse every MQTT motion and reset verb and only log
`MQTT <verb> refused: cabinet switch on Local` on `{site}/Log` (see the pyBROT plan for the PLC side). pyobs-brot
sent the command and polled telemetry that never changed, so a night with the key on Local looked like a series of
timeouts: 120 s `init()`, 180 s telescope `park()`, 300 s roof and dome, 300 s moves, 110 s offsets. Nothing said
"key on Local".

Not in scope: changing what Local allows. Local keeps refusing `dome_close`/`dome_park` too, since people may be
working at the telescope.

## Design

`_settle.py`:

- `refusal_check(transport, verbs, error, local_error=None) -> RefusalCheck`: called right before the command is
  sent, it takes `time.monotonic()` as the start of the window. The returned function raises `local_error` (or
  `error`) for a Local refusal and `error` for any other, with the PLC's reason.
- `wait_until_settled(..., refused=None)` and `check_settling_alive(..., refused=None)` call it on every poll, before
  the stall check.

Where it is used, and what is raised:

| Call | Verbs | Local | Other refusal |
|---|---|---|---|
| telescope `init()` (not when joining a running startup) | `power` | `InitRefusedError` | `InitError` |
| telescope `park()` | `park` | `ParkError` | `ParkError` |
| `_move_radec` / `_move_altaz` | `track` / `slew` | `MoveError` | `MoveError` |
| RA/Dec, Alt/Az offsets (`_settle_offsets`) | `hourangleoffset`+`declinationoffset`, `elevationoffset`+`azimuthoffset` | `MoveError` | `MoveError` |
| focus (`_move_focus`) | `focus` | `MoveError` | `MoveError` |
| derotator (`set_rotation`) | `derotatoroffset` | `MoveError` | `MoveError` |
| roof `init()` / `park()` | `dome_open` / `dome_close` | `InitRefusedError` / `ParkError` | `InitError` / `ParkError` |
| dome `init()` | `dome_open`, then `dome_track` | `InitRefusedError` | `InitError` |
| dome `park()` | `dome_track`, `dome_close`, `dome_park` | `ParkError` | `ParkError` |

- `InitRefusedError` for init on Local: nothing was started and the device is fine, so it must not count towards the
  motion-failure escalation (as for `InitAbortedError`, pyobs-core#1031).
- Park on Local stays a `ParkError`: the telescope or roof really was not parked. This does count towards the
  escalation. Open question below.
- Moves used to sleep 10 s (track) and 5 s (slew) before polling. `_sleep_unless_refused` checks every 0.5 s during
  that wait. It counts steps, not the clock, so tests can replace `asyncio.sleep`.

## Tests

`tests/test_refusals.py` (14): `refusal_check` (Local, other reason, no `local_error`, other verbs, old refusals),
`wait_until_settled`/`check_settling_alive` raise the refusal (also over stalled telemetry), telescope init/park,
track/slew, focus, roof open/close, dome open.

## Open

- [ ] Park on Local: keep `ParkError` (escalates, may alert) or add a "park refused" class to pyobs-core? Decision
  for Tim.
- [x] Release pybrotlib (1.12.0), bump `pybrotlib>=1.12.0` in `pyproject.toml` and `uv.lock`.
- [x] Release pyobs-brot (2.14.0), installed on MONET/N 2026-12-21.
- [ ] With MONETcommon#346: refuse `init()` up front and report `IReady` false with "key on Local".
- [x] PLC refusal on MONET/N with the key on Local (2026-12-21): one `power=1` with pybrotlib 1.12.0, refused with
  `MQTT power refused: cabinet switch on Local`, recorded as a Local refusal after 0.1 s, nothing moved. See the pyBROT
  plan.
- [ ] Module path on MONET/N: telescope `init()` with the key on Local raises `InitRefusedError` within seconds. The
  telescope module was stopped during the test, the roof sent nothing (bad weather, closed).
