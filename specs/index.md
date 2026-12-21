# Design/planning docs

`pyobs-brot` keeps its own implementation plans in `specs/plans/`, following the same conventions
as `pyobs-core`'s `specs/` tree. Older design docs, implementation plans, and ADRs that concern
`pyobs-brot` — including ones actually implemented here — live in `pyobs-core`'s `specs/` tree
instead (`specs/design/`, `specs/plans/`, `specs/adrs/`), each tagged with a `Repos:` line naming
every repo it concerns. See `pyobs-core/CLAUDE.md`'s "Cross-repo docs" section.

## Local plans

- `plans/2026-10-15-iag50cm-client-validation.md` — **proposed**. Client validation of
  `BrotRaDecTelescope`/`BrotBaseTelescope` against a live BROT telescope (IAG50cm): offset scaling
  and lifetime, preemption, state mapping, error/power handling, DUT1 and multi-field commands.
  (Repos: pyobs-brot, pyBROT)
- `plans/2026-12-21-command-refusals.md` — **released in 2.14.0, PLC side tested on MONET/N**. Fail at once with the PLC's reason when
  it refuses a command (cabinet key on Local: `InitRefusedError` for init, `ParkError`/`MoveError` otherwise)
  instead of timing out, using pybrotlib's new `Transport.last_refusal`. (Repos: pyobs-brot, pyBROT)

## Relevant from pyobs-core and elsewhere

- `pyobs-core/specs/plans/ejabberd-throughput-benchmarking.md` — XMPP/ejabberd throughput
  benchmarking, including a production incident investigation involving `BrotDome`/
  `BrotRaDecTelescope` on `pyobs-iag50` (disco#info capability fetches silently timing out after a
  few modules restart together) and the `pybrotlib` `MQTTTransport.run()` event-loop-starvation fix
  found along the way.
- `pyobs-core/specs/plans/enforce-state-publishing.md` — the state-publishing convention every
  `Module` follows; `BrotRaDecTelescope`'s `ITemperatures` state had the same gap this doc's
  convention exists to catch (2026-07-27 addendum).
- `pyBROT`'s own `specs/plans/mqtt-reconnect.md` (`BROTLib/pyBROT`, not this repo) — `MQTTTransport`
  auto-reconnect fix closing #68; `pyobs-brot`'s `pybrotlib` floor bumped to `>=1.2.1` and released
  as 2.0.3 to match.
- `pyBROT`'s own `specs/plans/2026-09-22-weather-sources.md` (`BROTLib/pyBROT`, not this repo) —
  pluggable `WeatherSource` (pyobs-weather + local JSON/YAML) and a `WeatherPublisher`, closing
  pyBROT#32; wired up here as `BrotBaseTelescope`'s optional `weather_source`/`weather_url`/
  `weather_path` params (`pyobs_brot/_weather.py`) -- telescope only, not dome/roof, since every
  BROT module opens its own MQTT connection to the same broker and would otherwise publish the
  same reading redundantly. `pybrotlib` floor bumped to `>=1.3.0` to match.
- `pyobs-core/specs/plans/2026-09-14-brot-settle-loop-staleness-and-resend.md` — shared
  `wait_until_settled()` helper for telescope/dome/roof settle loops (staleness detection + setpoint
  resend), closing #61 (`pybrotlib` 1.2.2 / `pyobs-brot` 2.0.4). Root-cause investigation (resend
  confirmed not to explain #61's actual symptom, per the real PLC source) split out to #71.
- `pyobs-core/specs/plans/2026-11-02-init-aborted-error.md` — `InitAbortedError`, raised by
  `BrotRaDecTelescope.init()` when a startup is interrupted on purpose, so it no longer counts towards
  `MotionError` escalation (pyobs-core#1031). Needs `pyobs-core>=2.22.0`.

## Specs in pyobs-core

- `pyobs-core/specs/design/derotator-irotation.md` and `pyobs-core/specs/plans/2026-12-21-derotator-irotation.md`:
  derotators via `IRotation`, `BrotAltAzDerotatorTelescope`. **proposed** (Repos: pyobs-core, pyobs-brot,
  pyobs-gemini)
