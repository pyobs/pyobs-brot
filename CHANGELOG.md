# Changelog

All notable changes to this project are documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

Entries for releases before this file existed were generated from commit subjects.

## [Unreleased]

## [2.15.0] - 2026-12-31

### Added

- Option `lock_on_local` for telescope, dome and roof (default off). While the cabinet key is on Local or its position is unknown, nothing is sent to the PLC, also no stop, weather or UT1-UTC. On Local the module goes to local mode.

## [2.14.5] - 2026-12-31

### Fixed

- A focus move that fails because the telescope is parking or initializing no longer sets the motion status to `ERROR`. This hid the `PARKING` status, so that a failed autofocus stopped the telescope and thereby aborted its parking in bad weather.

## [2.14.4] - 2026-12-22

### Changed

- Requires pyobs-core 2.54.0 or newer.

## [2.14.3] - 2026-12-22

### Fixed

- Roof, dome and telescope give up `init()` and `park()` after 5 minutes instead of waiting forever. On
  MONET/N an `init()` during a running `park()` left that `park()` hanging, which disabled the bad weather
  handling and kept the roof open in wind.
- Roof and dome: `init()` and `park()` abort each other. The telescope's `park()` aborts a running `init()`,
  and `init()` waits for a running `park()`.
- `init()` on an open roof or dome sends `RoofOpenedEvent`, so that the telescope gets initialized.

## [2.14.2] - 2026-12-22

### Changed

- With the cabinet key on Local (`TELESCOPE.STATUS.LOCAL_MODE`), `park()` of telescope, roof and dome fails at once
  without sending a command, changing the motion status or sending `RoofClosingEvent`.

## [2.14.1] - 2026-12-22

### Fixed

- No more warning about missing temperature sensors right after startup, while the telemetry is still coming in.
  Sensors still missing after 60 s are reported.

## [2.14.0] - 2026-12-21

### Changed

- A command the PLC refuses now fails at once with the PLC's reason, instead of running into the timeout (up to 300 s).
  With the cabinet key on Local, `init()` of telescope, roof and dome raises `InitRefusedError` (doesn't count towards
  the motion-failure escalation), `park()` raises `ParkError` and moves, offsets, focus and derotator raise
  `MoveError`. Track and slew also check during their initial wait. Needs pybrotlib 1.12.0.

## [2.13.0] - 2026-12-21

### Changed

- `BrotAltAzDerotatorTelescope.set_rotation()` waits for the PLC's applied derotator offset and target distance when it
  publishes them (MONETcommon >= 0.41.0), instead of a time computed from `derotator_offset_rate`. Older PLCs keep the
  computed wait. An offset the PLC refuses (out of the derotator's reach during the track) now fails with a clear
  `MoveError`. `DEROTOFF` is the applied offset when published, so the WCS is right during a ramp. Needs pybrotlib
  1.11.0.

## [2.12.0] - 2026-12-21

### Added

- `BrotAltAzDerotatorTelescope`: an alt/az telescope with a derotator, implementing `IRotation`. `set_rotation()`
  sets the PLC's derotator offset on top of the tracked angle and, while tracking, waits for the ramp (new option
  `derotator_offset_rate`, default 0.5 deg/s). Needs pyobs-core with `RotationState.position`.

### Changed

- `DEROTOFF` and `TEL-DERO` are only written by `BrotAltAzDerotatorTelescope`, no longer by every BROT telescope.
  Switch telescopes with a derotator to the new class to keep them.

## [2.11.1] - 2026-12-21

### Fixed

- `set_offsets_radec` returned before the offsets were reached: right after a command the target distance still
  belongs to the old target, so it was already small. It now works like `set_offsets_altaz`: it waits for the HA/DEC
  offsets to show up in the telemetry, for the telescope to stop slewing, and for them to hold for `SETTLE_DELAY`.
  It also announces a timeout of 120 s (before, remote callers fell back to 10 s). Both offset calls now raise a
  `MoveError` if the offsets did not settle within 110 s, instead of waiting until the caller gives up.

## [2.11.0] - 2026-12-21

### Fixed

- `set_focus` and `set_focus_offset` returned before M2 had arrived: right after a command the telemetry still shows
  the old target, so the target distance was already small. They now also wait for the measured position to reach the
  target and stay there for `SETTLE_DELAY`, fail with a `MoveError` (and IFocuser state `ERROR`) if M2 does not arrive
  in time or the telescope is not ready, and announce a timeout computed from the distance and the new `focus_speed`
  parameter (default 0.1 mm/s). Before, remote callers fell back to 10 s.
- The published alt/az offsets kept the value of the previous target, although the PLC clears its offsets on a new one.
  Acquisition added its first correction to that stale value and overshot by it.
- A move now fails after 5 minutes instead of waiting forever if the PLC never leaves its slewing state, and a new
  motion command aborts it. Before, only a restart of the module freed the telescope.
- `move_altaz` did not wait for the telescope to arrive: the motion states were matched as a sequence, so any state
  counted as an error after 5 s and the move returned.

### Added

- FITS card `TEL-DERO`: the absolute derotator angle in degrees (`POSITION.INSTRUMENTAL.DEROT.CURRPOS`). Needs the
  pybrotlib release with `derot_angle` and a PLC that publishes the angle, otherwise it reads 0.0.
- FITS card `DEROTOFF`: the derotator offset in degrees on top of the tracking angle. pyobs-core adds it to `POSANG` and
  the PC matrix. Needs the pybrotlib release with `offset_derot`.

## [2.8.0] - 2026-12-18

### Added

- FITS cards for the pointing model the PLC reports as active (`PMODTYPE`, `PMODID`, `PMODSRC` and one `PM_<TERM>` card
  per term in degrees), so every frame records which model it was taken with. Only written if the PLC publishes the
  model, needs pybrotlib 1.8.0.

## [2.6.1] - 2026-12-07

### Fixed

- `TEL-FOCU` and the `IFocuser` state showed the lagging CURRPOS from the telemetry, often still the previous
  position. They now use the last commanded focus once the axis has settled.
- `set_focus_offset` added the new offset on top of the old one instead of replacing it.

## [2.1.0] - 2026-09-22

- Fix pyrefly: use a real Transport() in test_weather.py, not object()
- Wire up optional weather publishing on BrotBaseTelescope
- Point specs index at pyobs-brot#71, split from #61

## [2.0.4] - 2026-09-14

- Detect stalled telemetry and resend idempotent setpoints in settle loops
- Point specs index at pyBROT's mqtt-reconnect plan for #68

## [2.0.3] - 2026-09-14

- Add CLAUDE.md entry point pointing to specs/ conventions and tooling

## [2.0.2] - 2026-09-03

- Add DOMESHUT/FOCOFF/PNTHAOF/PNTDCOF/TEMP-<sensor> FITS headers (#872)

## [2.0.1] - 2026-09-01

- Maintenance release (dependency and metadata updates only).

## [2.0.0] - 2026-08-26

- Require stable pyobs-core>=2.0.0
- Gate auto-merge on the PR author, not the event actor
- Enable Dependabot auto-merge for patch/minor updates
- Give get_fits_header_before() an explicit sender default
- Convert BrotBaseTelescope to cooperative super().__init__() chain
- Gate init() on good weather in telescope, roof, and dome
- brottelescope: fix inverted convergence-wait in set_offsets_radec
- Add baseline test suite and CI (pytest, pyrefly), grouped Dependabot
- Rename specs/README.md to index.md
- Upgrade uv.lock to clear open Dependabot alerts
- Require pyobs-core>=2.0.0.dev48
- Add specs/README.md pointer to pyobs-core's cross-repo design docs
- Publish an ITemperatures placeholder synchronously in open()
- Require pybrotlib>=1.1.5
- Log when configured temperature sensors go missing from telemetry
- Add dependabot.yml, targeting develop for PRs
- Periodically republish IFocuser state in BrotBaseTelescope
- Stop repeated error-state log spam from roof/telescope status polling
- Raise InitError/ParkError instead of silently returning on hardware error
- Update to pyobs-core 2.0.0.dev10, apply FitsHeaderEntry to get_fits_header_before
- Add Sphinx documentation
- Fix ruff workflow checking the wrong directory
- Write proper README with install and configuration docs
- update pyobs-core to 2.0.0.dev6
- new pyobs-core
- refactor BrotTelescope: improve readability in state publishing logic
- remove DEVELOPMENT.md from pyobs-brot module
- Add Ruff CI workflows for pyobs-qhyccd and pyobs-zaber
- refactor BrotTelescope and BrotDome: standardize state publishing with updated state classes
- refactor BrotTelescope: use `await` for MQTT close, refine status match cases, and add null checks for `_pointing_log`
- fix BrotDome: correct typo in shutter status attribute
- add pyrefly to dev dependencies and upgrade pyobs-core to 2.0.0.dev3
- refactor BrotTelescope: optimize imports, clean up comments, improve status handling, and enhance telemetry updates
- optimize imports in BrotRoof module
- refactor BrotDome to clean up comments, optimize imports, and improve status updates
- add pre-commit configuration with Black and Ruff
- migrate to pyobs-core 2.0, switch to ruff for linting, and update dependencies
- add DEVELOPMENT.md for pyobs 2.0 migration steps

## [1.0.0] - 2026-05-26

- require new brotlib version
- changed underscore parameters for vfs, comm, etc

## [0.2.0] - 2026-05-16

- changes for pyobs 1.42
- renamed Object parameters (comm, observer, ...) to start with an underscore
- ICRS update

## [0.1.20] - 2026-04-14

- new is_ready method

## [0.1.19] - 2026-03-22

- wait for focus

## [0.1.18] - 2026-03-22

- wait for focus

## [0.1.17] - 2026-03-22

- added temperatures
- fixed bug with wrong enum

## [0.1.16] - 2026-03-22

- focus status
- added stop

## [0.1.15] - 2026-03-10

- removed state changes

## [0.1.14] - 2026-03-10

- close mqtt connection

## [0.1.13] - 2026-03-10

- fixed bug

## [0.1.12] - 2026-03-10

- checking movement only in ONLINE state

## [0.1.11] - 2026-03-10

- if to elif

## [0.1.10] - 2026-03-10

- regular updates

## [0.1.9] - 2026-03-10

- changed imports

## [0.1.8] - 2026-03-10

- changed import

## [0.1.7] - 2026-03-10

- upgraded deps, changed import
- added timeout
- changed and to or
- use TARGET_DISTANCE for waiting for set_offsets_altaz

## [0.1.6] - 2026-01-20

- use TARGET_DISTANCE for waiting for set_offsets_altaz

## [0.1.5] - 2026-01-15

- wait for tracking

## [0.1.4] - 2026-01-15

- fixed bug with unknown variable

## [0.1.0] - 2026-01-07

- added BrotRoof
- new BrotRoof

## [0.0.7] - 2025-12-24

- cleaned parent classes
- logging
- fixed bug
- implemented add_pointing_measurement
- only kept add_pointing_measurement in IPointintSeries
- can init to tracking
- wait for tracking in set_offsets_altaz

## [0.0.6] - 2025-11-10

- removed Qt

## [0.0.5] - 2025-11-10

- removed Qt

## [0.0.4] - 2025-11-10

- pypi action

## [0.0.3] - 2025-11-10

- Maintenance release (dependency and metadata updates only).

## [0.0.2] - 2025-11-10

- cleaned up
- to uv
- telescope update
- brotdome update
- wait for dome
- brotdome v1.1
- bug fixes
- update of the telescope control
- dome control module v1.0
- little update
- Create .gitignore
- update test 1
- telemetry
- pointing model
- fixed bug
- hierarchical variable names
- nested variable names
- sleep longer on offset
- added missing base classes
- temps
- fixed focus offset
- focus offset
- alt/az offsets
- sleep a little after setting focus
- focus in fits header
- focus position
- park
- topic
- logging
- slew/track
- MotionStatus
- basic telescope module for fetching telemetry from a BROT telescope
- initial commit
