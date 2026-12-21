# CLAUDE.md

Entry points for working in this repo.

## What this is

`pyobs-brot` is a `pyobs` module for telescopes, domes, and roll-off roofs controlled via
[BROTlib](https://pypi.org/project/pybrotlib/) over MQTT (`BrotRaDecTelescope`/`BrotBaseTelescope`,
`BrotDome`, `BrotRoof`).

## Design history and planning

Plans for work in this repo live in its own `specs/plans/`, following `pyobs-core`'s conventions
(see `pyobs-core/CLAUDE.md`'s "Cross-repo docs" section). Docs that also concern `pyobs-core` stay
in `pyobs-core`'s `specs/` tree, tagged with a `Repos:` line, as do older docs about this repo.
`specs/index.md` lists both the local plans and the relevant docs elsewhere.

## Tooling

- Lint: `ruff` (config in `pyproject.toml`)
- Format: `black`
- Type checking: `pyrefly`
- Tests: `pytest` (`asyncio_mode = "strict"`)
