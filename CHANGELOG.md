# Changelog

## 0.1.0 — initial portable extraction

- Package the existing queue, planner, lifecycle, Slurm and observer code.
- Separate scientific adapters into an optional companion package.
- Add explicit versioned plugin hooks and external config/state/profile paths.
- Add offline configuration initialization and validation commands.
- Remove scientific sidecar reads and site-specific node inference from core.
- Decouple regression tests from the changing production configuration.

The extraction has offline regression coverage. Live upgrade validation is a
separate deployment step; see docs/migration.md.

## Research plugins consolidated — 2026-11-13

- Bundled the optional cdispatch_example and cdispatch_research packages, fixtures, documentation and tests under plugins/research.
- Install with pip install ./plugins/research from this checkout; core installation and explicit plugin activation remain unchanged.
- Added plugin CI without a second-repository checkout.

## December portable update

- Added `brief`, bounded event tails, targeted queue reads and multi-spec
  forecasts from a single snapshot.
- Added timed CPU backfill, configurable CPU and GPU capacity protection,
  bounded follow-up admissions and explicitly enabled preemption retries.
- Added opt-in Telegram task notifications and lower-latency shared
  interactive admission.
- Preserved the installed plugin and external site configuration interfaces.
