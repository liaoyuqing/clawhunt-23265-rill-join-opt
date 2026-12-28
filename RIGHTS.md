# Rights and compliance statement

This task package was created for order #23265 (platform item #14252) and is
intended for AI model training, evaluation, adaptation and redistribution.

## Originality and provenance

- The Rill baseline engine, generator, CLI, reference solution, integration
  tests, independent Python oracle, verification scripts, rubric, instruction
  and metadata were written specifically for this task. They are original works
  and are released under the MIT license (see `LICENSE`).
- All input events are synthetic. They are produced by a deterministic splitmix64
  generator from fixed seeds declared in `tests/bench.py`, `tests/run_cases.py`
  and `environment/src/gen.rs`. No production data, customer records, personal
  information, credentials, API keys or third-party datasets are included.
- The model attempt under `attempts/deepseek/` is the output of an independent
  DeepSeek V4.1 Flash run that was given only the task instruction and a copy of
  the baseline crate. It was produced by the model for this task and is released
  together with the task under the MIT license.
- No third-party code from outside these authors is copied into the repository.
  The Rust toolchain, the Debian base userland and the Python interpreter are
  pulled as the official `rust:1.85-bookworm` image at image build time; their
  licenses are listed in `SOURCES.csv` and `THIRD_PARTY_NOTICES.md`.

## Allowed uses

- Use, copy, modify, merge, publish, distribute and sublicense the task,
  baseline, reference solution, tests, rubric and documentation.
- Use the material for AI model training, fine-tuning, evaluation, red-teaming
  and benchmark reporting, including commercial use.
- Adapt the task to other languages, engines or acceptance thresholds with
  attribution to this repository.

## Exclusions

- No warranty is given; see `LICENSE`.
- No real-world production data, personally identifying information or live
  credentials are part of the package, and none may be added by reusing the
  task's generator seeds.
- Upstream toolchains and base image remain under their own licenses; this
  repository does not relicense them.

Date: 2026-12-28
