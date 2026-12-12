# Fase 4 mutation recertification

Objective: run the expensive Fase 4 mutation checks in scheduled CI, while keeping the local development loop fast.
Branch: `fix/fase4-mutation-recertification`. Delivery strategy: `single-pr`. Test runner: Cargo and the repository's Fase 4 mutation gates.

## Specs

S1. “vamos con eso. pero los .sh cuando se necesiten ejecutar me avisas a demas debes de crear el pr en el repo solo para esto y el commit igual en el repo”

## Tasks

- T1 | S1 | inline | complete | The local Fase 4B mutation job is too costly for the available machine; scheduled CI now owns Fase 4B/4C mutation execution.
- T2 | S1 | CI | pending | Investigate and fix only mutation survivors reported by scheduled CI.
- T3 | S1 | inline | in progress | Validate workflow syntax and create one reviewable commit and PR.

## Log

- L1 (2026-12-12): vamos con eso. pero los .sh cuando se necesiten ejecutar me avisas a demas debes de crear el pr en el repo solo para esto y el commit igual en el repo
- L2 (2026-12-12): No current Fase 4 mutation evidence was found under `artifacts/verify`; reproduction starts with `scripts/test_fase4b_mutation.sh`.

- L3 (2026-12-12): `./scripts/test_fase4b_mutation.sh` exited 2 before running tests: `cargo-mutants is required: cargo install cargo-mutants --locked`. Installing it requires an external crates.io download and explicit authorization.
- L4 (2026-12-12): After installing `cargo-mutants`, the Fase 4B base tests passed. Mutation execution exceeded the local `/tmp` quota, then was retried using external scratch space; it remains too slow for a 4 GB RAM/4 vCPU development machine. The user authorized moving this work to CI/CD.
- L5 (2026-12-12): Scheduled CI will execute `scripts/test_fase4b_mutation.sh` and `scripts/test_fase4c_mutation.sh`, alongside the existing Fase 0-3 mutation jobs.
- L6 (2026-12-12): Validation: `python3` loaded `.github/workflows/quality.yml` with PyYAML and `git diff --check` passed. Risk: item 5 — this changes a scheduled CI verification job.
