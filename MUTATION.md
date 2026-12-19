# Mutation testing

Tool: gremlins v0.6.0, configuration `.gremlins.yaml` (workers 1, timeout-coefficient 30, thresholds
efficacy 97 / mutant-coverage 99, plain numbers so the gate is live). Thresholds are never lowered.

## What runs where

| Job | Target | Packages |
|---|---|---|
| `mutation-fast` (every push / PR, blocking, 30 min) | `make mutation-fast` | every class-A domain package, one `gremlins unleash` each: `./internal/domain/order`, `./internal/domain/releaseconfirmation` |
| `mutation` (weekly schedule / dispatch) | `make mutation` | `./internal/domain` as a whole |

The class-A list comes from PBT.md "Model-based coverage". The CI loop and the Makefile's
`MUTATION_FAST_PKGS` hold the same list; change both together. (The header comment in `.gremlins.yaml`
still describes mutation-fast as the order package only; the thresholds there are what both jobs use.)

## Per package, before / after the model-based wave

Measured locally on macOS after `go clean -testcache`, private GOCACHE, `gremlins unleash <pkg>` with the
repo's `.gremlins.yaml`.

| Package | Before (origin/develop) | After (this branch) | Gate 97 / 99 |
|---|---|---|---|
| `internal/domain/order` | 142 mutants: killed 138 / lived 3 / not covered 1; efficacy 97.87%, mutant-coverage 99.30% | killed 138 / lived 3 / not covered 1; 97.87% / 99.30% | pass |
| `internal/domain/releaseconfirmation` | 15 mutants: killed 15 / lived 0 / not covered 0; 100% / 100% | killed 15 / lived 0 / not covered 0; 100% / 100% | pass |

The new model tests did not move the scores: every mutant they can see was already killed by the
wave-1 and example tests; the four survivors below are equivalent. What changed is that
`releaseconfirmation` is now gated on every PR as well.

## Surviving mutants (equivalent, `internal/domain/order`)

| File:line | Mutator | Why it is equivalent |
|---|---|---|
| `path_selection.go:130:26` | CONDITIONALS_BOUNDARY `<` -> `<=` | sits under `a.CycleTimeP95 != b.CycleTimeP95`, so the two values are never equal there |
| `path_selection.go:132:19` | CONDITIONALS_BOUNDARY `<` -> `<=` | the final tie-break on `PathId`: equal ids are the same path, and `Select` returns only the id, so either order gives the same answer |
| `promise.go:75:46` | CONDITIONALS_BOUNDARY `>` -> `>=` | `longest` only takes the larger lead time; on equality both arms keep the same value |
| `promise.go:11:28` | ARITHMETIC_BASE (NOT COVERED) | a `const` declaration (`DefaultLeadTime`); the coverage profile does not instrument constant expressions |

Removing them would need a production rewrite of pure functions (fleet recipe: compare the primary key once
and use `sort.SliceStable`, `max()` for the accumulator). That is out of scope for a test-only change; the
gate holds at 97 / 99 with these four.
