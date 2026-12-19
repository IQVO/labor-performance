# Mutation testing

Tool: gremlins v0.6.0, settings in `.gremlins.yaml` (workers 1, timeout coefficient 30, thresholds efficacy 99 and
mutant coverage 99, plain numbers: gremlins fails when a measured value is `<=` the threshold).

| Job | Command | When |
|---|---|---|
| `mutation-fast` | `make mutation-fast`: one `gremlins unleash` per package of the Makefile's `MUTATION_FAST_PKGS` | every PR and push (blocking) |
| `mutation` | `make mutation` / `gremlins unleash ./internal/domain` | weekly schedule + manual dispatch |

`MUTATION_FAST_PKGS` is every `./internal/domain` package: `idleness`, `performance`, `shared`, `standard`. Before
this change the PR job mutated `./internal/domain/performance` only, so the LaborStandard aggregate (the one class-A
package, see PBT.md "Model-based coverage") was only measured weekly.

## Per package (local, macOS, `go clean -testcache` first, private GOCACHE)

| Package | Before (origin/develop) | After (this branch) |
|---|---|---|
| `./internal/domain/idleness` | 10 killed, 0 lived, 0 not covered: efficacy 100.00%, coverage 100.00% | 10 / 0 / 0: 100.00% / 100.00% |
| `./internal/domain/performance` | 26 / 0 / 0: 100.00% / 100.00% | 26 / 0 / 0: 100.00% / 100.00% |
| `./internal/domain/shared` | 2 / 0 / 0: 100.00% / 100.00% | 2 / 0 / 0: 100.00% / 100.00% |
| `./internal/domain/standard` | 22 / 0 / 0: 100.00% / 100.00% | 22 / 0 / 0: 100.00% / 100.00% |

Every package already met the 99/99 gate, so none was left out of the loop and no threshold changed. Equivalent
mutants: none.

gremlins' operators (conditionals boundary/negation, arithmetic, increment/decrement, invert negatives) cannot
generate statement deletions, swapped fields or a wrong branch target, so the new model tests were also checked
against 15 hand mutations of that kind (all killed; listed in PBT.md).
