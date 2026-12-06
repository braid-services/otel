# Plan: braid.services/otel

The otel module of floatdrop/grpcproc, `github.com/floatdrop/grpcproc/otel`,
moved to its own repository and onto braid.services/proc: OpenTelemetry for
proc's nodes. A span for every send, call and handled message, chained
across processes and nodes through the messages' metadata, and metrics
keyed by process label. Minimal, documented, and checked against a written
list of what it promises, as proc, actor and etcd are. The source is
v0.17.0's `otel/` (de3fcf2), whose code is the module's last tag,
otel/v0.17.0, which differs only in pinning grpcproc v0.17.0 rather than
v0.16.0. It is frozen: no fixes land there.

This file lives at the repository's root until v0.1.0 is tagged, then is
deleted; git keeps it.

## Status

Phases 3 and 4 are done (2026-12-06). Every exported identifier is kept
for a reason `docs/DESIGN.md` gives, or gone (`Carrier`) with a line in
`CHANGES.md`, which also says how to move from v0.17.0; `Inject` is new.
The known list below is fixed or described, and the reviews found more:
`Inject`'s stale `tracestate` and its blank fields, a handler's error
classed by its text, and a reply too large to carry classed `remote`. The
map has fifteen promises, which 84 breaks confirm; coverage is 100%, and
neither mutation pass leaves a survivor. The README's program is
`readme_test.go`, which `TestReadme` runs and compares with the README;
the package doc says how a trace forms and that the global propagator
carries nothing until set; the site's Observability page links the
module, published with the release. Phase 5, the release, is next.

## Decisions

| # | Decision | Consequence |
|---|---|---|
| D1 | Module `braid.services/otel`, package `procotel` at its root, instrumentation scope `braid.services/otel`. The repository is github.com/braid-services/otel, and braid.services serves the import path | An application imports it beside OpenTelemetry's `go.opentelemetry.io/otel`, package `otel`, and the two names do not mix. The site's `src/modules.ts` lists the module, as a prerelease until v0.1.0, and `src/content/strands.ts` no longer does |
| D2 | Hooks and snapshots only: the spans and metrics of proc's `Hooks`, and `Observe`'s gauges read from a node's snapshots. `ObserveLeader`, the gauges of grpcproc/leader's elections, is not imported | braid has no leader module: the roadmap lists leader after otel. Its gauges come with it (After: leader) |
| D3 | Fresh history: one import commit naming floatdrop/grpcproc@v0.17.0 | The rationale in v0.17.0's `otel/README.md`, how a span chain forms with no context threaded through handlers, and why no metric carries a PID, moves into this repository's `docs/DESIGN.md` as it is needed |
| D4 | Dependencies: the standard library, braid.services/proc, OpenTelemetry's API (`go.opentelemetry.io/otel` and its `metric` and `trace` modules) and protobuf, which proc's `Hooks` take; for the tests, OpenTelemetry's SDK, and gRPC, which proc runs on, for the README's program | An application's build compiles OpenTelemetry's API, and the SDK and exporters it chooses. Not braid.services/actor: `ReasonClass` names actor's `max restarts` by its string, as v0.17.0 named cron's and leader's. What procotel needs of proc is changed in proc, not worked around here |
| D5 | Verification as in proc, actor and etcd: coverage at 100%, mutation testing in their two passes, and an invariant map of what the package promises. The tests' clusters are proc's `proctest`, in memory | A test that waits on time waits in a `testing/synctest` bubble, as proc's do; one that cannot gets the nightly stress run, as etcd's tests do |
| D6 | The first tag is v0.1.0, and requires proc v0.1.0 or later | Never tag a version not meant to exist, as the proxy keeps it |
| D7 | Span and metric names say `braid.` where v0.17.0's said `grpcproc.` (`braid.messages.sent`, `braid.label`), and spans `messaging.system=braid`; the spans of a `Down` and an `Exited` name proc's Go types, `process proc.Down`. Settles Q1 | It reads as this project on a dashboard beside other libraries' metrics, where `proc.` would read as the host's processes. Applied at the import, so no release carries `grpcproc.`; `CHANGES.md` lists the renames |

## Open questions

A question goes here with its default until decided and the phase that
settles it, and moves to the decisions once settled.

| # | Question | Default | Settled in |
|---|---|---|---|

None is open: Q1, the names, is D7.

## Phase 0: bootstrap

1. `git init` here, and the public GitHub repository `braid-services/otel`.
2. `go.mod`: `module braid.services/otel`, `go 1.27.1`, no requirements
   until Phase 1 brings code that has them; `doc.go`, the package clause
   and its doc.
3. `LICENSE` (MIT), etcd's `.golangci.yml`, a README that points here.
4. `CLAUDE.md`: the working rules of actor and etcd, and D4's.
5. CI: gofmt, vet, lint and tests.
6. braid.services serves `braid.services/otel` (D1).

Done when: CI runs on the empty module, and
`GOPROXY=direct go list -m braid.services/otel@main` resolves from a
module outside the repository.

## Phase 1: import

One commit, `Import procotel from floatdrop/grpcproc v0.17.0`. `otel.go`,
`observe.go`, `carrier.go` and `otel_test.go` are v0.17.0's with
`grpcproc` renamed `proc`, `grpcprocotel` `procotel`, and the span and
metric names Q1's default, except what D2 removes and what proc's v0.1.0
changed under them, each named in the commit message: `ProcessInfo` is
`Info`, and the reasons proc no longer has (`killed`, `name lost`, `name
conflict`) leave `ReasonClass`. `leader.go` and `leader_test.go` are not
imported. The tests' clusters are proc's `proctest`, and their messages
protobuf's well-known types, as proc's test messages are internal to it.
`CLAUDE.md` gains the layout and the architecture, and `docs/DESIGN.md`
begins, with what the imported comments carried that is rationale.

Done when:
- the gate passes: `test -z "$(gofmt -l .)" && go vet ./... && golangci-lint run ./... && go test -race -count=1 ./...`;
- `go test -list '.*' ./...` lists v0.17.0's eleven tests of `otel_test.go`;
- coverage is measured, and held at 100% from Phase 2.

## Phase 2: the safety net

- `docs/INVARIANTS.md`: what the package promises, a section each, with
  the code that keeps it and the tests that fail when it is broken on
  purpose, and `scripts/invariants.sh` checking every section has a guard.
  Candidates: a send's span is the parent of the span that handles the
  message, across nodes too; what a process sends while handling a
  message is that span's child; a handling span lasts until the next
  `Receive` or the exit, with an error status for an abnormal one; a
  call's span and duration carry `error.type` when it fails; a `Down` and
  an `Exited` are traced; no metric carries a PID, and `ReasonClass` and
  `ErrorType` map onto fixed sets; link traffic counters never go back,
  a broken link's included; `New` with no options reads the global
  providers and propagator once; an instrument that cannot be made fails
  `New` or `Observe`.
- Mutation testing, proc's two passes (gremlins v0.7.0 and
  `scripts/mutate.sh`), with `testdata/mutation/equivalent.txt`, and the
  weekly job.
- The tests wait in a `testing/synctest` bubble (D5): the import's wait
  on real time, 20 to 100ms sleeps for spans to end and metrics to land,
  which a loaded runner can outlast. A test that cannot gets the nightly
  stress run. None is left that cannot, so there is no nightly run.
- Coverage at 100%, and CI fails below it.

Done when: every invariant has a guard, both passes leave no unexplained
survivor, and coverage is 100%.

## Phase 3: audit and shrink

Each exported identifier earns its place: something an application cannot
write in a few lines over proc's `Hooks` and OpenTelemetry's API, or would
get wrong. Each kept one has its reason in `docs/DESIGN.md`, and each
removed one a line in `CHANGES.md` saying how to move.

1. Audit: the names (Q1); `Hooks`, `New` and its three options; `Extract`
   and `Carrier`; `ScopeName` and the `Attr` keys; `ReasonClass` and
   `ErrorType`, exported for an application's own metrics; and `Observe`.
2. Fix what v0.17.0 let through, and what proc v0.1.0 changed beside it,
   each with a test and a section of the map, as the import's review finds
   it. Known already:
   - (fixed) the link counters forgot a peer whose link broke without a
     backoff, as `Node.Info` lists no link for it then, and counted it
     from 0 when it came back;
   - (kept, `docs/DESIGN.md` says why) a handling span ends with an error
     status for any exit but a normal one, a node's `shutdown` included;
   - (fixed) `braid.mailbox.wait` recorded a 0 for every `Down` and
     `Exited`, whose wait proc does not measure, its `Waited` 0;
   - (fixed) `ErrorType` gave `other` for proc's `ErrNodeStopped`;
   - (described) `braid.messages.sent` counts a call whose ctx was done
     before it left, as proc runs `OnSend` first: its description says
     failed ones are counted;
   - (described) `braid.links.up` and `braid.links.down` count sessions,
     as proc's hooks run per session, not links, as their descriptions
     said;
   - (fixed) a call's span said `messaging.operation.type=call`, which
     OpenTelemetry's messaging conventions do not define.
3. `CHANGES.md` for v0.1.0: how to move from
   `github.com/floatdrop/grpcproc/otel` v0.17.0, the release that goes
   with grpcproc v0.17.0, from which proc's notes start, and what was
   fixed.

Done when: every exported identifier is kept for a reason
`docs/DESIGN.md` gives, or gone with a line in `CHANGES.md`, and the gate,
coverage, both mutation passes and the map are as Phase 2 left them.

## Phase 4: documentation

1. The README: what the package does, and a whole program: proc nodes
   whose `Hooks` are procotel's, a trace across them, and the metrics they
   record.
2. The package's doc, which `go doc` and pkg.go.dev show.
3. `docs/DESIGN.md`: how the span chain forms with no context threaded
   through handlers; why the label and not the PID; why link counters add
   up what each link carried.
4. The site's Observability page, which says proc imports no metrics or
   tracing library, links the module.

Done when: the README's program is one the tests run, and each claim of
the README, the package's doc and `docs/DESIGN.md` has been checked
against the code.

## Phase 5: release

`RELEASING.md`, as etcd's. v0.1.0 is tagged when:
- no question is left open;
- every invariant has a guard, both mutation passes are clean, and the
  stress run passes, if there is one;
- what cites this file stands without it, since it is deleted at the tag;
- the site's prerelease note for the module goes.

## After: leader

`ObserveLeader` (D2) comes with braid's leader module, here or in leader:
v0.17.0's `otel/leader.go` and `otel/leader_test.go`, and the "Leader
elections" of its `otel/README.md`, are where it starts.
