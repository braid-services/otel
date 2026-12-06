# CLAUDE.md

Guidance for Claude Code (claude.ai/code) working in this repository.

`braid.services/otel`, package `procotel`, records braid.services/proc
activity with OpenTelemetry: a span for every send, call and handled
message, chained across processes and nodes through the messages'
metadata, and metrics keyed by process label.

The code came from floatdrop/grpcproc v0.17.0's otel module, which is
frozen: nothing is fixed there. [`PLAN.md`](PLAN.md) is the plan.
Its decisions are settled; its phases say what comes next and when each is
done. Read it before starting work, and keep it current: an open question
that is settled moves into the decisions table, and a phase's step that
changes is changed there first.

The package: `otel.go` (the package doc, `New` and its options, `Hooks`
and its methods, the span and metric names, `Extract` and `Inject`,
`ReasonClass`, `ErrorType`), `observe.go` (`Observe`, the gauges and link
counters read from a node's snapshots), `carrier.go` (`carrier`, proc's
metadata as OpenTelemetry's carrier, unexported). `otel_test.go` tests it
from outside, with OpenTelemetry's SDK recording to a
`tracetest.SpanRecorder` and a `ManualReader` (`setup`), on proc's
`proctest` clusters; `carrier_internal_test.go` tests the carrier.
`readme_test.go` is the README's program, `Example` its `main`, and
`readme_doc_test.go` checks that the README's copy is the same and prints
what it says. `docs/DESIGN.md`
is why each part is as it is, and `docs/INVARIANTS.md` what the package
promises and the tests that guard each promise; `scripts/` checks that map
and runs mutation testing, whose equivalent mutants are listed in
`testdata/mutation/equivalent.txt`.

## Working rules

- **Target modern Go.** Invoke the `modern-go-guidelines:use-modern-go` skill
  before writing Go here, and follow it: prefer `slices`, `maps`, `cmp`,
  range-over-func, and the rest of what Go 1.27 offers over legacy patterns.
  (If the skill is not listed, install it:
  `/plugin install modern-go-guidelines@goland-claude-marketplace`.)
- **Never reimplement the standard library.** No hand-rolled `max`/`min`,
  `slices.Contains`, `slices.SortFunc`, `maps.Keys`, `cmp.Or`, `errors.Join`,
  `sync.OnceValue`. If a builtin or stdlib function does it, call it.
- **Dependencies are the standard library, braid.services/proc,
  OpenTelemetry's API and protobuf** (D4); for the tests, OpenTelemetry's
  SDK, and gRPC, which proc runs on, for the README's program. An application picks its own SDK and exporters. What procotel
  needs of proc is changed in proc, in github.com/braid-services/proc,
  not worked around here.
- **Names seen from Go say `procotel`**: the package, and error prefixes
  `procotel: `.
- **Comments are short.** State what the code does or which invariant it
  carries, in one line where possible. Do not narrate the change, justify the
  edit, compare with the previous version, or record history: the deep
  rationale belongs in `docs/DESIGN.md` and in commit messages.
- **Review every change before committing it.** Run the gate below, then run
  the `code-review` skill over the diff, uncommitted changes included, and act
  on its findings; re-run it after a large follow-up change. A change is not
  finished, and not committed, until both pass. Only a trivial edit to prose
  or a test may skip the review.
- **Check behaviour claims against the code.** A README, godoc or DESIGN
  sentence about what the package does is a claim a reviewer verifies line by
  line; write it as one.
- **Before 1.0, prefer the cleaner API and the cleaner records.** A minor
  release may break either; the release notes say how to move.
- **Before pushing:** fetch `origin/main` and rebase on it, then run the
  gate.

## Commands

```sh
go test -race -count=1 ./...                         # the suite; always with -race
go test -race -count=1 -run '^TestMetrics$' .        # one test
go vet ./... && golangci-lint run ./...              # lint (config in .golangci.yml)
test -z "$(gofmt -l .)"                              # formatting gate
(c=$(mktemp -d) && trap 'rm -rf "$c"' EXIT && GOCACHE=$c go run github.com/go-gremlins/gremlins/cmd/gremlins@v0.7.0 unleash --exclude-files '/' --timeout-min 60s --threshold-efficacy 100 .)  # mutation: operators flipped, in a throwaway GOCACHE
ALLOW=testdata/mutation/equivalent.txt scripts/mutate.sh . /tmp/mutation  # mutation: statements and branches removed (go-mutesting, see the script)
scripts/invariants.sh                                # every invariant of docs/INVARIANTS.md has a guard
```

The gate, as CI runs it. Run it before committing:

```sh
test -z "$(gofmt -l .)" && go vet ./... && golangci-lint run ./... \
  && scripts/invariants.sh && go test -race -count=1 ./...
```

Then coverage, which must stay at 100%: the check lists the statements no
test runs, and prints nothing when there are none (`go tool cover`'s total
is rounded).

```sh
go test -count=1 -coverprofile=coverage.out -coverpkg=. . >/dev/null \
  && awk 'NR > 1 && $2 > 0 { runs[$1] += $NF } END { for (b in runs) if (runs[b] == 0) print b }' coverage.out
```

To work on procotel and proc together, a `go.work` (ignored by git) in
this directory with `use . ../proc` builds against the proc checkout
beside it.

## Architecture

**The hooks are the instrumentation.** `Hooks` implements proc's `Hooks`:
`OnSend` starts a producer span for a send, a client span for a call,
whose parent is the trace context in the sender's metadata, and injects
it into a copy of that metadata, which is what leaves; its `Done` ends the
span, and for a call records the call's duration, with `error.type` from
`ErrorType` on failure. `OnReceive` starts the span of handling the
message, a consumer span (a server span for a call) whose parent is the
sender's span, and returns metadata carrying it, which proc hands to the
process's own sends while it handles the message: so they become its
children, with no context threaded through handlers. Its `Done` ends the
span when the process calls `Receive` again or exits, with an error status
for an abnormal exit. The other hooks add to counters. `Extract` reads a
message's span from its metadata, for a handler's own spans; `Inject`
writes a ctx's span into the metadata sends made with ctx carry, which
proc merges over what a process inherited.

**Metrics are keyed by label, never by PID.** Every metric attribute is
bounded: the process label, the peer's name, a reason or error class
(`ReasonClass`, `ErrorType`), a message type. Spans carry the PID.

**Gauges are read, not tracked.** `Observe` registers a callback that reads
the node's snapshots (`Node.Processes`, `Node.Info`) at each collection:
processes, mailbox depth and oldest age by label, and per peer and
direction the messages and bytes links carried. A link's counts start at
0 and go when it does, so the callback keeps, per peer and direction, the
link it counted last and its counts then, and adds what each link carried
since, and keeps every peer seen: the counters never go back.

## Invariants that are easy to break

[`docs/INVARIANTS.md`](docs/INVARIANTS.md) lists what the package
promises, a section each (`I01`, `I02`, ...): the code that keeps it, and
the tests that failed when it was broken on purpose. Each such test says
so above its func, `// Guards I07.`, and `scripts/invariants.sh` fails CI
when an invariant has none, or its section's **Guards** item and the
marked tests differ: a new promise comes with its section and a test that
fails without it. The rules most easily broken:

- The hooks never modify the metadata they are given (I06): proc may share
  it, so `inject` writes into a copy.
- No metric carries a PID (I07): an attribute of a metric is bounded, and
  a new one is added to the test's list of bounded keys only if it is.
- The link counters never go back (I10): a link's counts start at 0 and go
  when it does, so `Observe` adds what each link carried since it last saw
  it, and tells a new link by when it came up or by counts that went back.

## Testing strategy

- **The SDK records, the tests read.** `setup` gives `New` a tracer
  provider over a `tracetest.SpanRecorder` and a meter provider over a
  `ManualReader`; `collect` and `intValue`, `floatValue`, `histCount` and
  `counted` read what was recorded, and `bounded` checks that every data
  point's attributes are bounded.
- **`proctest` is the cluster.** Nodes in memory, `Kill` and `Restart`; its
  messages are protobuf's `wrapperspb` types, as proc's test messages are
  internal to it.
- **Deterministic time is `testing/synctest`.** A test that waits for
  processes to run, spans to end or links to settle runs in a bubble and
  calls `synctest.Wait`; one that needs time to pass sleeps inside it. No
  test waits on real time, so there is no nightly stress run: a flake is a
  bug. `TestReadme` alone runs outside a bubble, as an application would:
  real nodes over TCP, waiting on a call's answer and on `Stop`, never on
  time. The bubble's clock stands still, so links that come up in it share
  an instant (`TestLinkCountersNoticeANewLinkAtTheSameInstant`).
- **Coverage is at 100% and CI fails below it.**
- **Mutation testing checks that a test fails when the code changes**, which
  coverage cannot. Weekly (`mutation.yml`), over the package, in proc's two
  passes: gremlins flips arithmetic, comparisons and `++`/`--`;
  `scripts/mutate.sh` runs go-mutesting's mutants that turn a statement into
  a no-op, empty a branch, or weaken a condition (the script's header lists
  them). Each job fails on a mutant that lives unmarked. A survivor gets a
  test that kills it, or its code is deleted, or, when nothing observable
  changes, it is marked equivalent: for gremlins `//nomutant:<type>
  <reason>` on its line, for the script its key and why in
  `testdata/mutation/equivalent.txt`. The tests run without `-race`, so a
  mutant whose only effect is a data race lives and is judged by hand.

## Tooling caveats

- **golangci-lint v2** (CI pins v2.15.0) with `revive`'s `unused-receiver`
  and `unused-parameter` only, and `revive` excluded for `_test.go`.
