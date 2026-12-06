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
and its methods, the span and metric names, `Extract`, `ReasonClass`,
`ErrorType`), `observe.go` (`Observe`, the gauges and link counters read
from a node's snapshots), `carrier.go` (`Carrier`, proc's metadata as
OpenTelemetry's carrier). `otel_test.go` tests it from outside, with
OpenTelemetry's SDK recording to a `tracetest.SpanRecorder` and a
`ManualReader` (`setup`), on proc's `proctest` clusters. `docs/DESIGN.md`
is why each part is as it is.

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
  SDK. An application picks its own SDK and exporters. What procotel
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
go vet ./... && golangci-lint run ./...              # lint (config in .golangci.yml)
test -z "$(gofmt -l .)"                              # formatting gate
```

The gate, as CI runs it. Run it before committing:

```sh
test -z "$(gofmt -l .)" && go vet ./... && golangci-lint run ./... \
  && go test -race -count=1 ./...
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
for an abnormal exit. The other hooks add to counters.

**Metrics are keyed by label, never by PID.** Every metric attribute is
bounded: the process label, the peer's name, a reason or error class
(`ReasonClass`, `ErrorType`), a message type. Spans carry the PID.

**Gauges are read, not tracked.** `Observe` registers a callback that reads
the node's snapshots (`Node.Processes`, `Node.Info`) at each collection:
processes, mailbox depth and oldest age by label, and per peer and
direction the messages and bytes links carried. A link's counts start at
0 and go when it does, so the callback keeps, per peer and direction, the
link it counted last and its counts then, and adds what each link carried
since: the counters never go back while the peer is known.

## Testing strategy

- **The SDK records, the tests read.** `setup` gives `New` a tracer
  provider over a `tracetest.SpanRecorder` and a meter provider over a
  `ManualReader`; `collect` and `intValue`, `floatValue` and `histCount`
  read what was recorded.
- **`proctest` is the cluster.** Nodes in memory, `Kill` and `Restart`; its
  messages are protobuf's `wrapperspb` types, as proc's test messages are
  internal to it.
- **Coverage is measured**, and held at 100% from Phase 2.

## Tooling caveats

- **golangci-lint v2** (CI pins v2.15.0) with `revive`'s `unused-receiver`
  and `unused-parameter` only, and `revive` excluded for `_test.go`.
