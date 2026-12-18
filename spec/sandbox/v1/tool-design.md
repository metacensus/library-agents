# Sandbox Tool Design: Principles and Considerations

## Scope

- Tool surface an agent sees for a sandbox
- Middle layer: tool vocabulary + handlers between agent interface and environment
- Out of scope: provisioning, lifecycle, isolation mechanisms
- Security: footnote for now

## Layers

- Agent-facing surface: names, schemas, results
- Middle layer: handlers, caps, formatting, matching
- Bottom interface: exec primitive; black-box boundary
- Upward influence (secondary): tool list changing with state; state riding on results; world pushing back on calls

## Surface Stances

- Shell-first: general exec centerpiece; typed tools added around it
- Typed-first: read, write, edit, search, list; shell absent or added later
- Hybrid: movement in both directions
- Code-as-action: restricted interpreter, registered host functions; set aside
- No-shell minimum set: read, write, edit, search, list; a typed test runner is a shell in disguise

## When to Type a Tool

- Closed operation: inputs, effects and results predictable → type
- Open operation: effect outside the tool's knowledge → shell
- Type when: intercepting, auditing, reshaping the result, or the command set is closed
- Forwarding strings is a shell with extra steps
- Ladder: read/list/search → write/edit → closed named run operations → shell
- Edit is where typing pays most: exact-match checks, diff, actionable failure
- Closed named run operations (test, build, lint): rare in existing tool surfaces
- Wrapping every toolchain command is a treadmill

## Evaluation Angles

- Context: volume entering the agent's context; boundedness; determinism
- Effect: what changes; reversibility; idempotence
- Contention: overlapping calls; world changing between calls
- Legibility: predictability; error recovery; overlap with other tools
- Boundary: harness visibility; demand on the environment
- Axes: per-tool semantic decisions; each is fixed, a parameter, or config

## Vocabulary Shape

- Names converge; semantics diverge: edit multiplicity, whitespace, failure feedback, staleness, paging defaults
- Group by what the tool operates on; class (read/write) as an attribute, not the organizer
- Class gates visibility: read-only mode exposes only read tools
- Parameters absorb command variants (head/tail/sed → offset/limit)
- One call → one command, varying by call shape; commands that never apply drop out (cat)
- Tool-count pressure: consolidation toward fewer, action-multiplexed tools
- Fluency vs clean ontology: models know terminals; terminal-shaped surface is fluent

## Result Design

- Always bounded; caps enforced by the executor while streaming
- Truncation: final in-band text line naming the continuing call; structured fields mirror it
- No per-line numbering unless line-addressed tools exist, since it costs about 1.7x the tokens on short-line files; coordinates flow search → read
- Echo affected paths; counts instead of lists for bulk
- Deterministic ordering
- Typed, actionable errors; near-match hints; state riding on results

## Execution Tools (run, sessions)

- Command lifetime: finite, unbounded, finite-unknown
- Forced conversion: timeout turns a running command into a handle
- Agent-declared background: flag at call time
- Session state: cwd, env, shell variables, job table
- Process tree and terminal device: separate from shell memory
- Session = handle with lifecycle; foreground occupant idle or busy
- Busy session: reject `run`, explicit `send-input`
- Context carrying: per call, per session, or session defaults with per-call override
- Disk state decoupled from session state
- Two toolsets over a mode flag: stateless Command, live Terminal; agent-facing semantics stay unbranched
- Stateless persists cwd only; shell-held state needs a live shell
- Live shells: signal by process group (`set -m`); background work off the shell's pipe; busy state explicit
- Handle tools (output, send, stop, processes) shared across both
- Specified in: Command Toolset, Terminal Toolset

## Command Construction

- argv-vector exec; paths as arguments after `--`; content through stdin; fixed scripts only
- Handler-side logic where semantics matter (matching, replacement, sorting) over shell flags
- Image assumptions are part of the boundary

## Orchestration Fit

- Handlers run outside the sandbox; one exec primitive crosses the boundary
- Retry semantics per tool: idempotent, fails-on-repeat, typed not-found
- Effect class drives retry policy

## Shared Conventions

- Path model; result envelope; truncation marker; prune set; size ceilings; determinism; error shape
