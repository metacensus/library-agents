# Sandbox Tool Design: Principles and Considerations

Evidence tags: (S) survey-backed, (I) inference from the conversation.

## Scope

- Tool surface an agent sees for a sandbox
- Middle layer: tool vocabulary + handlers between agent interface and environment
- Out of scope: provisioning, lifecycle, isolation mechanisms
- Security: footnote for now

## Layers

- Agent-facing surface: names, schemas, results
- Middle layer: handlers, caps, formatting, matching
- Bottom interface: exec primitive; black-box boundary
- Upward influence (secondary): tool list changing with state; state riding on results; world pushing back on calls (S: sparse)

## Surface Stances

- Shell-first: general exec centerpiece; typed tools added around it (S)
- Typed-first: read, write, edit, search, list; shell absent or added later (S)
- Hybrid: movement in both directions (S: Desktop Commander, AIO Sandbox)
- Code-as-action: restricted interpreter, registered host functions; set aside
- No-shell minimum set: read, write, edit, search, list (I); a typed test runner is a shell in disguise (I)

## When to Type a Tool

- Closed operation: inputs, effects and results predictable → type
- Open operation: effect outside the tool's knowledge → shell
- Type when: intercepting, auditing, reshaping the result, or the command set is closed (I)
- Forwarding strings is a shell with extra steps (I)
- Ladder: read/list/search → write/edit → closed named run operations → shell (I)
- Edit is where typing pays most: exact-match checks, diff, actionable failure (S)
- Closed named run operations (test, build, lint): none shipped in the sample (S)
- Wrapping every toolchain command is a treadmill (I)

## Evaluation Angles

- Context: volume entering the agent's context; boundedness; determinism
- Effect: what changes; reversibility; idempotence
- Contention: overlapping calls; world changing between calls
- Legibility: predictability; error recovery; overlap with other tools
- Boundary: harness visibility; demand on the environment
- Axes: per-tool semantic decisions; each is fixed, a parameter, or config

## Vocabulary Shape

- Names converge; semantics diverge (S: edit multiplicity, whitespace, failure feedback, staleness; paging defaults)
- Group by what the tool operates on; class (read/write) as an attribute, not the organizer
- Class gates visibility: read-only mode exposes only read tools (S)
- Parameters absorb command variants (head/tail/sed → offset/limit)
- One call → one command, varying by call shape; commands that never apply drop out (cat)
- Tool-count pressure: consolidation toward fewer, action-multiplexed tools (S: AIO Sandbox, Cloudflare Code Mode)
- Fluency vs clean ontology: models know terminals; terminal-shaped surface is fluent (I)

## Result Design

- Always bounded; caps enforced by the executor while streaming
- Truncation: final in-band text line naming the continuing call; structured fields mirror it (S: converging small tools)
- No per-line numbering unless line-addressed tools exist (S: ~1.7x token overhead on short-line files); coordinates flow search → read (I)
- Echo affected paths; counts instead of lists for bulk
- Deterministic ordering
- Typed, actionable errors; near-match hints; state riding on results

## Execution Tools (run, sessions)

- Command lifetime: finite, unbounded, finite-unknown
- Forced conversion: timeout turns a running command into a handle (S: OpenHands pattern, inferred elsewhere)
- Agent-declared background: flag at call time (S: Crush, inferred)
- Session state: cwd, env, shell variables, job table
- Process tree and terminal device: separate from shell memory
- Session = handle with lifecycle; foreground occupant idle or busy (I)
- Busy session: reject `run`, explicit `send-input` (I)
- Context carrying: per call, per session, or session defaults with per-call override (I)
- Disk state decoupled from session state
- Two toolsets over a mode flag: stateless Command, live Terminal; agent-facing semantics stay unbranched (I)
- Stateless persists cwd only; shell-held state needs a live shell (I)
- Live shells: signal by process group (`set -m`); background work off the shell's pipe; busy state explicit (I)
- Handle tools (output, send, stop, processes) shared across both (I)
- Specified in: Command Toolset, Terminal Toolset

## Command Construction

- argv-vector exec; paths as arguments after `--`; content through stdin; fixed scripts only
- Handler-side logic where semantics matter (matching, replacement, sorting) over shell flags
- Image assumptions are part of the boundary

## Orchestration Fit

- Handlers run outside the sandbox; one exec primitive crosses the boundary
- Retry semantics per tool: idempotent, fails-on-repeat, typed not-found
- Effect class drives retry policy (I)

## Shared Conventions

- Path model; result envelope; truncation marker; prune set; size ceilings; determinism; error shape

## Evidence Status

- Survey: partial coverage (~70 sources); typed vocabularies from READMEs and docs
- No measurements of tool surface or edit format against task success
- Paging defaults across servers are arbitrary and unjustified (S)
