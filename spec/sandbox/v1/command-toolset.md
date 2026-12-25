# Command Toolset

## Scope

- Open-ended execution; shell string in
- Stateless: each command a fresh process
- Process handles; shared with Terminal Toolset
- Companion to Filesystem Toolset
- Out of scope: persistent shell state (Terminal Toolset), sandbox lifecycle, isolation

## Ontology

- **Process:** one running command; handle; output buffer; status
- **Persisted cwd:** the only state carried between commands; harness data
- Everything else (env, functions, aliases, variables) dies with the command
- **Interactive:** stdin open on the process; opt-in per command
- **TTY:** optional PTY on a process
- Disk state: shared; not command state

## Toolset

Notation: as in Filesystem Toolset. `duration` = seconds. Class `exec`: effect is open-ended.

### Execution

#### run

```
run(command: string, wait?: duration, background?: bool, cwd?: Path, env?: map, interactive?: bool, tty?: bool, timeout?: duration) -> {process: string, status: running|exited|signaled|faulted|lost, exit?: int, signal?: string, reason?: stop|timeout, output: string, cursor: cursor, truncated: bool, cwd: Path}
```

- **What:** run a shell command; wait up to `wait`; if still running, return a handle
- **Class:** exec
- **Underlying:**
  - `bash -c` in its own process group, cwd from the persisted cwd
  - output captured to a daemon buffer
  - wrapper sources the command, then an epilogue records the final cwd; exit status from execd
  - `interactive` or `tty`: stdin held open (pipe or PTY); otherwise `/dev/null`
- **Axes:**
  - `wait`: default 30s; expiry returns a handle; process continues
  - `background`: return the handle immediately; same as `wait=0`
  - `timeout`: hard kill of the process group; separate from `wait`; default and cap 1h
  - `cwd`: start directory for this command only; overrides the persisted cwd
  - `env`: added to the base env for this command only
  - cwd commit: final cwd written back only when the epilogue ran, the command ended `exited` inside `wait`, the cwd is valid UTF-8, and no `cwd` override was given
  - epilogue missing (kill, `exec`, timeout, stdout redirected to a file): persisted cwd unchanged; stated in the status line
  - `env`, functions, aliases, variables: never persisted
  - `tty`: PTY allocated; implies `interactive`; `TERM=dumb` unless `env` sets one
  - concurrency: any number of processes; no foreground slot
  - output: stdout + stderr merged, interleaved; head + tail kept, middle elided with marker
  - exit: code; signal death reported as `signaled` with signal
  - `&` / `nohup` children: not tracked as handles; reaped with the process group on `stop` or `timeout`
- **Angles:**
  - **Context:** output cap; tail-biased; status line in every result
  - **Effect:** open-ended; unknown
  - **Contention:** shared disk only; cwd commit is last-writer-wins
  - **Legibility:** status, cwd, cwd-commit outcome on every result
  - **Boundary:** spawn with cwd, env, stdin mode; group signals; epilogue handled by the wrapper

### Process handles

Shared with Terminal Toolset.

#### output

```
output(process: string, since?: cursor, tail?: int, wait?: duration) -> {output: string, cursor: cursor, status: running|exited|signaled|faulted|lost, exit?: int, signal?: string, truncated: bool}
```

- **What:** read a process's output; optionally block for more or for exit
- **Class:** exec (read-only)
- **Underlying:** daemon buffer read by cursor
- **Axes:**
  - `since`: omitted = after last delivered; explicit cursor = replayable
  - `tail`: last N lines; mutually exclusive with `since`
  - `wait`: returns early on new output or exit
  - buffer: capped per process; dropped prefix marked
- **Angles:**
  - **Context:** incremental; capped
  - **Effect:** none
  - **Contention:** cursor per reader
  - **Legibility:** status and exit in every result
  - **Boundary:** daemon-held buffer; survives executor restart

#### send

```
send(process: string, input?: string, eof?: bool, wait?: duration) -> {output, cursor, status, exit?, signal?, truncated}
```

- **What:** write to a process's stdin; return output after `wait`
- **Class:** exec
- **Underlying:** write to the process's pipe or PTY; `eof` closes stdin
- **Axes:**
  - requires the process started `interactive` or `tty`; else typed error
  - input: raw text; no implicit newline
  - control keys: via `stop` signals, not escape strings
  - target must be `running`; else error naming the status
  - `input` and `eof` combinable: write then close
- **Angles:**
  - **Context:** same as `output`
  - **Effect:** open-ended
  - **Contention:** one writer assumed
  - **Legibility:** typed errors: not interactive, not running
  - **Boundary:** stdin stream

#### stop

```
stop(process: string, signal?: interrupt|term|kill) -> {output: string, status, exit?, signal?, reason?: stop|timeout}
```

- **What:** signal a process group
- **Class:** exec
- **Underlying:** signal to the process group
- **Axes:**
  - default `term`; `interrupt` = SIGINT
  - escalation: `term` to `kill` after 5s; `interrupt` never escalates
  - already ended or `lost`: returns status, not an error
  - `reason`: set once a `stop` or `timeout` signalled the group before the process ended
- **Angles:**
  - **Context:** none
  - **Effect:** destructive to the process; idempotent
  - **Contention:** none
  - **Legibility:** final status and reason returned
  - **Boundary:** group signal

#### processes

```
processes() -> {output: string, processes: Process[]}
Process = {process, command, status, started, owner}
```

- **What:** list handles
- **Class:** exec (read-only)
- **Underlying:** daemon registry
- **Axes:**
  - `owner`: `command` or a terminal id; unbuilt: results carry execd's `Process` until the Terminal toolset
  - ended processes listed until execd forgets them; never `lost`
  - sorted by start time
- **Angles:**
  - **Context:** one line per process; capped
  - **Effect:** none
  - **Contention:** stale on return
  - **Legibility:** recovers lost handles
  - **Boundary:** registry read

## Conventions

- Status line: final text line of every result; one line carries status, exit or signal, reason, elapsed (`ended − started` once ended), cwd, truncation, cwd-commit outcome; names the continuing call, any `since` the oldest elided byte execd still holds
- Output: merged stream; ANSI escapes stripped; 8 KiB head + 24 KiB tail kept with elision marker; caps enforced by the executor
- Handles: opaque ids; never reused
- Holder scoping: `processes` lists only the calling agent's processes; `output`, `send`, `stop` refuse another agent's, typed
- Lease mode: a read lease is cooperative; the tool list does not vary by it
- Cursors: byte positions in a daemon buffer; explicit cursors make reads replayable
- Wait semantics: `wait` limits blocking only; never kills
- Command construction: shell string is the one place strings are interpreted; everything else argv
- Determinism: process lists sorted by start time
- Limits: constants, not config; execd's: concurrent processes, buffer size, retention
- Orphans: tracked by process group; reaped on `stop`, `timeout`, close

## Orchestration

- `run` not idempotent; handler-supplied idempotency key maps retry to the same process
- `send` retries; keyed on its `write`, so input is written once
- `stop` idempotent; `output`, `processes` safe to retry
- Output buffers and registry live in the sandbox daemon; executor holds ids
- State in the Session (`spec/operant/v1/operant.md`): the persisted cwd under `"cwd"`, loaded and saved by `run`; the cursors, by process, under `"command"`, saved by `run`, `output` and `send`, and passed explicitly on every `output` and `send`
- `faulted`: daemon could not observe the process's end or output; reported, not retried
- `lost`: daemon no longer knows the process (restart, sandbox replaced); reported, not retried
- Long waits heartbeat; `wait` bounded below the activity timeout

## Possible Additions

- Env persistence by allow-list capture
- Wait-for-pattern on `output` (readiness probes)
- Output search over a process's buffer
- Terminal resize
- Closed named run operations (test, build, lint)
- Port exposure for servers

## Bottom Interface

Derived; needs a long-lived exec daemon, richer than the Filesystem Toolset's `exec`. Its contract is `proto/execd/v1/execd.proto`:

```
spawn(key: string, holder: string, argv: string[], cwd: Path, env: map, stdin: none|pipe|pty, timeout?: duration, label?: string) -> {process, created: bool}
read(process, cursor, max?, wait?) -> {bytes, cursor, end, dropped: bool, status, exit?, signal?, reason?}
write(process, key?, bytes, eof?: bool)
signal(process, sig)
info(process) -> {process, holder, label, started, end, status, exit?, signal?, reason?, ended?}
list() -> process[]
```

- `spawn` idempotent on `key`: repeat returns the existing process
- `holder`: the lease holder's workflow id on a Command process; none on a Filesystem `exec`
- Process groups; output buffered daemon-side, in memory; nothing durable
- Transport chosen by address: `unix:` until a client sits outside the VM
- The wrapper (command sourcing, epilogue, cwd record) is part of `argv` built by the handler

## Packaging

- Plain Go interface first
- MCP wrapper over the interface, in-process transport
- Handlers outside the sandbox; daemon inside
