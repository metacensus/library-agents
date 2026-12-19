# Terminal Toolset

## Scope

- Persistent shell contexts; one long-lived bash per terminal
- Everything the shell holds persists
- Builds on Command Toolset: process handles (`output`, `send`, `stop`, `processes`) shared
- Out of scope: sandbox lifecycle, isolation

## Ontology

- **Terminal:** one bash owned by the daemon; id; state; occupant
- **Held state:** cwd, env, functions, aliases, variables, options, job table
- **Occupant:** the command currently in the foreground; the terminal is `idle` or `busy`
- **Process:** one command run in a terminal; handle; output buffer; status
- **Snapshot:** `{cwd, initial env}`; owned by the daemon; used by `terminal_reset`
- Disk state: shared across terminals and Command; not terminal state
- Default terminal `main`

## Toolset

Notation: as in Filesystem Toolset. `duration` = seconds. Class `exec`: effect is open-ended.

### Execution

#### terminal_run

```
terminal_run(command: string, terminal?: string, wait?: duration, background?: bool, interactive?: bool, timeout?: duration) -> {process: string, terminal: string, status: running|exited|signaled|lost, exit?: int, signal?: string, reason?: stop|timeout, output: string, cursor: cursor, truncated: bool, cwd: Path, terminal_state: idle|busy}
```

- **What:** run a command in the terminal's shell; wait up to `wait`
- **Class:** exec
- **Underlying:**
  - command written to a temp file and sourced in the bash; shell runs with `set -m`
  - sentinel line carries nonce, exit status, cwd; framed daemon-side
  - foreground command's stdin: `/dev/null`; with `interactive`, a per-command FIFO
  - `background`: own redirects to the process buffer, exit-status file and process group; never the shell's pipe
- **Axes:**
  - `terminal`: omitted = `main`
  - no `cwd` or `env` overrides; change them in the command (`cd`, `export`)
  - `wait`: provisional default, max by config
  - expiry: the command stays in the foreground; terminal becomes `busy`; status line says so
  - `background`: job started as a background job of the shell; returns a handle; terminal stays `idle`; its state effects do not persist
  - `timeout`: hard kill of the command's process group; shell spared
  - busy terminal: `terminal_run` rejected with a typed error naming the occupant; offers `output`, `stop`, or another terminal
  - state commit: effects of foreground commands persist when they finish
  - `exit` or `exec` in a command ends the shell; reported; `terminal_reset` recovers
  - builtin-bound commands (a shell loop of builtins, `read`) cannot be interrupted by group signal; reported; `terminal_reset` recommended
  - ANSI stripped from returned output
- **Angles:**
  - **Context:** output cap; tail-biased; status line in every result
  - **Effect:** open-ended; unknown
  - **Contention:** one foreground slot per terminal; state commit
  - **Legibility:** status, cwd, terminal state on every result; busy rejection names the occupant
  - **Boundary:** shell stdin frames; group signals; daemon-side sentinel parsing

### Terminals

#### terminal_new

```
terminal_new(cwd?: Path, env?: map) -> {terminal: string, cwd: Path}
```

- **What:** open an independent terminal
- **Class:** exec
- **Underlying:** daemon starts a bash with cwd and env applied; snapshot recorded
- **Axes:**
  - defaults: root cwd, base env
  - purpose: parallel work without cwd, env or foreground interference
  - snapshot = `cwd` + initial `env` as given
- **Angles:**
  - **Context:** none
  - **Effect:** additive
  - **Contention:** isolates concurrent foreground work
  - **Legibility:** returned id used on `terminal_run`
  - **Boundary:** one spawn

#### terminal_reset

```
terminal_reset(terminal: string) -> {terminal: string, cwd: Path, stopped: string[]}
```

- **What:** replace a wedged or ended shell, restoring from the snapshot
- **Class:** exec
- **Underlying:** signal the terminal's process groups; kill the shell; start a new bash with the snapshot applied
- **Axes:**
  - restores snapshot cwd and initial env; functions, aliases, variables and later `export`s are lost
  - running processes stopped; ids returned
  - the loss is stated in the result
- **Angles:**
  - **Context:** none
  - **Effect:** destructive to processes and shell-held state
  - **Contention:** concurrent `terminal_run` rejected
  - **Legibility:** reports what was lost
  - **Boundary:** group signals + spawn

#### terminal_close

```
terminal_close(terminal: string) -> {stopped: string[]}
```

- **What:** discard a terminal; stop its processes
- **Class:** exec
- **Underlying:** `stop` on each process; end the shell; drop the snapshot
- **Axes:**
  - `main` cannot be closed
  - closing stops running processes; ids returned
- **Angles:**
  - **Context:** none
  - **Effect:** destructive to processes
  - **Contention:** concurrent `terminal_run` rejected
  - **Legibility:** stopped ids echoed
  - **Boundary:** group signals

### Process handles (from Command Toolset)

- `output`, `processes`: as defined; `owner` = terminal id
- `send`: foreground occupant only; requires `interactive`; a background job has no stdin
- `stop`: signals the process group; the shell is spared; terminal returns to `idle`

## Conventions

- Conventions of Command Toolset apply
- Status line adds `terminal_state`; busy states name the occupant and the continuing calls
- Terminal state is invisible except through commands and the status line cwd
- Stop semantics: `stop` and `timeout` rely on `set -m`; the shell is always spared

## Orchestration

- Idempotency keys on `terminal_run`, `terminal_new`, `terminal_reset`, `terminal_close`
- Shell, buffers and registry live in the sandbox daemon; executor holds ids and cursors
- Snapshot owned by the daemon; survives executor restart; lost with the daemon
- Daemon loss: terminals report `lost`; `terminal_new` replaces; held state gone
- Cursors in the Session under `"terminal"` (`spec/operant/v1/operant.md`), explicit on every `output`
- Long waits heartbeat

## Possible Additions

- Convert-on-expiry via job control (stop, then background)
- PTY-backed shells
- Function and alias capture into the snapshot
- Periodic snapshot refresh (cwd, exported env)
- Per-terminal overrides on `terminal_run`

## Bottom Interface

Command Toolset's `spawn/read/write/signal/info/list`, plus shell operations:

```
shell_open(key: string, cwd: Path, env: map) -> {shell, created: bool}
shell_run(shell, key: string, command_file: Path, stdin: none|pipe) -> {process, created: bool}
shell_info(shell) -> {state: idle|busy|dead, occupant?, cwd, snapshot}
shell_reset(shell) -> {shell, stopped: process[]}
shell_close(shell) -> {stopped: process[]}
```

- All state-changing calls idempotent on `key`
- Daemon owns sentinel framing, nonce, command files, process groups, snapshot
- Shell processes are daemon-spawned bash; handles are the Command Toolset's

## Packaging

- Plain Go interface first
- MCP wrapper over the interface, in-process transport
- Handlers outside the sandbox; daemon inside
- Offered alongside Command Toolset; the agent's tool list carries one or both
