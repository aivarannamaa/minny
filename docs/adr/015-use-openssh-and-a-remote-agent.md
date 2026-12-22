## ADR 015: Use OpenSSH and a remote agent for Unix MicroPython

Status: Draft

### Context

Minny needs a connection to Unix MicroPython on a remote host that can carry REPL traffic and interrupt or replace the interpreter. The same SSH session should also expose explicit file operations while the interpreter is running. Users should be able to connect using their existing SSH configuration and credentials.

### Decision

Use the system OpenSSH client for transport and a Python agent for remote file and process operations. The synchronous `minny.ssh.connect()` API returns a reusable session. The caller passes the session and a remote MicroPython executable to `minny.os_target.SshOsTargetManager`. The session owner closes the SSH connection and can use it for sequential managers.

The manager asks the agent to start MicroPython with `-i` and uses the raw REPL over the child's stdin and stdout. It drains native stderr for diagnostics and sends interrupts through the agent. Closing the manager stops the child. Restarting starts a fresh child in the configured working directory, which defaults to the agent's initial directory. The agent handles directory inventories, symlink checks, and recursive deletion. Minny reads and writes target files through the REPL (TODO: make it use Session for this) and uses the in-memory tracking described in [ADR 013](013-track-written-files.md).

The working directory selects where the interpreter starts. For project deployment, the caller supplies an explicit target base as described in [ADR 006](006-separate-application-and-package-file-deployment.md). The target base defines the pruning boundary under [ADR 014](014-exact-project-deploy.md).

### OpenSSH transport and authentication

Start OpenSSH without a PTY so stdout and stdin carry protocol bytes. Keep OpenSSH and agent diagnostics on stderr. OpenSSH passes the bootstrap command to the remote account's shell as a string, so quote its arguments for that shell. Support Windows, macOS, and Linux clients using OpenSSH's configuration, identities, SSH agent, and host-key checks.

Require a trusted destination host key and use batch mode by default. When the caller supplies a credential provider, use `SSH_ASKPASS` with `SSH_ASKPASS_REQUIRE=force` and disable keyboard-interactive authentication for the destination. Forced askpass requires OpenSSH 8.4 or newer. Jump hosts follow their own OpenSSH configuration for batch mode, host-key checking, and authentication methods. The credential reaches the helper over the local socket, and OpenSSH reads it from the helper's stdout pipe. Keep them out of command arguments, environment values, remote protocol messages, and logs.

The askpass helper forwards the original prompt, its OpenSSH hint, and the SSH PID to a per-connection loopback listener. A random token authenticates each request. The listener also checks the PID against the OpenSSH process Minny started for the destination. A nested SSH process can inherit the token and askpass settings, so the PID check keeps jump-host prompts from reaching a provider that might supply a stored destination password. Report a PID mismatch if startup subsequently fails. Dispatch prompts by hint and use the credential provider only for unhinted prompts, which include destination passwords and local key passphrases. Each accepted socket has one second to send a complete request, capped by the remaining startup time. Time spent inside the credential provider is excluded from the startup timeout.

On macOS and Linux, the bundled executable script `_askpass.sh` reads `MINNY_ASKPASS_PYTHON` and uses `exec` to run the sibling `_askpass.py` with `-I`. On Windows, select the bundled x64 or ARM64 GUI launcher. It reads `MINNY_ASKPASS_PYTHON` for the base interpreter's absolute `pythonw.exe` path and `MINNY_ASKPASS_COMMAND_LINE` for the prepared command line. It appends the original prompt argument, supplies the executable path separately to `CreateProcessW`, passes the inherited stdout pipe through to the helper, and returns the helper's exit code. The Python helper performs the same socket exchange on all platforms.

Open `WindowsAskpassLauncher/WindowsAskpassLauncher.slnx` in Visual Studio and build the Release configuration for x64 and ARM64. Copy `x64/Release/WindowsAskpassLauncher.exe` and `ARM64/Release/WindowsAskpassLauncher.exe` from the solution directory to `src/minny/ssh/` as `_askpass-x64.exe` and `_askpass-arm64.exe`, respectively.

### Agent bootstrap and protocol

Start each session with a short `python3 -u -c` loader. The client sends the length and bytes of the agent source. The loader executes the source in memory and the agent reads subsequent requests from the same byte stream. Each session runs the agent bundled with its client and begins with a bounded, versioned handshake.

The agent requires Python 3.9 or newer and defaults to the `python3` found by the SSH remote command. This accommodates hosts where a noninteractive command finds an older system Python than an interactive login finds. The local client requires Python 3.11 or newer. Linux is the intended target and macOS can use the same implementation. The caller chooses the child's executable independently. Pass its argument vector and working directory in the protocol, and pass environment overrides as a map where null removes an inherited variable.

### Processes and files

Allow one active child per session. The agent forwards binary stdin, stdout, and stderr and sends a distinct exit event. EOF closes the child's stdin after pending input is delivered. Interrupt and kill requests signal the process group while the session stays open. When the main child exits, stop remaining members of its process group before completing the run. Closing a session or detecting transport loss also stops the active process group where possible. The current child interface uses pipes. A child PTY remains a possible extension.

Expose explicit file operations through `session.files` using absolute POSIX paths and the SSH account's permissions. File operations can proceed while the child is alive. Send uploads in bounded chunks and publish completed files with a same-directory replacement. Clean up staged files on orderly close or detected transport loss where possible. A dropped connection can leave the outcome of an operation unknown. Report that uncertainty and leave retries to the caller.

Use nonblocking I/O and a selector in the agent. Preserve partial writes in order, use flow control to bound queued input, and pause child reads when the output queue fills. Continue accepting controls while output is queued. Responses retain transport order, so acknowledgements can follow queued output.

The client uses reader and writer threads. Serialize ordinary requests, release the request slot between transfer chunks, and let process controls bypass that slot. Serialize whole file operations separately. Bound incoming stream buffers and drain both process output streams so the shared connection can progress. Session close discards unread output to release blocked readers. A process wait timeout leaves the child alive. A control-request timeout aborts the connection and reports an unknown outcome.

### Alternatives considered

#### Bootstrap through an interactive login shell

Loading interactive startup files could pick up a newer Python on some hosts, but those files might emit output, block, exit early, or behave differently without a terminal. Supporting Python 3.9 makes bootstrap work with a broader set of system interpreters and leaves shell startup policy to the caller.

#### Hand the stream over to the child

A raw stream handoff would simplify a single run, but file requests would have to wait for the child to exit. Restarting on the same connection would also require a boundary around trailing output, descendants holding streams open, and input in flight. Framing lets Minny observe exit and send process controls while the same session carries file requests.
