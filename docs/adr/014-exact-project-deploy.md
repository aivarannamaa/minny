## ADR 014: Exact project deploy

Status: Draft

### Context

A MicroPython or CircuitPython target can be dedicated to one project or shared by multiple applications. A firmware launcher may keep each app in its own directory and expose shared libraries. A Unix interpreter may share the host filesystem with unrelated programs. Target files can be lost when a device is replaced, its firmware is reinstalled, or its filesystem is corrupted.

Additive deployment can let undeclared files participate in the application environment. For example, an application may appear to have complete dependency declarations only because a manually installed module is already present on the device. Stale modules, package files, application files, or metadata from previous projects can similarly affect imports and runtime behavior.

Wiping the device avoids these leftovers but also removes persistent runtime data and forces every required file to be uploaded again. Minny needs to reconcile the declared application environment while allowing a project to identify undeclared device state which must not be removed.

### Decision

`minny deploy` performs exact deployment. Before changing the device, Minny constructs one complete deployment plan containing the final target paths selected by all application-file rules, synced package rules, compilation transformations, and required Minny metadata. It validates the complete plan before performing any upload or deletion.

Planning also decides whether each desired file is unchanged, needs only a tracking refresh, or must be written. It first uses tracked source path, modification time, and module format to avoid unnecessary compilation; when that evidence is insufficient, it prepares the final bytes and compares their checksum with tracked or actual target content. A write action carries the prepared bytes and the source information observed during planning. Applying the plan writes those bytes and records that exact source information rather than inspecting the source again.

The resolved `target-dir` values of all application-file and package rules define which directory trees Minny reconciles. Resolve `auto` using the target's applicable destination default. Each rule contributes its destination even when it selects zero files, so an empty desired set can clear old outputs. With no rules there are no directories to reconcile. A destination of `/` includes the whole target filesystem.

Reconcile the union of those trees against the combined desired set from all rules. Rules targeting the same directory contribute to one plan. A nested destination is covered by its enclosing destination and receives the same global policies. Pruning applies to undeclared descendants of the selected directories. Preserve the selected directories themselves, and ensure path traversal and deletion stay within the selected trees on targets that support symlinks. File tracking from [ADR 013](013-track-written-files.md) can avoid uploading desired files whose contents are already correct.

The deployment-wide `tool.minny.deploy.no-delete` setting applies to every selected directory. A pattern that matches a directory retains its undeclared descendants, including when the match is an ancestor of a selected destination. Explicitly declared outputs still take precedence and are created or updated. A rule targeting an app directory can reconcile that app's files, while a package rule targeting a shared `/lib` can add or update libraries with `/lib` in `no-delete`. This retains undeclared shared files and still permits overwriting a library at a declared path.

No-delete patterns and other deploy path patterns use one POSIX-style glob model. Matching uses normalized final target paths after destination mapping and transformations such as compiling `.py` to `.mpy`.

When omitted, `no-delete` defaults to `["/sd", "/rom", "/ram", "/boot.py", "/boot.txt", "/flash/boot.py", "/safemode.py", "/safemode.txt", "/repl.py", "/flash/SKIPSD", "/settings.toml", "/webrepl_cfg.py", "/flash/webrepl_cfg.py", "/boot_out.txt", "/.*", "/flash/.*"]`. These patterns conservatively retain conventional secondary, read-only, and temporary filesystem areas; device-specific boot, recovery, credential, and firmware-generated state; and top-level hidden state. Application entry points such as `main.py` and `code.py` are not retained by default. An explicit list replaces this default. `no-delete = []` provides no pruning exemptions, while `no-delete = ["/"]` retains every undeclared target path.

Deletion consent is independent of no-delete configuration. If deletion candidates remain after applying no-delete rules, interactive deployment shows the resolved target directories and deletion candidates and asks for confirmation before any target mutation. The normal prompt points to `-v`, which additionally shows the effective deployment settings and plan counts. Non-interactive deployment requires `--yes` to proceed with deletions. The `--yes` option for `deploy` and `run` bypasses confirmation for the current invocation while retaining the no-delete policy. Dry-run displays the resolved target directories and the plan without prompting.

The `--no-delete` option for `deploy` and `run` is a one-invocation override equivalent in deletion outcome to `no-delete = ["/"]`. Desired files are still deployed. Minny cannot guarantee an exact application environment when all deletion is disabled or when no-delete patterns retain state which can affect the application.

The `--rescan` option for `deploy` and `run` makes planning inspect actual target files and directories instead of trusting locally tracked target state. It can be combined with `--no-delete`: desired files are verified and repaired and directory inventories are refreshed, but undeclared paths are retained.

`deploy --dry-run` constructs, validates, and displays the deployment plan without changing the device or asking for deletion confirmation. It may still sync the local project environment, prepare local outputs, and inspect the target.

Minny reserves the tracking cookie path. Pruning always preserves the cookie and the directories needed to reach it, even with `no-delete = []`. Before changing the target, Minny rejects any deployment rule or output that would overwrite the cookie, use it as a directory, or replace one of its parent directories with a file. Minny manages the cookie at the target's designated location regardless of deployment settings.

### Consequences

- Exact deployment removes stale files within the directories selected by the current rules. A directory dropped from the rules is outside that scope unless a remaining rule selects an ancestor.
- A runtime can still import undeclared modules from shared or otherwise retained paths.
- Persistent runtime data, secrets, configuration, logs, and similar undeclared state inside selected directories require no-delete rules.
- No-delete rules provide deployment exemptions, not backup or durability; valuable target state must also exist elsewhere.
- Unattended deployment which may prune the target requires `--yes`; configuration describes deletion exemptions rather than granting consent.
- Broad no-delete rules can weaken reproducibility, while explicit deployment remains authoritative for every declared output.
- Exact deployment must inspect target directories when their tracked direct-child snapshots are missing and their children require separate treatment. Repeated deployment normally reconstructs deletion candidates from local tracking information.
- Desired paths must be collected across the whole deployment before validation, upload, or pruning.
- Dry-run and the deployment plan provide one explanation of writes, unchanged paths, retained paths, and deletions.
- Additive deployment remains available but does not provide Minny's exact-environment guarantee.

### Alternatives considered

#### Reconcile the whole target by default

Whole-target reconciliation fits dedicated boards and can still be selected with a destination of `/`. Making it implicit would let deployment of one app prune sibling apps, shared libraries, and launcher files.

#### Configure reconciliation directories separately

A separate setting would give projects two lists of target directories to maintain. Deriving scope from deployment destinations keeps that configuration in one place. A global `no-delete` pattern makes a shared destination additive when needed.

#### Track and remove only previously deployed files

Package metadata or deployment tracking could identify files known to belong to an earlier deploy. This would miss an undeclared module which was already on the device when the user started using Minny, allowing device history to hide an incomplete project specification.

#### Make no-delete protect paths from deployment

No-delete could prevent a matching path from being created or updated as well as deleted. This would give one setting two responsibilities and make a broad pruning exemption revoke an explicit deployment rule. A configured deployment output instead remains authoritative; runtime-owned state which must not be overwritten should not also be configured for deployment.

#### Treat no-delete configuration as deletion consent

An explicit empty list or any configured no-delete policy could authorize all remaining deletions without prompting. This couples a lasting ownership policy to consent for a particular plan and makes a selective exemption unexpectedly authorize unrelated deletion. Minny instead requires confirmation whenever the current plan contains deletions, with `--yes` as the explicit one-run bypass.

#### Wipe the device before deployment

A wipe produces a clean target but needlessly removes explicitly retained data and forces every required file to be uploaded again.

#### Disable pruning by default

This is safer when the device is treated as a shared filesystem, but it preserves the stale-file and undeclared-dependency failures exact deploy is meant to prevent. Conservative default exemptions protect common non-application filesystem areas, confirmation protects each destructive plan, and `--no-delete` remains an explicit additive-deployment override.
