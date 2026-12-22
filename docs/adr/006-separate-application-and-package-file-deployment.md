## ADR 006: Separate application and package file deployment

Status: Draft

### Context

Application entry points and support files have a different deployment role from reusable packages, even when their sources share one directory.

### Decision

Application files are selected by `tool.minny.deploy.files`. Package files come from the synced dependency set and are selected by `tool.minny.deploy.packages`.

A file rule's `source-dir` defaults to the project directory and its include and exclude patterns select source-relative regular files. No file rules exist when `tool.minny.deploy.files` is omitted, and a rule's include and exclude patterns default to empty lists, so no application files are included implicitly. Selected paths retain their source-relative structure beneath the resolved `target-dir`.

Application-file rules exclude the project's entire `.minny` directory from their inputs. For example, with `source-dir = "."` and `include = ["**/*.py"]`, the pattern can select project source files but skips synced packages under `.minny/lib` and previous deployment output under `.minny/build`.

Both kinds of rules contribute their resolved outputs to the same deployment plan. All outputs inside the target base are included in the desired set for reconciliation. [ADR 014](014-exact-project-deploy.md) defines how Minny handles package destinations outside the base and applies the global `no-delete` policy.

A co-located package included with `-e .` does not replace or imply deployment of application files such as `main.py`.

Packages are planned before application-file rules. When multiple planned inputs produce the same final target path, the later input wins without a diagnostic; later file rules can therefore replace package files deliberately. Inputs within one file rule are ordered by final target path and then source-relative path before applying the same rule.

### Target base and destinations

The target base is the directory that Minny reconciles during deployment and the starting point for resolving relative destinations. `deploy` and `run` accept an absolute target-side directory as `--target-base` on the CLI or `target_base` in the `ProjectManager` API. A bare-metal target infers its base from the runtime's application layout when the caller omits it, for example `/` or `/flash`. A directory target selected with `--dir` defaults to `/` in its target namespace, which maps to the selected host directory. SSH Unix MicroPython requires an explicit base.

A relative `target-dir` resolves against the effective target base. Use `.` for the base itself and `lib` for its library subdirectory. Absolute `target-dir` values use the target's filesystem namespace directly. After normalization, application file destinations must be inside or equal to the base. Package destinations can also resolve outside the base through an absolute path or a relative path such as `../lib`.

A file rule with an omitted `target-dir` defaults to `.` and a package rule with an omitted `target-dir` defaults to `auto`.

`target-dir = "auto"` uses the runtime's usual destination for the app when Minny can determine it. For packages, this can be an app-local destination, such as the base itself or its `lib` subdirectory, or a shared path such as `/flash/libs`. If the usual destination is unknown, `auto` uses `.` for files or `lib` for packages, relative to the effective base.

A package-only deploy can use the library directory itself as the target base and set the package rule's `target-dir` to `.`. The caller can use `--no-delete` to install packages while retaining undeclared files in that directory.

### Local MicroPython without an explicit target base

When deploying for a local MicroPython interpreter, `deploy` and `run` use `.minny/build` under the project directory if the caller omits the target base.

For this default, an application-file rule with `target-dir = "."` or `target-dir = "auto"` places its selected files under `.minny/build`. For example, a selected `config.json` at the root of the rule's `source-dir` is deployed to `.minny/build/config.json`. A package rule with `target-dir = "auto"`, including a rule that omits `target-dir`, puts its selected package files under `.minny/build/lib`.

A package rule can still select a shared library directory such as `/opt/micropython/lib`. Minny applies the additive deployment rules in [ADR 014](014-exact-project-deploy.md) to that destination.

### Consequences

One directory can contain an application and a package used by that application without conflating their target paths or deployment rules.

Relative destinations let the same project configuration deploy to boards with different filesystem layouts or to a chosen directory on a Unix host. The interpreter's import paths still determine how it finds deployed libraries. Configuration order is observable when target paths overlap.

### Alternatives considered

#### Deploy the project directory as one undifferentiated file tree

This would reduce configuration for simple layouts, but package modules and application entry points have different destinations and selection rules. It would also make including a co-located package implicitly control unrelated files such as `main.py`. Separate deployment rules keep the two roles independent even when their sources share a repository.
