<p align="center">
  <img src="assets/brand/banner.svg" alt="Ravelith / nanocode. Keep the thread. Durable agents, native Rust and WebAssembly." width="100%" />
</p>

<h1 align="center">Ravelith</h1>

<p align="center"><strong>The nanocode Rust agent SDK.</strong><br>One runtime for durable agents, from native hosts to WebAssembly.</p>

<p align="center">
  <a href="#quick-start">Quick start</a> ·
  <a href="crates/README.md">Architecture</a> ·
  <a href="https://nanocode.xyz/docs/introduction/getting-started">Docs</a> ·
  <a href="#measurements">Measurements</a> ·
  <a href="docs/brand.md">Brand kit</a>
</p>

Ravelith is the display brand for **nanocode**. Package names, public APIs, repository URLs,
and the `nanocode` / `nc` commands stay unchanged.

Nanocode combines provider-specific harnesses with shared orchestration, durable sessions,
and tools. Run the CLI as a single binary, or compose the reusable Rust crates into a host.

| Keep the model's harness | Keep the session's state | Choose the execution host |
| --- | --- | --- |
| Claude, Codex, Antigravity, and Pi backends | Durable stores, subagents, and explicit recovery | Local tools, virtual workspaces, or remote Hands |

## Quick start

### Run the CLI

Install the binary, then start a session. Rust is not required for the CLI.
Review the installer before execution when host policy requires it.

```sh
curl -fsSL https://nanocode.xyz/install | sh
nc
```

`nc` shadows netcat. To retain netcat, skip the alias and run `nanocode`:

```sh
curl -fsSL https://nanocode.xyz/install | NANOCODE_NC=0 sh
nanocode
```

The Nix package without the alias is `nanocode-no-nc`.

### Embed in Rust

```sh
cargo add --git https://github.com/nanocodexyz/nanocode nanocode
```

Or declare the dependency directly:

```toml
[dependencies]
nanocode = { git = "https://github.com/nanocodexyz/nanocode" }
```

Start with the [crate layout](crates/README.md) for contracts, runtime components,
provider backends, and host adapters. Bindings and deployments live in separate repositories.

<details>
<summary><strong>Watch the terminal workflow</strong></summary>

<img src="assets/nc.gif" alt="Nanocode in a terminal: a workspace question, a Code Mode cell, and its answer." width="100%" />

</details>

## Runtime design

### Model-specific harnesses

Claude, Codex, Antigravity, and Pi keep distinct prompt and tool conventions.
They share orchestration, session storage, and execution infrastructure.
The workspace keeps provider wire clients separate from backend drivers and host integrations.

### Durable sessions

Session stores retain state across turns and restarts.
Native hosts default to the SQLite gate log in the Nanocode home.
SQL-backed storage supports native servers and host-provided WASM stores.

Durability does not guarantee exactly-once external effects.
Dispatched work can have an uncertain outcome. Recovery surfaces that uncertainty rather than silently replaying an external action.
The [format contract](docs/FORMATS.md) describes compatibility and rollout constraints.

### Code Mode

Code Mode exposes tools as asynchronous JavaScript functions.
A cell can compose calls, fan out work, and reduce results before emitting text into model context.
The same runtime supports subagent orchestration and structured output contracts.

Rust embedders can use `ClaudeHarness::direct_tools_with_code_fallback_for(|_| true)`
to offer native Claude tools first. Code Mode remains available for grouped calls, provider tools, and delegation.

### Remote Hands

The brain owns inference, subagents, and durable state.
Hands provide execution on other machines through outbound connections.
Code Mode can target local execution or a remote Hand without moving provider credentials into that Hand.

Use a virtual workspace for supported in-process work.
Native toolchains, browsers, containers, and GPUs require a suitable execution host.
A WASM target does not make native operating-system capabilities portable.

### Native and WASM

The reusable crates target native hosts and `wasm32-unknown-unknown`.
WASM embedders install platform services and supply durable storage when required.
The WASM memory default is **not durable**. Native adapters remain host-specific.

| Layer | Responsibility |
| --- | --- |
| [`core/`](crates/core) | Values, contracts, storage interfaces, and shared primitives |
| [`runtime/`](crates/runtime) | Agents, subagents, durable sessions, Code Mode, and Hands |
| [`backends/`](crates/backends) | Provider wire protocols, prompts, tools, and drivers |
| [`integrations/`](crates/integrations) | Processes, computer use, MCP, databases, and host services |
| [`nanocode/`](crates/nanocode) | Public composition and re-exports |

## Provider access

Nanocode supports subscription authentication, API keys, and supported cloud-provider integrations.
It also supports HTTP `402` through the [Machine Payments Protocol](https://mpp.dev) on [Tempo](https://tempo.xyz).
Payment paths apply policy caps and retain receipts.

Nanocode is an independent client, not an official Anthropic, OpenAI, or Google product.
Subscription access remains subject to each provider's terms and enforcement.
Protocol compatibility does not guarantee acceptance or prevent account restrictions.

Providers can distinguish third-party clients through traffic, request content, and usage patterns.
API keys, supported cloud integrations, and Machine Payments provide alternative access paths.

## CLI operations

The terminal UI reports newer releases.
On macOS and Linux, `nanocode update` replaces the installed binary when the installer placed it in that directory.
Set `NANOCODE_SKIP_VERSION_CHECK` to any value to skip the version check.

`nc default` saves the harness, model, thinking, and tier for new sessions:

```sh
nc default claude opus high fast
```

`nc default` alone displays the settings and their sources. `nc default reset` clears them.
`--model`, `--harness`, `--thinking`, `--tier`, and `NANOCODE_MODEL` override defaults for one run.
In the terminal UI, `/default` saves selected settings and `/default show` displays them.

### Stop execution

On Unix, a single `nanocode exec` run stops its managed commands on `SIGTERM`, `SIGINT`, or `SIGHUP`.
Deliberately detached commands can outlive the run. `SIGKILL` cannot run cleanup.

On Linux, supervisors can run `nanocode` in a dedicated cgroup.
Stopping that cgroup stops the entire local process tree.

### Pair Hands

Start with two terminals on one machine.
In the nanocode session, enter `/hands listen 127.0.0.1:0` to open a listener on an available port.

In the other terminal, substitute the printed URL and token.
`--name` sets the Hand's name, and `-C` sets its starting directory:

```sh
NANOCODE_RUNNER_TOKEN='<printed-token>' nanocode hand '<printed-url>' --name dev -C "$PWD"
```

Use `/hands` to check the connection.
`/hands select dev` routes the session's exec cells to that Hand. `/hands select` returns to local execution.

For a Hand on another machine, use a `wss://` endpoint through a TLS proxy.
To pair a browser tab, start with `nanocode --tab` and open the printed link.

### Resume in Rex

In [Rex](https://www.superlogical.com/rex), nanocode reports `nanocode --resume <session>`
through the [Program Resume Protocol](https://www.superlogical.com/rex/docs/build/program-resume).
Rex reruns it after a server restart when a trust rule permits it.
Add this rule to `~/.config/rex/init.lua`:

```lua
rex.set("resume.trust.nanocode", {
  command = { { "nanocode", "nc" }, "--resume", rex.match.uuid },
  flags = {
    ["-m"] = { "keep", values = 1 }, ["--model"] = { "keep", values = 1 },
    ["--harness"] = { "keep", values = 1 },
    ["-t"] = { "keep", values = 1 }, ["--thinking"] = { "keep", values = 1 },
    ["--tier"] = { "keep", values = 1 },
    ["-C"] = { "keep", values = 1 }, ["--cd"] = { "keep", values = 1 },
    ["--home"] = { "keep", values = 1 },
    ["--notify"] = { "keep", values = 1 },
    ["--direct-tools"] = { "keep", values = 1 },
    ["--no-mouse"] = "keep", ["--no-alt-screen"] = "keep",
    ["--subagents"] = "keep", ["--no-subagents"] = "keep",
  },
  env = { NANOCODE_HOME = "keep" },
})
```

`rex config check` lists the rule.
Rex does not resume sessions with unlisted flags, such as `--runner-connect` or `--gateway-base-url`.

### Wallet safety

On first use, Nanocode creates a local Tempo wallet in `$NANOCODE_HOME/tempo-id/wallet.json`.
The default path is `~/.nanocode/tempo-id/wallet.json`.
Anyone with that file controls the guest account. Keep it private and maintain a backup.
Earlier login credentials and balances stay with their original accounts.

1. Run `/wallet fund` to buy MACH by card. Check the recipient.
   Use `/wallet` to inspect the balance and `/model` to select a `tempo/` model.
   Agents share this wallet. A guest has no monthly cap.
2. Run `/wallet 2fa` to make a new Tempo ID passkey the sole owner of the same address.
   Check the code in the browser. Run the command again to check an interrupted upgrade.
3. After chain confirmation, Nanocode removes the owner key from the file and retains a separate payment key.
   That key lasts one year and permits $100 of MACH every 30 days.
4. At $0 remaining, wait for the reset or run `/wallet limit 150` and approve in [Tempo Wallet](https://wallet.tempo.xyz).
   This replaces the remaining allowance with $150 immediately and at each reset.
5. Changing an allowance does not buy MACH. Channel deposits count toward the allowance when funded.

## Bindings

In Rust, `agent.compact_with("Focus on open decisions").await?` adds instructions to one summary request.
`agent.compact().await?` uses the harness default.
Summary instructions guide compaction. They do not delete retained history.

| Component | Repository |
| --- | --- |
| TypeScript / WebAssembly | [nanocode-ts](https://github.com/nanocodexyz/nanocode-ts) |
| Swift, for macOS and iOS | [nanocode-swift](https://github.com/nanocodexyz/nanocode-swift) |
| C, for a game engine or any other host | [libnanocode](https://github.com/nanocodexyz/libnanocode) |
| Cloudflare Workers + Durable Objects deployment | [durable-cloudflare](https://github.com/nanocodexyz/durable-cloudflare) |
| Vercel Workflow deployment | [durable-vercel](https://github.com/nanocodexyz/durable-vercel) |
| Multi-tenant cloud deployment | [nanocloud](https://github.com/nanocodexyz/nanocloud) |
| Evaluation runner (Terminal Bench 4.1) | [nanoeval](https://github.com/nanocodexyz/nanoeval) |
| Autonomous harness optimization | [nanoevolve](https://github.com/nanocodexyz/nanoevolve) |

[The crate layout](crates/README.md) describes the workspace. Git history records what each change established.

## Measurements

The linked projects publish benchmark configurations, results, and evaluation tooling.
These existing charts are reference material, not a fresh validation of this checkout.
Compare matching task sets, builds, repetitions, and failure accounting before drawing conclusions.

- [Durability benchmarks](https://github.com/nanocodexyz/nanocode-durability-bench)
- [Evaluation results](https://github.com/nanocodexyz/nanocode-eval-results)
- [Evaluation runner](https://github.com/nanocodexyz/nanoeval)
- [Code Mode experiment](https://nanocode.xyz/experiments/code-mode-is-necessary)

<details>
<summary><strong>Existing benchmark charts</strong></summary>

![Terminal Bench 4.1 comparison from the linked evaluation project.](assets/tb41.svg)

![Durability storage and resume comparison from the linked benchmark project.](assets/durability.svg)

![Cloudflare Durable Objects comparison from the linked benchmark project.](assets/do-durability.svg)

![Durable framework comparison from the linked benchmark project.](assets/durable-frameworks.svg)

![Code Mode experiment comparing direct tool output and reduced output.](assets/code-mode.svg)

</details>

<details>
<summary><strong>Execution illustrations</strong></summary>

![Virtual workspace and native-host execution paths.](assets/lazy-sandboxes.svg)

![Brain and remote Hands connection model.](assets/hands-protocol.svg)

![Machine Payments proxy and receipt flow.](assets/mpp-payments.svg)

</details>

## Explore further

- [Project site](https://nanocode.xyz) and [experiments](https://nanocode.xyz/experiments)
- [Cloudflare demo](https://nanocode.xyz/cloudflare) and [Vercel demo](https://nanocode.xyz/vercel)
- [nanorust](https://github.com/nanocodexyz/nanorust): hosted Rust compilation
- [nanoversion](https://github.com/nanocodexyz/nanoversion): server-native version control

## Contributing

Follow [AGENTS.md](AGENTS.md) and the [crate layout](crates/README.md).
Run the scoped check after a change:

```sh
SHIPPY_REMOTE_BUILD=0 scripts/check
```

Use `scripts/check --full` for the release gate.
The [release chain](docs/RELEASE-CHAIN.md) describes downstream compatibility and deployment rules.

## License

[MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE).
The [brand kit](docs/brand.md) includes separately licensed open-source fonts.
