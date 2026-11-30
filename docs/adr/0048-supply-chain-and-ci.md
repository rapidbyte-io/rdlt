# ADR 0048: The supply chain and CI

Status: accepted, 2026-10-01.

## Context

ADR 0037 makes the engine and the host the trusted computing base. What builds them is part of
that base: a contributor's change, a dependency's update, a tool's release and a workflow's
action each bring code that runs with a maintainer's access, or decides whether a change merges.

The repository makes four statements about them, each weaker than it reads unless something
holds it:

- `unsafe` code is in one audited place. An audited module inside a crate that holds other code
  leaves that crate's root unable to forbid `unsafe` code; tests, examples, benches and fuzz
  targets forbid nothing without a root that does; and a pattern over `cargo xtask lint`'s own
  reading of the text, skipping directories by name and reading no file brought in with
  `include!`, checks only what it reads.
- Tools and actions are pinned. A tool pinned to a version label and an action to a commit hold
  nothing to bytes, nor the commit to the release named beside it.
- Dependencies are checked against advisories. A check of one of the repository's two lockfiles,
  run only when someone pushes a change, leaves the other lockfile and the days between pushes
  unchecked.
- CI's tokens are read-only, but the nightly report's, which writes issues and runs nothing of
  the repository. In the environment of every build script the lint runs, a token reaches
  whatever it can read.

This record decides what holds each statement, and says where a check ends.

## Decision

- **`unsafe` code is in one crate, held by the compiler and by the lint together.**
  - The audited code is a crate of its own, `rdlt-adopt`: two audited modules, `src/lib.rs` and
    `src/exec.rs`, with their tests, compiled on Unix only; the lint's list of audited files names
    the four and the crate's manifest (ADR 0043). It allows `unsafe` code with
    `#[expect(unsafe_code)]` on each statement and function that needs it, under the
    workspace's `deny`. `inheriting_only` registers the workspace's only `pre_exec` hook, which
    marks every descriptor of a spawned child from 3 up close-on-exec, but those it is given, once
    they are in place: a `close_range` system call with `CLOSE_RANGE_CLOEXEC`, through `libc`, for
    each range between them, on Linux 5.11 and later. Where that call fails, the hook fails the
    spawn (`Marking::AtOnce`, for a sandboxed connector), or marks each descriptor with `fcntl` up
    to the soft limit or 65,536, whichever is less (`Marking::OrOneByOne`, for a trusted one). After
    the fork it makes only plain system calls, `close_range`, `getrlimit` and `fcntl`, which take no
    lock and allocate nothing, as is all that matters there; it reads only what was allocated before
    the fork, and closes nothing. `marks_at_once` asks the kernel once, in the parent, through the
    same call. `rdlt-host` alone may use it; the dependency rule names `rdlt-connector` and
    `rdlt-host` as the only users of the crate.
  - `rdlt_adopt::adopt` is a safe function, so that a crate forbidding `unsafe` code can call
    it. It checks what it can: the descriptor is open, a socket, not a standard stream, not
    close-on-exec, and taken once. Each is asked of the descriptor through `fcntl` and
    `fstat`, never of `/dev/fd`, which on macOS at times answers that a descriptor the process
    holds is not there; `is_open` asks the same of any number, for a connector's own check of
    what it was started with. That nothing else in the process owns the descriptor is its
    caller's to hold (Rulings). `serve` calls it once its arguments name the descriptor, before
    its runtime starts and before it builds the connector's factories. The dependency rule (`cargo xtask deps`)
    lets `rdlt-connector` and `rdlt-host` alone use the crate, and none as a dev-dependency.
  - **What the compiler holds.** Every other target's root file carries
    `#![forbid(unsafe_code)]`: libraries, binaries, examples, integration tests, benches and
    fuzz targets, `rdlt-connector`'s library included. The compiler then refuses `unsafe` code
    in everything it compiles for that target, through modules, `#[path]` and included files,
    and refuses an `allow` or `expect` beneath the forbid. It does not look inside a macro's
    definition, and does not report what a macro of another crate expands to.
  - **What the lint holds.** `cargo xtask lint` reads the tokens of every Rust file under
    `crates/`, `fuzz/` and `xtask/`, the generated protocol file included, and outside the
    audited crate reports:
    - `unsafe` wherever it is a token: in code, in a `macro_rules!` body, in `quote!`, as a raw
      identifier. Strings and comments are not tokens;
    - `include!`, and a `#[path]` that is not a string naming a `.rs` file at or beneath its
      own directory, so that no code is compiled from a file the lint did not read;
    - a target root, as `cargo metadata` lists them for each workspace, whose crate attributes
      do not include the forbid. They are read with `syn`, as the compiler reads them;
    - a manifest git tracks, or would, that is no listed workspace's and no package's of one,
      so a new workspace is listed before its targets go unchecked.
  - In the audited crate the lint reports any file git tracks, or would, beyond the audited
    ones, and any `include!`, `include_str!`, `include_bytes!` or `#[path]` in them.
  - Neither check is enough alone. Without the forbid, the lint is a pattern again. Without the
    lint, a macro's body is unchecked.
  - **Python is reached through PyO3, and Arrow crosses to it through arrow-pyarrow.**
    `rdlt-python`, the `rdlt._native` extension, is a crate like any other: its roots, the
    library's and the build script's, forbid `unsafe` code, and its tokens hold none. PyO3's
    attributes and macros expand to `unsafe` code of PyO3's own, which the compiler does not
    report under the forbid and the lint never reads: PyO3 is the workspace's foreign-function
    surface, and its `unsafe` code is PyO3's, as a dependency's is. Arrow's batches cross the C
    Data Interface through arrow-pyarrow, whose `unsafe` code reads the capsules; the workspace
    calls no `pyo3::ffi` function and reads no capsule's pointer.
  - Workspace-wide `forbid` in `[workspace.lints]` is not used: a package inherits that table
    whole or restates it, so the audited crate would restate every lint, and the fuzzing crate
    has no such table.
  - The lexer, which the comment and style rules use, ends a raw C string where the compiler
    does. The walker skips one path, the fuzzing build's output, not every directory with its
    name.
  - Miri, coverage and mutation testing follow the code to `rdlt-adopt`.
- **Tools are locked to bytes.**
  - `mise.lock` holds, for Linux x64 and macOS arm64, each tool's release archive and its
    checksum. A locked install takes only what the lockfile holds and fails on other bytes.
  - Every tool installs a release archive built for its platform. The `cargo:` backend resolves
    a download at install time and locks nothing, so the tools that used it install their
    projects' archives, and cargo-binstall is gone. `cargo-fuzz` and `cargo-mutants` publish no
    macOS arm64 archive and are Linux-only.
  - `cargo xtask tools`, in `just lint`, fails on a tool `mise.toml` names that the lockfile
    does not hold at that version, and on any platform in the lockfile without a download and
    a digest. Where a release publishes no digest, the checksum is computed from the archive
    and added by hand (CONTRIBUTING.md).
  - pyright is an npm package and has no release archive. mise locks it through npm's own
    lockfile, `.mise/locks/npm-pyright/<version>/aube-lock.yaml`, which names each package with
    its `integrity`, and `mise.lock` holds that file's digest. `cargo xtask tools` holds the file
    to the digest and refuses a package in it without an integrity; node, which runs pyright,
    is locked as any tool.
  - The Python packages the development environment, its lints and its tests use are held by
    `uv.lock`, each with its hashes, and `uv sync --locked` refuses one of other bytes. uv, locked
    as a tool, installs the test matrix's interpreters from the downloads its release names and
    checks each against the checksum that release holds.
  - CI installs with `--locked`, from a mise binary of a fixed version whose SHA-256 the
    workflow states for each runner platform. The tool caches have new keys.
  - Locked mode is not a project setting: mise would apply it to a contributor's own tools. A
    plain `mise install` still verifies the lockfile's checksums.
  - valgrind is one exception, and it is not locked. The `instructions` job installs whatever
    version the runner image's Ubuntu archive holds, with `apt-get`, since mise has no release
    archive of it to lock; the gate refuses one older than 3.22 and prints the version it ran. It
    compares two builds it makes under that one valgrind, so a version change moves both sides
    alike, and it runs on Linux only. The counts come from the engine's own `allocations` bench
    under callgrind, not from gungraun: gungraun counts only the benchmark function's thread
    unless the code calls valgrind's client requests, through a crate built with bindgen and
    libclang, and its runner would be one more locked tool held to the library's version.
  - Kani's frontend is a second exception. Kani's release bundle is locked like any tool and
    holds its driver, compiler and solvers; `cargo-kani`, which installs a bundle, is built from
    crates.io alone. `just kani` does its setup instead: rustup installs the nightly the bundle
    names, as it installs the repository's own toolchains, held to the bundle's `rustc-version`,
    and a link in the bundle's install names that toolchain (ADR 0052).
  - The release's wheels are a third. Linux's are built in pypa's `manylinux_2_28`
    containers, for aarch64 too, which `mise.lock`'s two platforms cannot hold, by
    `PyO3/maturin-action`, held to its commit. It pulls each container by the `latest` tag pypa
    moves, and inside it fetches and runs what no lock holds: rustup by `curl | sh` from
    sh.rustup.rs where the image has none, unchecked, and with it the toolchain
    `rust-toolchain.toml` names; maturin, at the version the workflow reads from `mise.toml`,
    from maturin's GitHub release, unchecked; uv by `curl | sh` and patchelf by
    `uv tool install` where the image lacks them; and `pip install --user cffi`, unpinned. The
    build takes the container's interpreters. macOS's, x86-64's too, are built by the same
    action on the arm64 runner, with interpreters uv installs.
  - The action passes the container every variable whose name begins `ACTIONS_`, `CARGO_`,
    `GITHUB_` or `RUST`, among a few more, and on macOS the build has the action's whole
    environment, so the build, its scripts and what it fetches hold `ACTIONS_RUNTIME_TOKEN`,
    with which they can write the run's artifacts and caches. The release reads no cache, and
    publishes only the files its `files` job checked, by name and number.
  - The sdist needs no container, so the locked maturin builds it, as it builds every wheel the
    pull-request and nightly workflows test; only the release's wheels are built by the action.
  - mise runs on its two locked platforms alone. The release's x86-64 macOS wheels are tried on the
    arm64 runner, on x86-64 interpreters under Rosetta, which the runner image installs; the leg
    fails where Rosetta is missing. The arm64 Linux runner, which `mise.lock` does not cover, takes
    uv's archive by the version and SHA-256 the workflow names, a version `cargo xtask tools` holds
    to the one `mise.toml` names. The checksum is the one uv's release publishes in the archive's
    `.sha256` file, which GitHub's digest of the asset and the archive downloaded when it was set
    agree with; the runner refuses other bytes.
- **AWS-LC is built from its locked source, with the C compiler alone.**
  - aws-lc-rs, rustls's provider (ADR 0018), links AWS-LC, which `aws-lc-sys` compiles from the
    C and assembly its crate ships, with `cc`, against bindings it ships for Linux and macOS. Off
    Windows and off FIPS that needs no CMake, NASM, Go or bindgen. A FIPS build needs CMake and
    Go, and none is made.
  - `.cargo/config.toml` sets `AWS_LC_SYS_USE_SYSTEM=0`, so a system AWS-LC that `OPENSSL_DIR`
    or pkg-config names is never linked in its place, and `AWS_LC_SYS_CMAKE_BUILDER=0`, so a
    build that cannot use `cc` fails rather than turning to CMake. A variable of the same name
    set outside cargo overrides them.
  - cargo-deny checks its licence expression against `deny.toml` as any crate's: ISC,
    Apache-2.0, MIT and BSD-3-Clause terms, and no OpenSSL licence.
- **An action's SHA is checked against its version.** `pinact run --check --verify-comment`
  resolves the version in each pin's comment and fails when the SHA is not that release's commit.
- **Every lockfile is checked for advisories, every day.**
  - `cargo xtask deny` runs cargo-deny with `--locked` for each workspace xtask lists, the
    fuzzing crate's included, in `just lint` and in a job of the nightly workflow.
  - A lockfile behind its manifests fails. For the workspace's own, `just checks` and
    `just deny` first run `cargo metadata --locked`: any other cargo command, running xtask
    included, would bring the lockfile up to date instead of failing.
- **Updates wait.** Renovate proposes a release seven days after it is published: crates,
  tools, actions, and the mise release CI installs, which a custom manager tracks. Lock file
  maintenance is off, because Renovate cannot apply the wait to what cargo resolves, so
  transitive crates are updated by hand.
- **Workflows hold the least they need.**
  - The token can read the repository and nothing else, in every workflow, but in the nightly's
    `report` job and the release's `publish` job. `report` reads nothing of the repository: its
    token may read the run's jobs and write issues, with which the runner image's GitHub CLI,
    unlocked, opens or comments on the issue that tracks red nights, as ADR 0003 says. Nights do
    not overlap: a run waits for the one in flight, in the workflow's concurrency group.
  - The release's `publish` job reads nothing of the repository either: it may mint identity
    tokens, with which it attests the files it publishes and publishes them to PyPI by trusted
    publishing, and write the attestations, and nothing else. It runs on a tag alone, in the
    `pypi` environment, and builds nothing: it takes the files `files` checked, the release's
    nine, named for the tag's version. A pull request that changes the release's workflow, or a
    run by hand, builds, tries and checks those files and publishes none.
  - What the workflow says gates publishing only as far as it is the workflow that runs: a
    tag's run is the tagged commit's, which whoever may push a tag can change. What holds is
    outside the tree. PyPI's trusted publisher accepts only an identity token minted for
    `release.yml` in the `pypi` environment, so no other workflow publishes; the environment
    admits only `v*` tags, and may require a reviewer to approve each run; and a ruleset lets
    only the maintainers create, update or delete `v*` tags, so no one else can move a release's
    tag onto a commit whose `release.yml` they changed.
  - No checkout persists the token. The tool installer and the wheel builder are given none:
    mise installs from the lockfile's URLs, and maturin-action from maturin's release.
  - What `publish` runs is held to commits: `actions/attest-build-provenance`, which calls
    `actions/attest` at a commit of its own, and `pypa/gh-action-pypi-publish`, which runs the
    container image pypa publishes on GitHub's registry under the name of that commit, a tag
    that no digest holds.
  - `just lint` is `just checks`, which builds and runs the workspace's and its dependencies'
    code, and `just pins`. In CI the `lint` job runs the first with no credential. A job of its
    own, `pins`, runs the second and is the only place the token goes, to stay within GitHub's
    rate limit: it installs `just` and `pinact` from the lockfile and builds nothing, so no
    build script, proc macro or program of the workspace runs where the token is.
  - The simulation's shards and the nightly's stress run and rate check take its tests from an
    archive one job of the same run builds, through the artifact actions, held to commits like
    every action. An artifact needs no token beyond the run's own, a download checks its digest,
    and the archive lives a day; a rerun replaces what its earlier attempt uploaded. The shards
    upload each seed's timing lines the same way.
  - Workflows run on `pull_request`, `push`, a schedule and by hand. None references a secret,
    and none runs a fork's code with more than a read-only token.

## Rulings

- **Adopting stays a safe function, and its caller owns the descriptor.** `rdlt_adopt::adopt`
  cannot know that nothing else in the process owns the number it is given, and its checks do
  not prove it: a process that makes a socket, clears its close-on-exec flag and passes its
  number would have it owned twice. That precondition is the caller's, as it is in socket
  activation, where `listenfd` takes a descriptor systemd passed by number through a safe call.
  Only code that owns a socket without close-on-exec can break it: one it made or duplicated
  without the flag, whose flag it cleared, or that it took by number itself. `serve` adopts
  before it builds the connector's factories, so only a binary's own code that runs before it
  calls `serve` could. An `unsafe` `adopt` would put an `unsafe` block in
  every connector binary, where the workspace forbids it, and no owned handle exists for a
  descriptor a parent passed by number. Cost if wrong: such a binary closes a socket its other
  owner still uses, whose next read or write fails or reaches whatever later takes the number.

## Consequences

- A new target needs `#![forbid(unsafe_code)]` in its root, and the lint says so. New `unsafe`
  code means a change to `rdlt-adopt`, where a reviewer expects it, or a second audited crate
  and a new record.
- What neither check sees: `unsafe` code in a dependency, and in what a dependency's macro
  expands to, which are the dependency's and are covered by cargo-deny and review; and a proc
  macro of the workspace that assembles the keyword from text rather than writing it. The
  second needs a deliberate change to `rdlt-connector-macros`, which review covers.
- A source directory added beside `crates/`, `fuzz/` and `xtask/` is not walked until it is
  listed in xtask; its manifest fails the lint until its workspace is.
- The word `unsafe` cannot be an identifier, a macro argument or a macro's fragment outside the
  audited crate, and `include!` cannot be used for code. Data is included with `include_str!`
  and `include_bytes!`.
- Updating a tool is the version, then `mise lock`, and a checksum by hand for a release
  without digests. Renovate's mise manager is documented to update `mise.lock` with the
  version; where it does not, CI fails until the lockfile follows.
- A locked archive is trusted as of the day it was locked: the lock detects a release replaced
  afterwards, not one that was hostile when locked. The wait narrows that.
- Updating mise in CI is a version, which Renovate proposes, and two checksums by hand; CI fails
  until they match.
- Transitive crates go stale unless someone runs `cargo update`. The nightly advisory check says
  when one must be updated.
- The `pins` job's recipe and tools come from the pull request, as the whole workflow does under
  `pull_request`. What bounds it is the token: read-only, for a public repository.
- The repository's ruleset must require the `pins` and `instructions` checks beside `lint`.
- Every clean build, each build directory of cargo-mutants included, compiles AWS-LC's C.
- The nightly advisory job builds xtask, about two minutes.
- Each job logs the installer's warning that it has no token.
- Restricting which actions the repository may run is a repository setting, outside the tree,
  and left to the owner. So are what gates publishing: PyPI's trusted publisher, the `pypi`
  environment with the tags it admits and who approves its runs, and the ruleset on `v*` tags.
  CONTRIBUTING.md lists them, in its steps for a release.
- A release's Linux wheels are built in whatever pypa's containers held under `latest` that day,
  so the same tag built again can differ.
- A test of `rdlt-python` embeds the development environment's interpreter, `.venv`, which
  `just python-env` makes; every job that builds the whole workspace installs Python and uv first.
