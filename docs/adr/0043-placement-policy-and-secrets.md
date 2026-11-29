# ADR 0043: Placement as policy, a sandbox for local connectors, and secrets

Status: accepted, 2026-10-02.

## Context

ADR 0037 holds a connector to be untrusted code, and says where one may run and what it is
given. A host enforces that only where it closes each of these:

- A provider that ignores a reference's digest, endpoint and path where it does not implement
  them, and a raw wire that spawns a binary without comparing its digest.
- A local connector with its host's own access: looked up on `PATH`, the working directory
  included when `PATH` is unset or holds an empty entry; its binary hashed by path and then
  executed by path; inheriting every descriptor of the host not closed on exec; and its output
  one log event a line, raw and without a bound.
- A configuration as plain JSON that the host keeps and copies, a secret as a literal in it,
  configuration errors that quote the values they refuse, and whatever a connector says, its
  secrets included, reaching errors, logs and reports as it wrote it.

## Decision

- **A reference states requirements, and a provider honours each or refuses.** A
  `ConnectorRef` names an id and may name a version, a path, an endpoint, a digest, an
  `Isolation` (`Process`, `Sandbox`, `Remote`) and the access its pipeline asks for its
  connector in a sandbox (`Access`). `ProviderError::Unsupported`
  (`placement_unsupported`) refuses a requirement the placement does not implement, before
  anything is spawned, dialed or connected, on a raw wire too.
  - In process honours none of them, and its names say what it is: `Registry::trusted`,
    `trusted_source`, `trusted_destination`.
  - Remote honours an endpoint and `Isolation::Remote`. The name a connector's certificate
    must carry is the endpoint's host: a reference has no second name for it.
  - Local honours a path, a digest where the platform executes an open file, access, and
    `Isolation::Process`; `Isolation::Sandbox` only when it was built with a sandbox. A
    trusted binary has the host's access, so the access it asks for it already has.
  - A stream a function opens honours none.
  - **Placement follows the reference.** A `Registry` places a registered id in process, a
    reference with an endpoint remotely (`Registry::remote`), and any other as a local binary
    (`Registry::local`). A placement the registry was not given is refused
    (`ProviderError::Refused`, `placement_refused`), never made another way.
  - Every `ProviderError` has a stable `code()`.
- **A local connector runs in a sandbox, or its operator says its binaries are trusted.**
  `Local::sandboxed(sandbox)` and `Local::trusting_binaries()` are the only constructors.
  - `Sandbox` is a trait: given the descriptor the program is open at, its arguments, its
    whole environment, the descriptor of its socket, each path it is granted as a descriptor
    open at a number and the path it is to be found at (`Bind`, the reads first), and the
    network or not, it answers the command to run, the descriptors that command is given,
    and how the connector is asked to stop; and it lists the files that decide how it
    confines (`Sandbox::programs`, the launcher). It puts no value of the environment where
    another user may read it, as a command line.
  - **Access belongs to a pipeline, within roots its operator names.** A provider gives only
    paths every connector it spawns may read, as system directories are
    (`Local::always_readable`). What one connector may write, read beyond those, or reach on
    the network is asked for on the reference that places it (`ConnectorRef::write`, `read`,
    `network`). A pipeline's author may write that reference, so a path is given only
    within a root the operator names on the provider (`Local::readable`, `writable`): a read within a read or a write root, a write within a write root, or
    the placement is refused (`grant_outside`). By default no root is named, and nothing is
    granted. A reference asks for 64 paths at most, read and written together, counted before
    any is opened (`grant_too_many`): each holds a descriptor of the host while its placement
    lives, and its author may be a tenant. A path asked for twice is granted once, and one asked
    to be both read and written is granted to be written.
  - **A root that may be written holds nothing that decides what the host runs or keeps.** It
    may neither hold nor lie within a connector directory, the directory of the host's
    executable, a directory the host keeps its own files in (`Local::guarded_dir`: its state,
    secrets it reads itself), or a directory a secret resolver
    reads from (`SecretResolver::directories`); and it may not hold a binary a placement runs,
    the directory that binary is in, a script's interpreter, or the sandbox's launcher, nor
    lie on the file system of a binary, interpreter or launcher with a second name
    (`grant_root_guarded`). Nor may it hold a file the host keeps that decides how it runs, or
    the directory that file is named in (`Local::guarded_file`), though it may lie beside it.
    The facade names its host file, where it was read from one (`HostFile::from_path`), and
    the three files of its TLS (`Host::remote`), and an embedder names its own directories
    (`Host::guarded_dir`). A directory not there yet is guarded by the nearest one above it
    that is. `Local` has no step at which it is built, and a binary placed by path is known
    only at its placement, so the roots are checked at every placement, before anything is
    spawned.
  - **What is checked is what is bound.** Each root and each path granted is opened once, its
    links followed then (on Linux as a location alone, `O_PATH`), and known from then on by
    the device and inode of what was opened and of every directory above it. Every check
    compares those, so no name is resolved twice and a link to the same file is the same
    grant. The placement keeps the descriptors, and bubblewrap binds them
    (`--bind-fd`, `--ro-bind-fd`) at the path the grant names, at every spawn of the
    placement: a link retargeted after the check, by a connector that may write where it
    lies, changes nothing. Where a path is bound is a name all the same, which bubblewrap
    resolves at each spawn a name at a time through what it bound before, following links and
    then `..`: so no path a placement binds, the provider's reads and a directory connector's
    tree among them, may be reached through another it binds (`grant_nested`). No step of the
    walk to it, each name in turn with `..` taking the name before it, may lie strictly beneath
    another path the placement binds. Whoever may write that path could otherwise lead the rest
    of the walk to another place in the sandbox, over code the connector loads; paths are
    granted side by side. A `..` itself is allowed: a path written `/data/s/sub/../out`, or an
    operator's path, binds where its walk stays clear of every other. Nor may the walk go on
    through a name the sandbox makes as a link (`Sandbox::links`), as bubblewrap makes `/lib`
    where the host's `/usr` is merged: the link is followed where the walk does not see it, so
    the placement is refused (`grant_linked`), naming the same path spelled through the link's
    target, `/usr/lib/...`, to ask for instead.
  - **What placements hold is one registry for the process**, whichever provider placed them.
    A placement holds its grants, the provider's reads among them, and the programs it runs,
    the sandbox's launcher among them, from its placement until it is dropped and its last
    connector reaped, not only until a handle drops. A grant that overlaps, contains or lies
    within a path another placement holds is refused (`grant_overlap`), unless both
    references state their grants are shared (`share_access`); so is a write grant over a path
    the provider lets every connector read. What only connectors told to stop still hold, their
    placement dropped, is waited for instead, within the connect deadline, as they release it
    once reaped: a pipeline dropped and placed again at once meets its own connector ending.
    A write grant over a program another placement runs is refused (`grant_covers`), and so is
    a placement whose program lies where a held grant may write (`program_exposed`), whichever
    came first, shared or not. A program with more than one name, a hard link, counts as
    lying within every path on its file system, since a directory grant does not list what it
    holds and a second name may lie anywhere there. A count of one, read from the descriptor
    opened, proves there is no other. Another user cannot add a name later where the kernel
    protects hard links (Linux's `fs.protected_hardlinks`, on by default), since the program
    is no other user's to write. A sandboxed connector cannot add one either: its program and
    each grant are mounts of their own, and a link does not cross mounts. Each sandbox has a
    private scratch directory of its own, in memory, at a path only `TMPDIR` names; `/tmp` is an
    empty read-only directory, so a path written by accident, one a document names without a
    grant, fails rather than report a commit into storage that goes with the process. Its
    `/dev/shm` is the only other place written, in memory as the scratch is and its own: POSIX
    semaphores and shared memory are made there, as Python's `multiprocessing` makes its locks
    and queues, and what is written there goes with the sandbox, as shared memory does. Each
    is a tmpfs of the kernel's default size, half the machine's memory, which the operator's
    control groups or container bound as they bound the connector's own memory.
  - `Bubblewrap` is the sandbox rdlt ships, for Linux. The connector sees the host's system
    directories read only, a `/proc` of its own, which is a kernel interface and no storage, a
    `/tmp` and a `/dev` of its own, read only but for the device nodes and a private
    `/dev/shm`, the scratch directory `TMPDIR` names, and what it was granted;
    no home directory, no network unless granted, its own user, process, IPC, host-name and
    control-group namespaces and no further user namespace (`--disable-userns`, bubblewrap
    0.8 or later on a kernel with per-namespace limits); the environment the host states and
    the `PWD` the launcher sets; a session of its own; and it ends with its host. Every
    argument, the environment among them, reaches the launcher through a file only the host
    holds (`--args`), so none is on a command line. The launcher is found at an absolute path,
    `/usr/bin/bwrap` or one configured, never by name; it must be no other user's to change,
    as a connector's binary must (`sandbox_launcher_shared`), and is executed from a file it is
    opened as. Whether it makes a sandbox is tried by confining the launcher itself, whenever a
    sandbox is asked for: each try opens it again, until one makes a sandbox, and that open file
    is then kept and not tried again. A launcher that is not there (`sandbox_missing`) or makes
    none, as where unprivileged user namespaces are off (`sandbox_unavailable`), refuses the
    placement, and so does a step of opening or running it that the operating system refuses
    (`sandbox_failed`, the system's error kept as its cause), as a host out of descriptors
    meets; the next placement or spawn tries it again.
  - The network grant shares the host's network namespace: every interface and route, the
    host's loopback services and the abstract Unix sockets of that namespace. It gives the
    connector, read only, the host's files that resolve names and its stores of trusted
    certificate authorities, without which a granted connector could reach an address but not
    resolve a name or verify a TLS server. A change the host makes in place shows, and so does
    one within a bound directory, such as a certificate added to `/etc/ssl/certs`; a file bound
    itself, such as `/etc/resolv.conf`, that the host replaces with another keeps the copy the
    connector started with. Bubblewrap can
    give a connector its own namespace with no route at all, or the host's; a namespace with
    only external routes needs a user-mode network stack and is not offered.
  - Outside Linux there is no sandbox (`sandbox_unsupported`): untrusted connectors run
    remotely there, and only binaries stated to be trusted run locally.
  - Bubblewrap ends at `SIGTERM` and its sandbox with it, so a sandboxed connector is asked
    to stop by the end of its input alone and killed, after its grace, through the launcher:
    the process namespace ends with its first process, which ends with the launcher. What a
    connector started is therefore killed with it even where it left its process group.
  - The thread that owns a connector's process group spawns the connector, so a
    parent-death signal, the launcher's or the connector's own, follows the thread that lives
    as long as the group and no other.
- **A binary is found only where its operator said, opened once, and known by that open
  file.**
  - A connector named without a path is looked up in the connector directories alone, each an
    absolute path, by name, following no link. `PATH` and the working directory are never
    searched.
  - The file must be a regular, executable file that belongs to the host's user or the
    superuser and that no other user may write (`binary_shared`). So must every directory a
    name is looked up in on the way to it or to a connector directory, the path resolved as
    the kernel resolves it: each directory it passes through as reached, and each a link on
    the way is read from. A directory others may write passes only where it is sticky, as
    `/tmp` is, and the entry in it, a link included, is the user's or the superuser's.
  - A connector may be a directory. Where `rdlt-connector-<name>` in a connector directory, or
    the path a reference names, is a directory, its `bin/rdlt-connector` is the binary, reached
    through no link, the directory and `bin` held to the rule a binary's directories are. The
    tree is known by where it lies, every link resolved, and a sandbox binds the directory
    opened and checked, by its descriptor, read only there, whatever its path names by then, so
    the launcher finds what was installed beside it at the path an install wrote, an
    environment's interpreter among them. Whether its connector is sandboxed or trusted, no root
    that may be written may hold the tree or lie within it, and while it runs the tree is held
    as a read, so no grant held now may write it. The digest is the launcher's, its first line
    naming its interpreter, so it pins the launcher alone: two installs at one path have one
    launcher and one digest. The interpreter is held by its path, as any script's is, and the
    tree's other files by its operator's permissions, as a native binary's shared libraries are.
    An interpreter the tree's links lead out of it to, as a virtual environment's base
    installation, must lie where the sandbox shows the system's directories.
  - The open file is what is hashed, at placement and before every spawn, and what is
    executed: through `/proc/self/fd`, or handed to the sandbox, which binds it. A file that
    takes the binary's name later is never run; one whose bytes change is refused; and one
    given a second name since it was placed, or whose interpreter or launcher was, is refused
    (`program_exposed`), since its placement was held as having none. The binary and the
    launcher are checked by the file that runs, the interpreter by its path. A launcher whose
    one name was moved elsewhere is not seen; moving it needs write access to its directory,
    which `guarding` refuses to every root that may be written. A sandboxed connector whose
    binary was renamed over or removed is refused (`binary_replaced`) rather than
    spawned again: bubblewrap binds a program by a name, which the file placed no longer has,
    and copying the binary into every sandbox would cost its size in memory for each. A trusted
    binary is spawned again from the file placed.
  - A script's interpreter opens the script by the name it was executed by, so a trusted
    script is also given at descriptor 4, which its interpreter holds.
  - macOS cannot execute an open file without `unsafe` code: there a digest is refused as
    unsupported, none is reported, and a trusted binary is executed by its path.
- **A connector is given its standard streams and its socket, exactly.** Another thread may
  open a descriptor without close-on-exec at any moment, so no look at the host's
  descriptors before the `fork` can be exact. The child, after the descriptors it is given
  are in place, marks every other descriptor from 3 up close-on-exec, below the highest it
  is given as well as above: `close_range` with `CLOSE_RANGE_CLOEXEC`, Linux 5.11 and later,
  once for each range between the descriptors given. A sandboxed connector is spawned only
  where that call works, and is refused otherwise (`sandbox_descriptors`): the host asks the
  kernel once, and the child fails the spawn should the call fail there. A trusted connector,
  on an older kernel and on macOS, has each descriptor marked in turn up to the process's
  soft limit or 65,536, whichever is less: a measure of hygiene, which misses a descriptor numbered
  above that, for a binary trusted as the host is. This hook, `rdlt_adopt::inheriting_only`,
  is the workspace's only `pre_exec` hook, audited in `rdlt-adopt` (ADR 0048). It marks and
  closes nothing, so a program executed through `/proc/self/fd` is open still when `exec`
  opens it, and the host's own descriptors are untouched.
- **A connector's output is bounded.** Each stream is read at a megabyte a second after a
  burst of four, so a connector that floods waits to write; a line is cut at a kilobyte; the
  log is given 32 lines a second after a burst of 256, as a field of an event the host words,
  and the lines beyond are counted and said twice: once as they start being dropped, once
  with their count as the stream ends. Lines of nothing are no events.
- **Connector text is shown and bounded where the host receives it.** One function,
  `rdlt_connector::text::shown`, escapes every character a terminal obeys or a reader cannot
  see, makes a run of spaces one, and cuts at a limit with a mark; showing twice changes
  nothing. It is applied to an error's message and causes as the wire delivers them, once the
  end that receives them has scrubbed them of what it sent the connector, and to its code,
  kept whole or withheld as `invalid_code`; to last words, to output lines, to an engine
  report's texts, and to every reason of a certification report, whose plain form, `Display`
  and JSON are the same text.
- **A configuration is secret material, and its secrets are references.**
  - `Secret<T>` is not `Clone` (`duplicate` copies on purpose), is wiped when dropped, and
    compares text and bytes in constant time. A configuration error names the field, the
    fault and the kind of value found, and never reads serde's message, which quotes values.
  - The host holds a configuration as `Config`: zeroized text with no `Debug` that shows it.
  - A text value may hold `${env:NAME}`, `${file:/absolute/path}` and `${secret:name}`;
    `$${` is a literal `${`. A `SecretResolver` resolves them when the configuration is sent:
    after the handshake showed the connector to be the one the reference names, and again at
    each respawn or redial, within the connect deadline. A resolver that has not answered by
    then fails the start with a transient `deadline_exceeded` error, which a later attempt may
    mend; at a respawn or redial, so does one that answers it failed (`SecretFault::Failed`),
    or a file that could not be read (`SecretFault::Io`), as a transient `secret_unresolved`,
    while a secret missing, refused or unfit is the configuration's to mend and fails the
    start as a configuration error. The document under resolution is wiped however its
    resolution ends, and its texts are read where they lie, not copied.
  - **A configuration's author is not trusted with the host's secrets.** Whoever writes a
    pipeline's configuration may not be the operator, as in a service whose tenants write
    their pipelines, and a reference sends what it names to a connector the author may
    control. `Secrets::new()` therefore resolves nothing. The operator gives each resolver,
    scoped: `Secrets::allow_env` the variables listed, or `allow_env_prefix` those under a
    non-empty prefix; `allow_files` the private directories listed, beneath which a
    file is reached one name at a time through no link, and through no directory another user
    may write, `..` refused; and for `${secret:..}`
    a store of named secrets (`Secrets::secret_store`; `EnvSecrets::named("RDLT_SECRET_")` reads
    `RDLT_SECRET_<NAME>`). A reference outside them is refused (`secret_refused`), naming the
    field, never the reference. An author reaches what the operator listed, and the
    connector's own configuration; nothing else of the host's.
  - Every resolved value is kept in the `Redactions` of the placement, every start's
    together, and replaced by `***` in its errors, its last words and its output, as it is
    written, as JSON and `{:?}` write it, and as `shown` writes each of those, so it is found
    in a text whether or not the text was shown first, and where a text was cut within it: a
    connector may say a value it was sent at an earlier start. A `***` may complete a value,
    or the part of one at a cut, with what is around it, so a text is scrubbed in steps, each
    finding every value in it and every part at a cut in the text as it is and replacing them,
    those that overlap with one `***`, until a step finds nothing: a value found within the part
    of another at a cut, such as a line of it, leaves nothing of that part. A text needs another
    step only for each `***` that completes a value, and a chain of them is made, not said by
    chance. A step finds every form of every value in one pass of one automaton
    (Aho-Corasick's, the `aho-corasick` crate's) over the text, however many forms there are,
    and, in a text that holds a mark of a cut, the part of a form at every mark in one more
    pass for each form, however many marks there are; a connector, which chooses the text,
    chooses no multiplier. At most 4 steps are taken, so scrubbing is bounded by 4 such steps,
    and a text the fourth step still changes is replaced whole by
    `[withheld: it could not be scrubbed]` rather than said with part of a value in it. A value
    of nothing but `*` and whitespace, which `***` would hold, is refused as it resolves
    (`secret_unredactable`). A code is a name the engine branches on, and scrubbed it would
    name another: one the protocol publishes, the host's among them, says nothing of a value
    and is kept as it is, and any other a value is found in is replaced whole by
    `invalid_code`. A call's error carries the last words of the process the call
    went to. An in-process connector's errors are flattened to text and scrubbed the same way,
    and so is the message of its panic, which unwinds on to whatever catches it; the panic hook,
    which runs first, sees it as it was raised. A name is shown as it is in reports, events,
    metrics, spans and table names, and scrubbing it would rename what it names, so a catalog or
    partition plan in which a stream's, a namespace's, a column's or a partition's name contains
    a resolved value, found by one pass of the automaton over each name, is refused as a
    configuration error, in process and out of it alike. Its
    code, `named_by_secret`, is the host's: the error's cause is a `HostRefusal`, which the host
    gives and a connector's own causes, kept only as text, never are.
  - `rdlt certify` reads a configuration from a file or standard input, never the command
    line, resolves the references `--allow-env` and `--allow-files` allow, scrubs what the
    connector says, its errors and its output, of them before any of it is shown, as a host
    does, and its report's texts before JSON escapes them, and certifies a binary inside the
    sandbox, with the access `--readable`,
    `--writable` and `--network` give, unless told it is trusted with `--trust-binaries`.

Rejected:
- **Covering the host's inheritable descriptors with the null device in the child**, from a
  look at them before the spawn. A descriptor another thread opened after the look was
  inherited, a sandboxed connector's too, in about one spawn in seven under load.
- **Marking the host's descriptors close-on-exec in the host.** They are not the library's
  to change, and an embedder may pass one to a child of its own.
- **Grants on the provider.** One provider runs many pipelines' connectors, and a grant on
  it lets each reach every other's files.
- **Grants a reference names freely, its author trusted.** An author may be a tenant, and
  would grant a connector the operator's home directory or a secret directory.
- **Checking a path and binding it by name.** The name is resolved again when bubblewrap
  mounts it: a link retargeted between the two binds what was never checked. Resolving
  every link before the check and binding the resolved path narrows that and does not close
  it.
- **Refusing only grants whose objects nest.** Where a grant is mounted is decided by its path,
  not by what it names: a link placed in the outer directory before the placement leaves the
  objects apart and the paths nested.
- **Comparing only where each walk ends.** A path that steps into another and out by `..` is
  resolved through a name inside it, a link its writer may place, wherever the path ends.
- **Refusing every path that holds `..`.** It refuses an operator's own paths, and paths a
  configuration writes as `/data/s/sub/../out`, whose walks pass through no other grant.
- **Guarding the directory of the host file both ways.** A root beside the file, in the
  directory it lies in, writes nothing the host keeps.
- **Leases per provider, held until a handle drops.** Two providers in one host saw none of
  each other's grants, and a stopped connector kept writing through its grace while an
  overlapping grant was held.
- **Resolving the host's environment and private files by default.** It lets whoever writes
  a configuration send the host's credentials to a connector they choose.
- **A private copy of the binary to execute.** It breaks a binary that finds its files beside
  itself, and costs a copy for every spawn. An open file is the same guarantee.
- **Scrubbing every text value of a configuration.** A path or a host name in an error is
  what an operator needs to read. What is scrubbed is what was referred to as a secret, and a
  value given as `${env:..}` is a secret even when it is no secret: one that is not, such as a
  schema's name, is written in the configuration as it is, or every text holding it is
  scrubbed and every name holding it refused.
- **Reading a file secret through a directory the host cannot check.** `${file:..}` reads
  only beneath directories the host's user alone may write, through no link, so it cannot
  read a secret mount whose directory is root's, as Docker's `/run/secrets` is, or whose
  entries are links, as Kubernetes' `..data` are; `allow_env` reaches what those platforms
  also set as variables, and an embedder's resolver reads such a mount as it judges.
- **Escaping the backslash in shown text.** Shown text would then change when shown again,
  and every boundary would have to know whether another had been there.

## Consequences

- A binary upgraded by a rename is not picked up by a running host: a trusted connector is
  spawned again from the file it was placed from, a sandboxed one is refused until it is
  placed again.
- An embedder states grants per reference, names the roots they may lie in and the directories
  and files it keeps its own state in, and gives its resolvers: no provider grants write access,
  and none resolves the host's environment or files by default.
- A pipeline that reads a directory and writes one within it asks for paths side by side
  instead.
- A grant through a link binds what the link led to at placement for the placement's life;
  placing it again follows the link again.
- A binary or interpreter with a second name is placed beside no write grant or write root
  on its file system. Cargo gives each binary and example it builds a second name with a hash
  in it, beside it or under `deps`, and hard-linked deployment copies have more: copy such a
  binary, as `install` does, to place it beside one.
- A connector that writes more than a megabyte a second to its standard streams is slowed to
  that, and one slowed past a call's deadline fails that call.
- A sandboxed connector that does not end at the end of its input is killed after its grace.
- What is not guaranteed, and is the operator's to bound:
  - the processor time, memory and disk a local connector's own process takes: the sandbox's
    job, or control groups';
  - on macOS, any confinement of a local connector;
  - what a network grant reaches: the host's network namespace, its loopback services and
    abstract sockets included, and the host's files that resolve names and its trusted
    certificate authorities;
  - what a read grant reaches beyond reading: a read-only bind still lets a connector connect
    to a Unix socket beneath it, as a session bus or an agent's under `/run/user`;
  - a program mounted into a grant: the link rule compares file systems, so a bind mount of
    a program within a granted path, or a mount beneath a grant of the file system a program
    with a second name lies on, is not seen, as ADR 0047's mount-point rule does not see a
    bind mount of the same file system; what is mounted within a grant is the operator's;
  - a secret a connector transforms before it says it, and an in-process connector's panic
    as the process's panic hook sees it, before the host does;
  - a name the check does not see: a field name that first appears in a read's batches, as a
    schema drifts, a timestamp's time-zone text, and a name in the state a destination answers
    an open with, which the engine quotes in its own errors. The engine wrote that state, and
    only a destination that misbehaves puts another name there, one that holds the value
    already; refusing such a state would refuse every later open of a pipeline whose names hold
    a value by chance, which the run that named them showed already;
  - the buffers of the transport a configuration is sent through, the automaton that finds a
    value in a text, which holds the values' bytes, and the forms of a value built to find it,
    each shown in a buffer that grows: none of them is wiped.
- A reference with a requirement its placement cannot honour is refused before anything runs. A
  connector finds nothing at a number the host holds a descriptor at.
