use std::ffi::OsString;
use std::path::Path;

use super::{Bubblewrap, PROGRAM};
use crate::local::process::{GRANTS_FD, PROGRAM_FD, SOCKET_FD};
use crate::local::sandbox::{Bind, Confined, NetworkAccess, Sandbox, SandboxError};

fn confined<'a>(
    binds: &'a [Bind<'a>],
    network: NetworkAccess,
    env: &'a [(OsString, OsString)],
    args: &'a [OsString],
) -> Confined<'a> {
    Confined {
        program: PROGRAM_FD,
        args,
        env,
        socket: SOCKET_FD,
        binds,
        network,
    }
}

/// The arguments that confine a connector granted `binds` and `network`, as text.
fn arguments(binds: &[Bind<'_>], network: NetworkAccess) -> Vec<String> {
    let env = [(OsString::from("KEPT"), OsString::from("a value"))];
    let args = [OsString::from("--rdlt-fd=3")];
    let arguments = Bubblewrap::confinement(&confined(binds, network, &env, &args));
    arguments
        .into_iter()
        .map(|argument| argument.into_string().expect("text"))
        .collect()
}

/// Whether `arguments` hold `sequence` in order and adjacent.
fn holds(arguments: &[String], sequence: &[&str]) -> bool {
    arguments.windows(sequence.len()).any(|window| {
        window
            .iter()
            .map(String::as_str)
            .eq(sequence.iter().copied())
    })
}

/// Only the scratch directory `TMPDIR` names, the shared memory, and what is granted, may be
/// written.
#[test]
fn nothing_but_its_scratch_its_shared_memory_and_its_grants_is_writable() {
    let arguments = arguments(&[], NetworkAccess::Denied);
    assert!(holds(&arguments, &["--dir", "/tmp"]));
    assert!(holds(&arguments, &["--tmpfs", super::SCRATCH]));
    assert!(holds(
        &arguments,
        &["--dev", "/dev", "--tmpfs", super::SHARED_MEMORY]
    ));
    assert!(holds(&arguments, &["--setenv", "TMPDIR", super::SCRATCH]));
    // Its root and its `/dev` are read only once every bind has made its mount point there.
    assert!(holds(&arguments, &["--remount-ro", "/"]));
    assert!(holds(&arguments, &["--remount-ro", "/dev"]));
    let at = |wanted: &str| arguments.iter().rposition(|argument| argument == wanted);
    assert!(at("--ro-bind-fd") < at("--remount-ro"), "{arguments:?}");
    // The scratch's `TMPDIR` is set after the environment the host states.
    assert!(at("KEPT") < at("TMPDIR"), "{arguments:?}");
}

#[test]
fn a_connector_is_confined_to_what_it_is_granted_and_run_from_its_descriptor() {
    let arguments = arguments(&[], NetworkAccess::Denied);
    for alone in [
        "--unshare-all",
        "--die-with-parent",
        "--new-session",
        "--clearenv",
    ] {
        assert!(
            arguments.iter().any(|argument| argument == alone),
            "{alone}"
        );
    }
    assert!(!arguments.iter().any(|argument| argument == "--share-net"));
    assert!(holds(&arguments, &["--setenv", "KEPT", "a value"]));
    // Each system directory as it is on the host: bound read only, or the link it is.
    for system in Bubblewrap::SYSTEM {
        match std::fs::symlink_metadata(system) {
            Ok(found) if found.is_symlink() => {
                let target = std::fs::read_link(system).expect("a link");
                let target = target.to_str().expect("text");
                assert!(
                    holds(&arguments, &["--symlink", target, system]),
                    "{system}"
                );
            }
            Ok(_) => assert!(
                holds(&arguments, &["--ro-bind", system, system]),
                "{system}"
            ),
            Err(_) => assert!(!arguments.iter().any(|argument| argument == system)),
        }
    }
    assert!(holds(&arguments, &["--proc", "/proc"]));
    assert!(holds(&arguments, &["--dev", "/dev"]));
    assert!(holds(
        &arguments,
        &["--ro-bind-fd", &PROGRAM_FD.to_string(), PROGRAM]
    ));
    // Its own user namespace, in which it may make none.
    assert!(holds(&arguments, &["--unshare-user", "--disable-userns"]));
    // Neither the program nor its arguments are among what the descriptor carries.
    assert!(
        !arguments
            .iter()
            .any(|argument| argument == "--" || argument == "--rdlt-fd=3")
    );
    // Nothing of the host is bound to be written, and no home directory at all.
    assert!(
        !arguments
            .iter()
            .any(|argument| argument == "--bind" || argument == "--bind-fd")
    );
    assert!(
        !arguments
            .iter()
            .any(|argument| argument.starts_with("/home"))
    );
    assert!(!arguments.iter().any(|argument| argument == "--dev-bind"));
}

#[test]
fn what_is_granted_is_bound_from_its_descriptor_and_nothing_else_of_the_hosts() {
    let binds = [
        Bind {
            fd: GRANTS_FD,
            at: Path::new("/granted/read"),
            write: false,
        },
        Bind {
            fd: GRANTS_FD + 1,
            at: Path::new("/granted/write"),
            write: true,
        },
    ];
    let arguments = arguments(&binds, NetworkAccess::Granted);
    let (read, write) = (GRANTS_FD.to_string(), (GRANTS_FD + 1).to_string());
    assert!(holds(&arguments, &["--ro-bind-fd", &read, "/granted/read"]));
    assert!(holds(&arguments, &["--bind-fd", &write, "/granted/write"]));
    // Never by a path, which bubblewrap would resolve again.
    for by_path in ["--bind", "--ro-bind"] {
        assert!(!holds(&arguments, &[by_path, "/granted/read"]), "{by_path}");
        assert!(
            !holds(&arguments, &[by_path, "/granted/write"]),
            "{by_path}"
        );
    }
    assert!(holds(&arguments, &["--unshare-all", "--share-net"]));
}

#[test]
fn a_network_grant_gives_what_names_and_tls_are_found_by_and_no_grant_gives_none() {
    let granted = arguments(&[], NetworkAccess::Granted);
    let denied = arguments(&[], NetworkAccess::Denied);
    for file in super::NETWORK_FILES {
        assert!(holds(&granted, &["--ro-bind-try", file, file]), "{file}");
        assert!(!denied.iter().any(|argument| argument == file), "{file}");
    }
}

/// What a connector granted the network reads to resolve a name.
#[cfg(target_os = "linux")]
const NAME_SERVICE: [&str; 3] = ["/etc/resolv.conf", "/etc/hosts", "/etc/nsswitch.conf"];

/// The bundles of trusted certificate authorities a TLS client reads, where each family of
/// distributions keeps its own.
#[cfg(target_os = "linux")]
const BUNDLES: [&str; 5] = [
    "/etc/ssl/certs/ca-certificates.crt",
    "/etc/pki/tls/certs/ca-bundle.crt",
    "/etc/ssl/ca-bundle.pem",
    "/etc/pki/ca-trust/extracted/pem/tls-ca-bundle.pem",
    "/etc/ssl/cert.pem",
];

/// Runs `script` with `/bin/sh` in bubblewrap, which sees the host's system as a connector does,
/// with what a network grant gives where `network` is granted.
#[cfg(target_os = "linux")]
fn run_confined(network: NetworkAccess, script: &str) -> std::process::Output {
    let mut command = std::process::Command::new(super::WELL_KNOWN);
    command.args(["--unshare-all", "--clearenv"]);
    if network == NetworkAccess::Granted {
        command.arg("--share-net");
    }
    for (bind, [from, to]) in Bubblewrap::system(network) {
        command.arg(bind).arg(from).arg(to);
    }
    command
        .args([
            "--proc", "/proc", "--dev", "/dev", "--", "/bin/sh", "-c", script,
        ])
        .output()
        .expect("bubblewrap runs")
}

#[cfg(target_os = "linux")]
#[test]
fn a_connector_granted_the_network_reads_the_hosts_name_service_and_authorities() {
    if let Err(unusable) = Bubblewrap::new().usable() {
        rdlt_testkit::process::without_sandbox(&unusable);
        return;
    }
    let (mut names, mut bundles) = (0, 0);
    for file in NAME_SERVICE.iter().chain(&BUNDLES) {
        let Ok(host) = std::fs::read(file) else {
            continue;
        };
        // Read through every link inside the sandbox, so a link to what is not bound fails.
        let granted = run_confined(NetworkAccess::Granted, &format!("cat {file}"));
        assert!(granted.status.success(), "{file} with a grant: {granted:?}");
        assert!(
            granted.stdout == host,
            "{file} differs from the host's with a grant"
        );
        // Said from inside, so it shows the sandbox ran and the file is not there.
        let denied = run_confined(
            NetworkAccess::Denied,
            &format!("test -e {file} || echo absent"),
        );
        assert_eq!(
            denied.stdout, b"absent\n",
            "{file} without a grant: {denied:?}"
        );
        if NAME_SERVICE.contains(file) {
            names += 1;
        } else {
            bundles += 1;
        }
    }
    assert!(
        names > 0 && bundles > 0,
        "the host keeps {names} of the name service's files and {bundles} bundles"
    );
    let resolves = run_confined(NetworkAccess::Granted, "getent hosts localhost");
    assert!(
        resolves.status.success(),
        "localhost with a grant: {resolves:?}"
    );
}

#[test]
fn a_launcher_that_is_not_there_or_makes_no_sandbox_is_refused_with_its_reason() {
    let asked = confined(&[], NetworkAccess::Denied, &[], &[]);
    let launcher = |path: &str| Bubblewrap::at(path).launcher(&asked).map(|_| ());
    let refused = launcher("/nonexistent/bwrap").expect_err("it is missing");
    assert_eq!(
        refused.code(),
        if cfg!(target_os = "linux") {
            "sandbox_missing"
        } else {
            "sandbox_unsupported"
        }
    );
    // Never looked for by name, on `PATH` or in the working directory.
    for relative in ["bwrap", "./bwrap", ""] {
        let refused = launcher(relative).expect_err("it is no absolute path");
        assert!(matches!(
            refused,
            SandboxError::Missing { .. } | SandboxError::Unsupported
        ));
    }
    #[cfg(target_os = "linux")]
    {
        // Something that runs and makes no sandbox, as bubblewrap does where it may not.
        let refused = launcher("/usr/bin/false").expect_err("it makes no sandbox");
        assert!(
            matches!(&refused, SandboxError::Unavailable { path, .. } if path.as_os_str() == "/usr/bin/false")
        );
        assert_eq!(refused.code(), "sandbox_unavailable");
    }
}

#[cfg(target_os = "linux")]
#[test]
fn a_launcher_is_tried_until_it_makes_a_sandbox_and_kept_once_it_has() {
    if let Err(unusable) = Bubblewrap::new().usable() {
        rdlt_testkit::process::without_sandbox(&unusable);
        return;
    }
    let directory = tempfile::tempdir().expect("a temporary directory");
    let path = directory.path().join("bwrap");
    let sandbox = Bubblewrap::at(&path);
    let missing = sandbox.usable().expect_err("nothing is there yet");
    assert_eq!(missing, SandboxError::Missing { path: path.clone() });
    // Installed since, it is found at the next ask: a link to the launcher itself, which is what
    // the system may let make a sandbox, and what is opened.
    std::os::unix::fs::symlink(super::WELL_KNOWN, &path).expect("the launcher is linked");
    sandbox
        .usable()
        .expect("a launcher there now is tried again");
    // One that made a sandbox is the file opened then, whatever its path names now.
    std::fs::remove_file(&path).expect("the link is removed");
    sandbox
        .usable()
        .expect("a launcher that made a sandbox is not tried again");
}

#[cfg(target_os = "linux")]
#[test]
fn a_launcher_the_system_will_not_open_is_refused_with_the_system_s_reason() {
    let directory = tempfile::tempdir().expect("a temporary directory");
    let (here, there) = (
        directory.path().join("here"),
        directory.path().join("there"),
    );
    std::os::unix::fs::symlink(&there, &here).expect("a link");
    std::os::unix::fs::symlink(&here, &there).expect("a link back");
    let refused = Bubblewrap::at(&here).usable().expect_err("a loop of links");
    let SandboxError::Failed { path, source } = &refused else {
        panic!("{refused:?}");
    };
    assert_eq!(path, &here);
    let looped = rustix::io::Errno::LOOP.raw_os_error();
    assert_eq!(source.io().raw_os_error(), Some(looped));
    assert_eq!(refused.code(), "sandbox_failed");
}

#[cfg(target_os = "linux")]
#[test]
fn bubblewrap_where_it_runs_stops_its_connector_by_the_end_of_its_input() {
    let sandbox = Bubblewrap::new();
    match sandbox.launcher(&confined(&[], NetworkAccess::Denied, &[], &[])) {
        Ok(launcher) => {
            assert_eq!(launcher.stops, crate::local::sandbox::Stops::ByInputEnd);
            let program = launcher
                .command
                .get_program()
                .to_string_lossy()
                .into_owned();
            assert!(program.starts_with("/proc/self/fd/"), "{program}");
            // The launcher's own environment is empty too.
            assert_eq!(launcher.command.get_envs().count(), 0);
        }
        Err(unusable) => rdlt_testkit::process::without_sandbox(&unusable),
    }
}

#[cfg(target_os = "linux")]
#[test]
fn no_argument_and_no_value_of_the_environment_is_on_the_launchers_command_line() {
    let sandbox = Bubblewrap::new();
    if let Err(unusable) = sandbox.usable() {
        rdlt_testkit::process::without_sandbox(&unusable);
        return;
    }
    let env = [(OsString::from("SECRET"), OsString::from("hunter2-in-env"))];
    let args = [OsString::from("--rdlt-fd=3")];
    let launcher = sandbox
        .launcher(&confined(&[], NetworkAccess::Denied, &env, &args))
        .expect("a launcher");
    let line: Vec<String> = std::iter::once(launcher.command.get_program())
        .chain(launcher.command.get_args())
        .map(|argument| argument.to_string_lossy().into_owned())
        .collect();
    assert!(line[0].starts_with("/proc/self/fd/"), "{line:?}");
    assert_eq!(&line[1..], ["--args", "5", "--", PROGRAM, "--rdlt-fd=3"]);
    assert_eq!(launcher.command.get_envs().count(), 0);
    // What it is given instead: every argument, each ended by a NUL, in a file of its own.
    let [(file, at)] = <[_; 1]>::try_from(launcher.given).expect("one descriptor");
    assert_eq!(at, 5);
    let mut read = String::new();
    std::io::Read::read_to_string(&mut std::fs::File::from(file), &mut read).expect("it reads");
    assert!(
        read.contains("--setenv\0SECRET\0hunter2-in-env\0"),
        "{read:?}"
    );
    assert!(read.ends_with('\0'));
    assert_eq!(launcher.held.len(), 1);
}

#[cfg(target_os = "linux")]
#[test]
fn a_launcher_another_user_may_change_is_refused_and_every_launcher_is_guarded() {
    use std::os::unix::fs::PermissionsExt as _;
    let root = tempfile::tempdir().expect("a temporary directory");
    let copy = root.path().join("bwrap");
    std::fs::copy("/usr/bin/bwrap", &copy).ok();
    if !copy.exists() {
        rdlt_testkit::process::without_sandbox(&"no /usr/bin/bwrap to copy");
        return;
    }
    std::fs::set_permissions(&copy, std::fs::Permissions::from_mode(0o775)).expect("a mode");
    let refused = Bubblewrap::at(&copy)
        .usable()
        .expect_err("another user may write it");
    assert_eq!(refused.code(), "sandbox_launcher_shared");
    // Whoever may write the launcher decides what confines every connector.
    assert_eq!(Bubblewrap::at(&copy).programs(), [copy]);
}

#[cfg(target_os = "linux")]
#[test]
fn the_launcher_runs_from_a_descriptor_above_every_one_it_is_given() {
    let sandbox = Bubblewrap::new();
    if let Err(unusable) = sandbox.usable() {
        rdlt_testkit::process::without_sandbox(&unusable);
        return;
    }
    let at = Path::new("/granted");
    let binds: Vec<Bind<'_>> = (GRANTS_FD..GRANTS_FD + 6)
        .map(|fd| Bind {
            fd,
            at,
            write: false,
        })
        .collect();
    let above = GRANTS_FD + 20;
    // The highest descriptor given: a bind, the socket, then the program.
    for (socket, program, highest) in [
        (SOCKET_FD, PROGRAM_FD, GRANTS_FD + 5),
        (above, PROGRAM_FD, above),
        (SOCKET_FD, above, above),
    ] {
        let confined = Confined {
            program,
            socket,
            ..confined(&binds, NetworkAccess::Denied, &[], &[])
        };
        let launcher = sandbox.launcher(&confined).expect("a launcher");
        let executed: i32 = launcher
            .command
            .get_program()
            .to_string_lossy()
            .strip_prefix("/proc/self/fd/")
            .and_then(|fd| fd.parse().ok())
            .expect("a descriptor");
        assert!(executed > highest, "{executed} at or below {highest}");
    }
}

#[cfg(target_os = "linux")]
#[test]
fn a_step_the_system_refuses_is_kept_as_the_cause_not_as_text() {
    let sandbox = Bubblewrap::new();
    if let Err(unusable) = sandbox.usable() {
        rdlt_testkit::process::without_sandbox(&unusable);
        return;
    }
    // A value the launcher's file of arguments cannot hold.
    let env = [(OsString::from("HELD"), OsString::from("a\0b"))];
    let refused = sandbox
        .launcher(&confined(&[], NetworkAccess::Denied, &env, &[]))
        .expect_err("refused");
    assert_eq!(refused.code(), "sandbox_failed");
    let cause = std::error::Error::source(&refused).expect("a cause");
    let os = cause
        .downcast_ref::<crate::local::sandbox::OsError>()
        .expect("the system's error, kept whole");
    assert_eq!(os.io().kind(), std::io::ErrorKind::InvalidInput);
}

#[cfg(target_os = "linux")]
#[test]
fn a_launcher_given_names_since_it_was_opened_launches_nothing_whatever_its_path_names() {
    use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _};

    use crate::local::binary::Binary;

    let root = tempfile::tempdir().expect("a temporary directory");
    let (bin, data) = (root.path().join("bin"), root.path().join("data"));
    for directory in [&bin, &data] {
        std::fs::create_dir(directory).expect("a directory");
    }
    let path = bin.join("bwrap");
    std::fs::write(&path, "#!/bin/sh\n").expect("the launcher writes");
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).expect("a mode");
    let opened = Binary::at(&path).expect("the launcher opens");
    let launching = || super::launched(&opened, &confined(&[], NetworkAccess::Denied, &[], &[]));
    assert_eq!(launching().map(drop), Ok(()));
    // The file opened gains two names in data, and a fresh file of one name takes its path:
    // nothing the path names has a second name, and what runs has two.
    for alias in ["one", "two"] {
        std::fs::hard_link(&path, data.join(alias)).expect("a name");
    }
    let fresh = bin.join("fresh");
    std::fs::copy(&path, &fresh).expect("a copy");
    std::fs::rename(&fresh, &path).expect("the copy takes the launcher's name");
    assert_eq!(std::fs::metadata(&path).expect("a file").nlink(), 1);
    assert_eq!(launching().map(drop), Err(SandboxError::Exposed { path }));
}
