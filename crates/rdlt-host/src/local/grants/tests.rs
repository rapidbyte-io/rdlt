use std::path::{Path, PathBuf};
use std::time::Duration;

use tokio::time::Instant;

use super::{Chain, Claim, Guarded, Lease, Leases, Opened, Program, Roots, linked};
use crate::limits::GRANTS;
use crate::local::sandbox::{Access, SandboxError};

fn dir(root: &Path, name: &str) -> PathBuf {
    let path = root.join(name);
    std::fs::create_dir_all(&path).expect("a directory");
    path
}

fn file(path: &Path) -> PathBuf {
    std::fs::write(path, "x").expect("it writes");
    path.to_owned()
}

/// What is guarded: `directories` and `files`, and no file the host keeps.
fn guarded(directories: Vec<PathBuf>, files: Vec<PathBuf>) -> Guarded {
    Guarded {
        directories,
        files,
        kept: Vec::new(),
    }
}

/// What a test asks a placement to hold: grants, the roots they may lie in, what is guarded,
/// and the programs it runs.
#[derive(Default)]
struct Asked {
    access: Access,
    shared_reads: Vec<PathBuf>,
    roots: Roots,
    guarded: Guarded,
    programs: Vec<PathBuf>,
}

impl Asked {
    /// Access under `root` alone, which may be written.
    fn under(root: &Path) -> Self {
        Self {
            roots: Roots {
                read: Vec::new(),
                write: vec![root.to_owned()],
            },
            ..Self::default()
        }
    }

    fn writing(mut self, path: &Path) -> Self {
        self.access.write.push(path.to_owned());
        self
    }

    fn reading(mut self, path: &Path) -> Self {
        self.access.read.push(path.to_owned());
        self
    }

    fn shared(mut self) -> Self {
        self.access.shared = true;
        self
    }

    fn running(mut self, program: &Path) -> Self {
        self.programs.push(program.to_owned());
        self
    }

    fn opened_programs(&self) -> Vec<Program> {
        self.programs
            .iter()
            .map(|path| {
                let opened = Opened::at(path).expect("the program is there");
                Program::opened(path.clone(), opened).expect("its names are counted")
            })
            .collect()
    }

    fn claim(&self) -> Claim {
        Claim {
            access: self.access.clone(),
            shared_reads: self.shared_reads.clone(),
            roots: self.roots.clone(),
            guarded: self.guarded.clone(),
            programs: self.opened_programs(),
            tree: None,
        }
    }

    fn taken(&self, leases: &Leases) -> Result<Lease, SandboxError> {
        leases.take(&self.claim())
    }

    /// Taken as a placement takes it, waiting up to `patience` for what only connectors told to
    /// stop hold.
    async fn within(&self, leases: &Leases, patience: Duration) -> Result<Lease, SandboxError> {
        leases.take_within(self.claim(), patience).await
    }
}

/// The code of the error `asked` is refused with.
fn refused(leases: &Leases, asked: &Asked) -> &'static str {
    asked.taken(leases).expect_err("refused").code()
}

#[test]
fn grants_of_two_connectors_that_do_not_overlap_are_both_held() {
    let root = tempfile::tempdir().expect("a temporary directory");
    let (a, b) = (dir(root.path(), "a"), dir(root.path(), "b"));
    let leases = Leases::default();
    let under = || Asked::under(root.path());
    let held_a = under().writing(&a).taken(&leases).expect("a's grant");
    let held_b = under().writing(&b).taken(&leases).expect("b's grant");
    // A read of what another writes is refused; reads of what nobody writes overlap freely.
    assert_eq!(
        refused(&leases, &under().reading(root.path())),
        "grant_overlap"
    );
    drop((held_a, held_b));
    let first = under().reading(root.path()).taken(&leases).expect("a read");
    let second = under()
        .reading(root.path())
        .taken(&leases)
        .expect("another");
    drop((first, second));
}

#[test]
fn a_grant_overlapping_one_held_is_refused_until_it_is_released() {
    let root = tempfile::tempdir().expect("a temporary directory");
    let (a, inner) = (dir(root.path(), "a"), dir(root.path(), "a/inner"));
    let leases = Leases::default();
    let under = || Asked::under(root.path());
    let held = under().writing(&a).taken(&leases).expect("a's grant");
    for (asked, overlapping) in [
        (under().writing(&a), &a),
        (under().writing(&inner), &inner),
        (under().writing(root.path()), &root.path().to_owned()),
        (under().reading(&inner), &inner),
    ] {
        let refused = asked.taken(&leases).expect_err("it overlaps");
        let path = overlapping.clone();
        assert_eq!(refused, SandboxError::Overlap { path });
        assert_eq!(refused.code(), "grant_overlap");
    }
    drop(held);
    let _again = under()
        .writing(root.path())
        .taken(&leases)
        .expect("released, it is free");
}

#[test]
fn grants_that_are_both_shared_may_overlap_and_no_other() {
    let root = tempfile::tempdir().expect("a temporary directory");
    let a = dir(root.path(), "a");
    let leases = Leases::default();
    let under = || Asked::under(root.path());
    let _shared = under().writing(&a).shared().taken(&leases).expect("shared");
    let _also = under().writing(&a).shared().taken(&leases).expect("shared");
    assert_eq!(refused(&leases, &under().writing(&a)), "grant_overlap");
    // Every clone holds the same leases, as every provider of the process does.
    assert_eq!(
        refused(&leases.clone(), &under().writing(&a)),
        "grant_overlap"
    );
}

#[test]
fn the_process_has_one_registry_of_leases() {
    let root = tempfile::tempdir().expect("a temporary directory");
    let held = Asked::under(root.path())
        .writing(root.path())
        .taken(&Leases::process())
        .expect("held");
    let again = Asked::under(root.path()).writing(root.path());
    assert_eq!(refused(&Leases::process(), &again), "grant_overlap");
    drop(held);
}

#[test]
fn a_grant_or_a_root_that_is_relative_or_absent_is_refused() {
    let root = tempfile::tempdir().expect("a temporary directory");
    let leases = Leases::default();
    for path in ["relative", "/nonexistent/granted", ""] {
        let path = Path::new(path);
        let asked = Asked::under(root.path()).writing(path);
        assert_eq!(
            refused(&leases, &asked),
            "sandbox_grant",
            "{}",
            path.display()
        );
        assert_eq!(refused(&leases, &Asked::under(path)), "sandbox_grant");
        let mut shared = Asked::under(root.path());
        shared.shared_reads.push(path.to_owned());
        assert_eq!(refused(&leases, &shared), "sandbox_grant");
    }
}

#[test]
fn a_grant_lies_within_a_root_its_operator_named_that_lets_it_do_what_it_asks() {
    let root = tempfile::tempdir().expect("a temporary directory");
    let (readable, writable, other) = (
        dir(root.path(), "readable"),
        dir(root.path(), "writable"),
        dir(root.path(), "other"),
    );
    let leases = Leases::default();
    let roots = || Asked {
        roots: Roots {
            read: vec![readable.clone()],
            write: vec![writable.clone()],
        },
        ..Asked::default()
    };
    let inner = dir(&writable, "inner");
    for asked in [
        roots().reading(&readable),
        roots().reading(&dir(&readable, "inner")),
        // What may be written may be read.
        roots().reading(&inner),
        roots().writing(&inner),
    ] {
        drop(asked.taken(&leases).expect("within"));
    }
    for asked in [
        roots().reading(&other),
        roots().reading(root.path()),
        roots().writing(&readable),
        roots().writing(&other),
        // Where no root is named, nothing is granted.
        Asked::default().reading(&readable),
        Asked::default().writing(&inner),
    ] {
        assert_eq!(refused(&leases, &asked), "grant_outside");
    }
    let refused = roots().writing(&other).taken(&leases).expect_err("outside");
    assert_eq!(refused, SandboxError::Outside { path: other });
}

#[test]
fn a_root_that_may_be_written_holds_nothing_that_decides_what_the_host_runs_or_keeps() {
    let root = tempfile::tempdir().expect("a temporary directory");
    let held = dir(root.path(), "held");
    let leases = Leases::default();
    let guarding = |directories: Vec<PathBuf>, files: Vec<PathBuf>| Asked {
        guarded: guarded(directories, files),
        ..Asked::under(&held)
    };
    let binary = file(&dir(&held, "bin").join("rdlt-connector-x"));
    let outside = file(&root.path().join("program"));
    for (asked, what) in [
        (
            guarding(vec![dir(&held, "connectors")], vec![]),
            "a directory within",
        ),
        (
            guarding(vec![root.path().to_owned()], vec![]),
            "a directory above",
        ),
        (guarding(vec![held.clone()], vec![]), "the directory itself"),
        (
            guarding(vec![held.join("absent/state")], vec![]),
            "an absent directory",
        ),
        (
            guarding(vec![], vec![file(&held.join("bwrap"))]),
            "a launcher",
        ),
        (
            guarding(vec![], vec![held.join("absent")]),
            "an absent launcher",
        ),
        (guarding(vec![], vec![]).running(&binary), "a binary within"),
        (
            guarding(vec![], vec![]).running(&held.join("bin")),
            "a program's directory",
        ),
    ] {
        let refused = asked.taken(&leases).expect_err(what);
        assert_eq!(
            refused,
            SandboxError::Guarded { path: held.clone() },
            "{what}"
        );
        assert_eq!(refused.code(), "grant_root_guarded");
    }
    // Beside it, and in roots that may only be read, they are no root's.
    let beside = dir(root.path(), "beside");
    let unguarded = guarding(vec![beside.join("absent"), dir(&beside, "state")], vec![]);
    drop(unguarded.running(&outside).taken(&leases).expect("beside"));
    let reading = Asked {
        roots: Roots {
            read: vec![held.clone()],
            write: Vec::new(),
        },
        guarded: guarded(vec![held.join("connectors")], vec![held.join("bwrap")]),
        ..Asked::default()
    };
    drop(reading.running(&binary).taken(&leases).expect("read only"));
}

#[test]
fn a_root_that_may_be_written_holds_no_file_the_host_keeps_and_may_lie_beside_one() {
    let root = tempfile::tempdir().expect("a temporary directory");
    let config = dir(root.path(), "config");
    let kept = file(&config.join("host.yaml"));
    let beside = dir(&config, "data");
    let leases = Leases::default();
    let keeping = |kept: &Path, root: &Path| Asked {
        guarded: Guarded {
            kept: vec![kept.to_owned()],
            ..Guarded::default()
        },
        ..Asked::under(root)
    };
    let absent = config.join("absent.yaml");
    // The file, the directory it is named in, one above, and for a file not there yet the
    // nearest directory above it.
    for (kept, root) in [
        (&kept, &kept),
        (&kept, &config),
        (&kept, &root.path().to_owned()),
        (&absent, &config),
    ] {
        let refused = keeping(kept, root)
            .taken(&leases)
            .expect_err("it holds the file");
        let guarded = SandboxError::Guarded { path: root.clone() };
        assert_eq!(refused, guarded, "{}", root.display());
    }
    for kept in [&kept, &absent] {
        let taken = keeping(kept, &beside).taken(&leases);
        drop(taken.expect("a root beside the file holds nothing the host keeps"));
    }
}

#[test]
fn a_reference_asks_for_so_many_paths_and_no_more_before_any_is_opened() {
    let root = tempfile::tempdir().expect("a temporary directory");
    let leases = Leases::default();
    // None of them is there: past the limit, none is opened to be found so.
    let mut asked = Asked::under(root.path());
    for index in 0..GRANTS {
        asked = asked.reading(&root.path().join(format!("absent-{index}")));
    }
    assert_eq!(refused(&leases, &asked), "sandbox_grant");
    let over = asked.writing(&root.path().join("one-more"));
    let refused = over.taken(&leases).expect_err("one path too many");
    assert_eq!(refused, SandboxError::TooMany { limit: GRANTS });
    assert_eq!(refused.code(), "grant_too_many");
}

#[test]
fn a_path_asked_for_again_is_held_once_and_one_both_read_and_written_as_written() {
    let root = tempfile::tempdir().expect("a temporary directory");
    let (read, written) = (dir(root.path(), "read"), dir(root.path(), "written"));
    let held = Asked::under(root.path())
        .reading(&read)
        .reading(&written)
        .reading(&read)
        .writing(&written)
        .writing(&written)
        .taken(&Leases::default())
        .expect("held");
    let bound: Vec<(PathBuf, bool)> = held
        .bound
        .iter()
        .map(|bound| (bound.at.clone(), bound.write))
        .collect();
    assert_eq!(bound, [(read, false), (written, true)]);
}

#[test]
fn a_path_reached_through_another_the_connector_is_given_is_refused_however_it_is_named() {
    let root = tempfile::tempdir().expect("a temporary directory");
    let outer = dir(root.path(), "s");
    let inner = dir(&outer, "t/sub");
    dir(root.path(), "x");
    // A link in the outer path that a walk steps through and out of again by `..`.
    dir(root.path(), "a/b");
    dir(root.path(), "y");
    std::os::unix::fs::symlink(root.path().join("a/b"), outer.join("deep")).expect("a link");
    let (back, beside) = (outer.join("deep/.."), outer.join("deep/../../y"));
    // A link in the outer path, out of it: what the inner path names lies elsewhere, and is
    // found through the outer path all the same.
    let elsewhere = dir(root.path(), "elsewhere/sub");
    std::os::unix::fs::symlink(root.path().join("elsewhere"), outer.join("link")).expect("a link");
    let linked = outer.join("link/sub");
    let dotted = root.path().join("x/../s/t/sub");
    let leases = Leases::default();
    let under = || Asked::under(root.path());
    let mut by_all = under().reading(&inner);
    by_all.shared_reads.push(outer.clone());
    for (asked, beneath) in [
        (under().reading(&outer).writing(&inner), &inner),
        (under().writing(&outer).writing(&inner), &inner),
        (under().writing(&inner).reading(&outer), &inner),
        (by_all, &inner),
        (under().reading(&outer).writing(&linked), &linked),
        (under().reading(&outer).writing(&dotted), &dotted),
        (under().reading(&outer).writing(&back), &back),
        (under().reading(&outer).writing(&beside), &beside),
    ] {
        let refused = asked
            .taken(&leases)
            .expect_err("it is reached through another");
        let nested = SandboxError::Nested {
            path: beneath.clone(),
        };
        assert_eq!(refused, nested, "{}", beneath.display());
        assert_eq!(refused.code(), "grant_nested");
    }
    // Side by side, each is found by a path of its own, the target of a link in another among
    // them, and a path whose walk takes a `..` clear of every other.
    let clear = root.path().join("x/../y");
    let side = under().reading(&inner).writing(&elsewhere);
    drop(side.taken(&leases).expect("side by side"));
    let side = under().reading(&outer).writing(&clear);
    drop(side.taken(&leases).expect("side by side"));
    let through = under().reading(&outer).writing(&elsewhere);
    drop(
        through
            .taken(&leases)
            .expect("a link's target is bound at its own path"),
    );
}

#[test]
fn a_path_walked_through_a_link_the_sandbox_makes_is_refused_naming_its_spelling() {
    let links = [(PathBuf::from("/lib"), PathBuf::from("/usr/lib"))];
    for (path, instead) in [
        ("/lib/../share/doc/t/..", "/usr/lib/../share/doc/t/.."),
        (
            "/lib/python3/site-packages",
            "/usr/lib/python3/site-packages",
        ),
        ("/x/../lib/y", "/usr/lib/y"),
    ] {
        let path = Path::new(path);
        let refused = linked([path], &links).expect_err("it is walked through a link");
        let named = SandboxError::Linked {
            path: path.to_owned(),
            instead: PathBuf::from(instead),
        };
        assert_eq!(refused, named, "{}", path.display());
        assert_eq!(refused.code(), "grant_linked");
    }
    // Through the target, and at the link itself, no link is walked through.
    for path in ["/usr/lib/../share/doc", "/lib", "/library/x"] {
        linked([Path::new(path)], &links).unwrap_or_else(|refused| panic!("{path}: {refused}"));
    }
}

#[test]
fn a_grant_to_write_what_every_connector_reads_is_refused() {
    let root = tempfile::tempdir().expect("a temporary directory");
    let (read, inner) = (dir(root.path(), "read"), dir(root.path(), "read/inner"));
    let leases = Leases::default();
    for (written, by_all) in [(&inner, &read), (&read, &inner), (&read, &read)] {
        let mut asked = Asked::under(root.path()).writing(written);
        asked.shared_reads.push(by_all.clone());
        assert_eq!(refused(&leases, &asked), "grant_overlap");
    }
    let mut beside = Asked::under(root.path()).writing(&dir(root.path(), "beside"));
    beside.shared_reads.push(read);
    drop(beside.taken(&leases).expect("beside what all read"));
}

#[test]
fn a_file_linked_twice_is_one_grant_whichever_name_grants_it() {
    let root = tempfile::tempdir().expect("a temporary directory");
    let (a, b) = (dir(root.path(), "a"), dir(root.path(), "b"));
    let first = file(&a.join("table"));
    let second = b.join("table");
    std::fs::hard_link(&first, &second).expect("a second link");
    let leases = Leases::default();
    let _held = Asked::under(root.path())
        .writing(&first)
        .taken(&leases)
        .expect("held");
    let asked = Asked::under(root.path()).writing(&second);
    assert_eq!(refused(&leases, &asked), "grant_overlap");
}

#[test]
fn no_grant_may_write_a_program_another_placement_runs_nor_a_placement_run_one_written() {
    let root = tempfile::tempdir().expect("a temporary directory");
    let (bin, data) = (dir(root.path(), "bin"), dir(root.path(), "data"));
    let program = file(&bin.join("rdlt-connector-x"));
    let leases = Leases::default();
    // A placement runs its program; another's grant over it is refused, shared or not.
    let running = Asked::default()
        .running(&program)
        .taken(&leases)
        .expect("runs");
    for asked in [
        Asked::under(root.path()).writing(&bin),
        Asked::under(root.path()).writing(&bin).shared(),
    ] {
        let refused = asked.taken(&leases).expect_err("it covers");
        assert_eq!(refused, SandboxError::Covers { path: bin.clone() });
        assert_eq!(refused.code(), "grant_covers");
    }
    drop(
        Asked::under(root.path())
            .reading(&bin)
            .taken(&leases)
            .expect("a read"),
    );
    drop(running);
    // A placement whose program lies where a grant held now may write is refused.
    let writing = Asked::under(root.path()).writing(&data).taken(&leases);
    let writing = writing.expect("held");
    let exposed = file(&data.join("rdlt-connector-y"));
    let refused = Asked::default()
        .running(&exposed)
        .taken(&leases)
        .expect_err("exposed");
    assert_eq!(refused, SandboxError::Exposed { path: exposed });
    assert_eq!(refused.code(), "program_exposed");
    drop(
        Asked::default()
            .running(&program)
            .taken(&leases)
            .expect("elsewhere"),
    );
    drop(writing);
}

#[test]
fn a_program_with_a_second_name_is_written_by_any_write_grant_on_its_file_system() {
    let root = tempfile::tempdir().expect("a temporary directory");
    let (bin, data) = (dir(root.path(), "bin"), dir(root.path(), "data"));
    let program = file(&bin.join("rdlt-connector-x"));
    let leases = Leases::default();
    let under = || Asked::under(root.path());
    // With one name, a write grant beside it reaches nothing it runs, whichever came first.
    let running = Asked::default()
        .running(&program)
        .taken(&leases)
        .expect("runs");
    drop(under().writing(&data).taken(&leases).expect("beside"));
    drop(running);
    let writing = under().writing(&data).taken(&leases).expect("beside");
    drop(
        Asked::default()
            .running(&program)
            .taken(&leases)
            .expect("runs"),
    );
    drop(writing);
    // Given a second name in `data`, it is written through a grant to write there.
    std::fs::hard_link(&program, data.join("alias")).expect("a second name");
    let running = Asked::default()
        .running(&program)
        .taken(&leases)
        .expect("runs");
    for asked in [under().writing(&data), under().writing(&data).shared()] {
        let refused = asked.taken(&leases).expect_err("it covers");
        assert_eq!(refused, SandboxError::Covers { path: data.clone() });
        assert_eq!(refused.code(), "grant_covers");
    }
    // A read of where the second name lies writes nothing.
    drop(under().reading(&data).taken(&leases).expect("a read"));
    drop(running);
    // In the other order, the placement that runs it is refused.
    let writing = under().writing(&data).taken(&leases).expect("held");
    let refused = Asked::default()
        .running(&program)
        .taken(&leases)
        .expect_err("exposed");
    assert_eq!(
        refused,
        SandboxError::Exposed {
            path: program.clone()
        }
    );
    assert_eq!(refused.code(), "program_exposed");
    drop(writing);
}

#[test]
fn no_root_on_its_file_system_may_be_written_where_a_program_has_a_second_name() {
    let root = tempfile::tempdir().expect("a temporary directory");
    let (bin, data) = (dir(root.path(), "bin"), dir(root.path(), "data"));
    let program = file(&bin.join("rdlt-connector-x"));
    let leases = Leases::default();
    drop(
        Asked::under(&data)
            .running(&program)
            .taken(&leases)
            .expect("one name, beside"),
    );
    std::fs::hard_link(&program, data.join("alias")).expect("a second name");
    let refused = Asked::under(&data)
        .running(&program)
        .taken(&leases)
        .expect_err("a second name");
    assert_eq!(refused, SandboxError::Guarded { path: data.clone() });
    assert_eq!(refused.code(), "grant_root_guarded");
    // A root that may only be read writes nothing.
    let reading = Asked {
        roots: Roots {
            read: vec![data.clone()],
            write: Vec::new(),
        },
        ..Asked::default()
    };
    drop(reading.running(&program).taken(&leases).expect("read only"));
}

#[test]
fn no_root_on_its_file_system_may_be_written_where_the_launcher_has_a_second_name() {
    let root = tempfile::tempdir().expect("a temporary directory");
    let (bin, data) = (dir(root.path(), "bin"), dir(root.path(), "data"));
    let launcher = file(&bin.join("bwrap"));
    let leases = Leases::default();
    let launching = |root: &Path, launcher: &Path| Asked {
        guarded: guarded(Vec::new(), vec![launcher.to_owned()]),
        ..Asked::under(root)
    };
    drop(
        launching(&data, &launcher)
            .taken(&leases)
            .expect("one name, beside"),
    );
    // A directory above a launcher not there yet has names of its own, and is no launcher.
    dir(&bin, "inner");
    let absent = launching(&data, &bin.join("absent")).taken(&leases);
    drop(absent.expect("an absent launcher"));
    std::fs::hard_link(&launcher, data.join("alias")).expect("a second name");
    let refused = launching(&data, &launcher)
        .taken(&leases)
        .expect_err("a second name");
    assert_eq!(refused, SandboxError::Guarded { path: data.clone() });
    assert_eq!(refused.code(), "grant_root_guarded");
    // `/dev` is a file system of its own wherever these tests run.
    let other = launching(Path::new("/dev"), &launcher).taken(&leases);
    drop(other.expect("another file system"));
}

#[test]
fn a_program_with_a_second_name_is_not_written_through_another_file_system() {
    use std::os::unix::fs::MetadataExt as _;
    let root = tempfile::tempdir().expect("a temporary directory");
    let program = file(&dir(root.path(), "bin").join("rdlt-connector-x"));
    std::fs::hard_link(&program, root.path().join("alias")).expect("a second name");
    // `/dev` is a file system of its own wherever these tests run.
    let other = Path::new("/dev");
    let device = |path: &Path| std::fs::metadata(path).expect("it is there").dev();
    assert_ne!(device(other), device(root.path()));
    let leases = Leases::default();
    let running = Asked::default()
        .running(&program)
        .taken(&leases)
        .expect("runs");
    let writing = Asked::under(other).writing(other).taken(&leases);
    drop(writing.expect("another file system"));
    drop(running);
    let rooted = Asked::under(other).running(&program).taken(&leases);
    drop(rooted.expect("another file system"));
}

#[cfg(target_os = "linux")]
#[test]
fn a_grant_through_a_link_is_held_and_bound_as_what_it_led_to_when_it_was_taken() {
    use std::os::unix::fs::MetadataExt as _;
    let root = tempfile::tempdir().expect("a temporary directory");
    let (a, b, c) = (
        dir(root.path(), "a"),
        dir(root.path(), "b"),
        dir(root.path(), "c"),
    );
    let link = a.join("link");
    std::os::unix::fs::symlink(&b, &link).expect("a link");
    let leases = Leases::default();
    let held = Asked::under(root.path())
        .writing(&link)
        .taken(&leases)
        .expect("held as b");
    // What it led to is held: b, by any name, and not a, where the link is.
    assert_eq!(
        refused(&leases, &Asked::under(root.path()).writing(&b)),
        "grant_overlap"
    );
    drop(
        Asked::under(root.path())
            .writing(&a)
            .taken(&leases)
            .expect("a is free"),
    );
    // Retargeted, the link changes nothing of what is bound.
    std::fs::remove_file(&link).expect("unlinked");
    std::os::unix::fs::symlink(&c, &link).expect("retargeted");
    let [bound] = held.bound.as_slice() else {
        panic!("{:?}", held.bound);
    };
    assert!(bound.write);
    assert_eq!(bound.at, link);
    let identity = |metadata: std::fs::Metadata| (metadata.dev(), metadata.ino());
    let bound = identity(bound.file.metadata().expect("it is open"));
    assert_eq!(bound, identity(std::fs::metadata(&b).expect("b is there")));
}

#[test]
fn what_is_bound_reads_first_every_connectors_reads_before_its_own() {
    let root = tempfile::tempdir().expect("a temporary directory");
    let (by_all, read, write) = (
        dir(root.path(), "all"),
        dir(root.path(), "read"),
        dir(root.path(), "write"),
    );
    let mut asked = Asked::under(root.path()).writing(&write).reading(&read);
    asked.shared_reads.push(by_all.clone());
    let held = asked.taken(&Leases::default()).expect("held");
    let bound: Vec<(PathBuf, bool)> = held
        .bound
        .iter()
        .map(|bound| (bound.at.clone(), bound.write))
        .collect();
    assert_eq!(bound, [(by_all, false), (read, false), (write, true)]);
}

#[test]
fn a_chain_knows_what_lies_within_what() {
    let root = tempfile::tempdir().expect("a temporary directory");
    let inner = dir(root.path(), "a/inner");
    let chain = |path: &Path| Opened::at(path).expect("there").chain;
    let (top, a, inner, beside) = (
        chain(root.path()),
        chain(&root.path().join("a")),
        chain(&inner),
        chain(&dir(root.path(), "b")),
    );
    assert!(inner.within(&a) && inner.within(&top) && a.within(&a));
    assert!(!a.within(&inner) && !beside.within(&a));
    assert!(a.overlaps(&inner) && inner.overlaps(&a) && !beside.overlaps(&a));
    assert_eq!(inner.parent(), Some(a));
    assert_eq!(chain(Path::new("/")).parent(), None::<Chain>);
}

#[test]
fn the_nearest_of_a_path_is_the_directory_above_it_that_is_there_and_never_a_file() {
    let root = tempfile::tempdir().expect("a temporary directory");
    let (opened, there) = Opened::nearest(&root.path().join("absent/deeper")).expect("its nearest");
    assert!(!there);
    assert_eq!(opened.chain, Opened::at(root.path()).expect("there").chain);
    // A path beneath a file cannot come to be: it fails as it is, and no file stands for it.
    let plain = file(&root.path().join("plain"));
    let failed = Opened::nearest(&plain.join("inside")).expect_err("a file holds nothing");
    assert_eq!(failed.kind(), std::io::ErrorKind::NotADirectory, "{failed}");
}

#[cfg(target_os = "linux")]
#[test]
fn knowing_a_path_reads_nothing_of_it_nor_of_the_directories_above_it() {
    use std::os::unix::fs::PermissionsExt as _;
    if rustix::process::geteuid().is_root() {
        return;
    }
    let root = tempfile::tempdir().expect("a temporary directory");
    let shut = dir(root.path(), "shut");
    let (inner, unread) = (dir(&shut, "inner"), file(&shut.join("unread")));
    let set_mode = |path: &Path, mode: u32| {
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).expect("chmods");
    };
    // A file no one may read, in a directory no one may list.
    set_mode(&unread, 0o000);
    set_mode(&shut, 0o100);
    let known = [&inner, &unread].map(|path| Opened::at(path).map(|opened| opened.chain));
    set_mode(&shut, 0o700);
    set_mode(&unread, 0o600);
    let [inner, unread] = known.map(|chain| chain.expect("known"));
    let shut = Opened::at(&shut).expect("there").chain;
    assert_eq!(
        (inner.parent(), unread.parent()),
        (Some(shut.clone()), Some(shut))
    );
}

#[tokio::test(start_paused = true)]
async fn a_grant_only_connectors_told_to_stop_hold_is_held_once_they_release_it() {
    let root = tempfile::tempdir().expect("a temporary directory");
    let a = dir(root.path(), "a");
    let leases = Leases::default();
    let under = || Asked::under(root.path());
    let placed = under().writing(&a).taken(&leases).expect("a's grant");
    // Its placement is gone, and a connector spawned from it, told to stop, has yet to end.
    let connector = placed.holding();
    drop(placed);
    let reaped = Duration::from_millis(50);
    let ending = tokio::spawn(async move {
        tokio::time::sleep(reaped).await;
        drop(connector);
    });
    let started = Instant::now();
    let again = under()
        .writing(&a)
        .within(&leases, Duration::from_secs(60))
        .await;
    again.expect("held once the connector is reaped");
    assert_eq!(started.elapsed(), reaped, "held as soon as it is released");
    ending.await.expect("the connector ends");
}

#[tokio::test(start_paused = true)]
async fn a_grant_a_placement_holds_is_refused_without_waiting() {
    let root = tempfile::tempdir().expect("a temporary directory");
    let (a, b) = (dir(root.path(), "a"), dir(root.path(), "b"));
    let leases = Leases::default();
    let under = || Asked::under(root.path());
    // One placement is gone and its connector is ending; the other is there.
    let gone = under().writing(&a).taken(&leases).expect("a's grant");
    let ending = gone.holding();
    drop(gone);
    let placed = under().writing(&b).taken(&leases).expect("b's grant");
    let connector = placed.holding();
    let started = Instant::now();
    let refused = under()
        .writing(root.path())
        .within(&leases, Duration::from_secs(60))
        .await;
    assert_eq!(refused.expect_err("it overlaps").code(), "grant_overlap");
    assert_eq!(started.elapsed(), Duration::ZERO, "refused at once");
    drop((ending, placed, connector));
}

#[tokio::test(start_paused = true)]
async fn a_grant_connectors_told_to_stop_keep_past_the_wait_is_refused() {
    let root = tempfile::tempdir().expect("a temporary directory");
    let a = dir(root.path(), "a");
    let leases = Leases::default();
    let under = || Asked::under(root.path());
    let placed = under().writing(&a).taken(&leases).expect("a's grant");
    let connector = placed.holding();
    drop(placed);
    let patience = Duration::from_secs(5);
    let started = Instant::now();
    let refused = under().writing(&a).within(&leases, patience).await;
    assert_eq!(refused.expect_err("still held").code(), "grant_overlap");
    assert_eq!(started.elapsed(), patience, "refused once the wait is over");
    drop(connector);
}

#[tokio::test(start_paused = true)]
async fn of_two_claims_waiting_on_one_ending_lease_one_holds_it_and_the_other_is_refused() {
    let root = tempfile::tempdir().expect("a temporary directory");
    let a = dir(root.path(), "a");
    let leases = Leases::default();
    let under = || Asked::under(root.path());
    let placed = under().writing(&a).taken(&leases).expect("a's grant");
    let connector = placed.holding();
    drop(placed);
    let reaped = Duration::from_millis(50);
    let ending = tokio::spawn(async move {
        tokio::time::sleep(reaped).await;
        drop(connector);
    });
    let (first, second) = (under().writing(&a), under().writing(&a));
    let started = Instant::now();
    let patience = Duration::from_secs(60);
    let (first, second) = tokio::join!(
        first.within(&leases, patience),
        second.within(&leases, patience)
    );
    // Both wake at the release: one holds the grant, and the other meets its placement, which is
    // there, and is refused at once.
    let refused: Vec<&str> = [&first, &second]
        .into_iter()
        .filter_map(|taken| taken.as_ref().err().map(SandboxError::code))
        .collect();
    assert_eq!(refused, ["grant_overlap"], "{first:?} {second:?}");
    assert_eq!(started.elapsed(), reaped, "decided at the release");
    drop((first, second));
    ending.await.expect("the connector ends");
}

#[tokio::test(start_paused = true)]
async fn a_waiting_claim_cancelled_leaves_what_is_held_as_it_was() {
    let root = tempfile::tempdir().expect("a temporary directory");
    let a = dir(root.path(), "a");
    let leases = Leases::default();
    let under = || Asked::under(root.path());
    let placed = under().writing(&a).taken(&leases).expect("a's grant");
    let connector = placed.holding();
    drop(placed);
    let held = || {
        let held = leases.held.lock();
        held.iter().map(|held| held.id).collect::<Vec<_>>()
    };
    let before = held();
    let waiting = under().writing(&a);
    let cancelled = tokio::time::timeout(
        Duration::from_secs(1),
        waiting.within(&leases, Duration::from_secs(60)),
    )
    .await;
    assert!(cancelled.is_err(), "it was waiting when it was cancelled");
    assert_eq!(held(), before, "what is held is as it was");
    drop(connector);
    assert!(held().is_empty(), "the ending lease is released");
    let later = under()
        .writing(&a)
        .taken(&leases)
        .expect("a later claim is held");
    assert_eq!(held().len(), 1);
    drop(later);
}
