//! The lists of file names that are used to copy a tree of files in parts.
//!
//! The node that has the data walks the tree of a volume once per pass and writes one list of names
//! per part. Each part is one run of rsync. The sender of that rsync reads its list and does not
//! walk the tree. The names are put on the lists like this:
//!
//! - A regular file goes to the part that has the smallest total size so far.
//! - A file with more than one hard link goes to the part where the first of its links went. rsync
//!   keeps hard links only between the files of one run.
//! - Everything else (directories, symbolic links, devices, sockets) goes to the first list.
//!
//! The walk never follows a symbolic link. This is also true when a directory is replaced with a
//! symbolic link during the walk. The lists do not depend on a backend: the caller names the
//! directory where they are stored, and they are removed when the [`Lists`] value is dropped.

use std::collections::HashMap;
use std::ffi::{OsStr, OsString};
use std::fs;
use std::io::{self, Write};
use std::os::fd::OwnedFd;
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::DirBuilderExt;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};

use rustix::fs::{AtFlags, Dir, FileType, Mode, OFlags, open, openat, statat};
use rustix::io::Errno;

/// What one file adds to the load of a part, in addition to its size in bytes. Without it, a part
/// with a million empty files would count as a part with nothing to do.
const ENTRY: u64 = 4 << 10;

/// The lists of one pass. They are stored in a directory of their own.
#[derive(Debug)]
pub struct Lists {
    directory: PathBuf,
    parts: u32,
}

impl Lists {
    /// Returns how many parts have something to copy. This is never more than the number of parts
    /// that was asked for.
    pub fn parts(&self) -> u32 {
        self.parts
    }

    /// Returns the path of the list of `part`. Parts are numbered from 1. Returns `None` when the
    /// pass has no such part.
    pub fn list(&self, part: u32) -> Option<PathBuf> {
        (1..=self.parts).contains(&part).then(|| self.directory.join(part.to_string()))
    }
}

impl Drop for Lists {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.directory);
    }
}

fn stopped() -> io::Error {
    io::Error::new(io::ErrorKind::Interrupted, "the walk of the tree was stopped")
}

/// A directory that the walk is in. It is held open. `inside` are the names of its subdirectories
/// that are not walked yet.
struct Open {
    directory: OwnedFd,
    relative: PathBuf,
    inside: Vec<OsString>,
}

/// Returns true for the errors that the walk skips. They happen because the tree is in use and
/// changes during the walk: an entry was deleted, or a directory is not a directory any more. A
/// symbolic link that was put in the place of a directory is not followed.
fn changed(error: Errno) -> bool {
    matches!(error, Errno::NOENT | Errno::NOTDIR | Errno::LOOP)
}

/// Walks the tree at `root` and writes its names into at most `parts` lists in the new directory
/// `into/name`. The names are relative to `root`, and each name ends with a zero byte. Fails with
/// `Interrupted` when `stop` becomes true during the walk.
///
/// The walk opens every directory by its name in its parent directory, which is held open, and
/// never through a symbolic link. So the walk stays inside the tree, whatever happens to the tree
/// during the walk. A directory that is deleted during the walk is skipped.
pub fn walk(root: &Path, into: &Path, name: &str, parts: u32, stop: &AtomicBool) -> io::Result<Lists> {
    let parts = parts.max(1);
    fs::DirBuilder::new().recursive(true).mode(0o700).create(into)?;
    let directory = into.join(name);
    fs::DirBuilder::new().mode(0o700).create(&directory)?;
    // From here on, dropping `lists` removes everything that was written, also when the walk fails.
    let mut lists = Lists { directory, parts };
    let mut files = Vec::with_capacity(parts as usize);
    for part in 1..=parts {
        let path = lists.directory.join(part.to_string());
        files.push(io::BufWriter::new(fs::File::create(path)?));
    }
    let mut load = vec![0u64; parts as usize];
    let mut linked: HashMap<(u64, u64), usize> = HashMap::new();
    let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC;
    // Writes the names of one directory to the lists and returns the names of its subdirectories.
    let mut list = |directory: &OwnedFd, relative: &Path| -> io::Result<Vec<OsString>> {
        let mut inside = Vec::new();
        for entry in Dir::read_from(directory)? {
            if stop.load(Ordering::Relaxed) {
                return Err(stopped());
            }
            let entry = entry?;
            let entry = entry.file_name();
            if matches!(entry.to_bytes(), b"." | b"..") {
                continue;
            }
            // The status of the entry itself: a symbolic link is not followed.
            let status = match statat(directory, entry, AtFlags::SYMLINK_NOFOLLOW) {
                Ok(status) => status,
                Err(gone) if changed(gone) => continue,
                Err(error) => return Err(error.into()),
            };
            let entry = OsStr::from_bytes(entry.to_bytes());
            let kind = FileType::from_raw_mode(status.st_mode);
            let part = if kind == FileType::RegularFile {
                let least = || (0..load.len()).min_by_key(|part| load[*part]).unwrap_or(0);
                let part = match status.st_nlink {
                    0 | 1 => least(),
                    _ => *linked.entry((status.st_dev, status.st_ino)).or_insert_with(least),
                };
                load[part] += status.st_size.max(0) as u64 + ENTRY;
                part
            } else {
                0
            };
            files[part].write_all(relative.join(entry).as_os_str().as_bytes())?;
            files[part].write_all(&[0])?;
            if kind == FileType::Directory {
                inside.push(entry.to_os_string());
            }
        }
        Ok(inside)
    };
    let top = open(root, flags, Mode::empty())?;
    let inside = list(&top, Path::new(""))?;
    // The number of directories that are open at the same time is at most the depth of the tree.
    let mut walking = vec![Open { directory: top, relative: PathBuf::new(), inside }];
    while let Some(at) = walking.last_mut() {
        let Some(next) = at.inside.pop() else {
            walking.pop();
            continue;
        };
        let relative = at.relative.join(&next);
        let directory = match openat(&at.directory, &next, flags | OFlags::NOFOLLOW, Mode::empty()) {
            Ok(directory) => directory,
            Err(gone) if changed(gone) => continue,
            Err(error) => return Err(error.into()),
        };
        let inside = list(&directory, &relative)?;
        walking.push(Open { directory, relative, inside });
    }
    drop(list);
    for file in &mut files {
        file.flush()?;
    }
    // A file goes to the part with the smallest load, and to the first such part when several are
    // equal. So the parts that got a file are the first ones, and their count is the number of
    // parts.
    lists.parts = (load.iter().filter(|load| **load > 0).count() as u32).max(1);
    Ok(lists)
}

/// Removes `directory` with the lists that a process that no longer runs left in it. A directory
/// that does not exist is not an error.
pub fn sweep(directory: &Path) -> io::Result<()> {
    match fs::remove_dir_all(directory) {
        Err(error) if error.kind() != io::ErrorKind::NotFound => Err(error),
        _ => Ok(()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeSet;

    struct Scratch(PathBuf);

    impl Scratch {
        fn new(test: &str) -> Self {
            let path = std::env::temp_dir().join(format!("local-path-csi-tree-{}-{test}", std::process::id()));
            let _ = fs::remove_dir_all(&path);
            fs::create_dir_all(path.join("root")).unwrap();
            Self(path)
        }

        fn root(&self) -> PathBuf {
            self.0.join("root")
        }

        fn lists(&self) -> PathBuf {
            self.0.join("lists")
        }

        fn file(&self, name: &str, size: usize) {
            let path = self.root().join(name);
            fs::create_dir_all(path.parent().unwrap()).unwrap();
            fs::write(path, vec![7u8; size]).unwrap();
        }
    }

    impl Drop for Scratch {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    /// Returns the names on the list of `part`.
    fn names(lists: &Lists, part: u32) -> BTreeSet<Vec<u8>> {
        let text = fs::read(lists.list(part).unwrap()).unwrap();
        assert!(text.is_empty() || text.ends_with(&[0]), "every name is ended");
        text.split(|byte| *byte == 0).filter(|name| !name.is_empty()).map(<[u8]>::to_vec).collect()
    }

    fn set(names: &[&str]) -> BTreeSet<Vec<u8>> {
        names.iter().map(|name| name.as_bytes().to_vec()).collect()
    }

    fn walked(scratch: &Scratch, parts: u32) -> Lists {
        walk(&scratch.root(), &scratch.lists(), "pass", parts, &AtomicBool::new(false)).unwrap()
    }

    #[test]
    fn every_name_of_a_tree_is_on_exactly_one_list() {
        let scratch = Scratch::new("every");
        for (name, size) in [("a/one", 100), ("a/b/two", 3000), ("three", 50_000), ("c/four", 7), ("five", 0)] {
            scratch.file(name, size);
        }
        fs::create_dir_all(scratch.root().join("empty/deeper")).unwrap();
        std::os::unix::fs::symlink("/etc", scratch.root().join("a/link")).unwrap();
        let lists = walked(&scratch, 3);
        assert_eq!(lists.parts(), 3);
        let all: Vec<BTreeSet<Vec<u8>>> = (1..=3).map(|part| names(&lists, part)).collect();
        let mut seen = BTreeSet::new();
        for list in &all {
            for name in list {
                assert!(seen.insert(name.clone()), "{} is on two lists", String::from_utf8_lossy(name));
            }
        }
        let everything =
            ["a", "a/b", "a/link", "c", "empty", "empty/deeper", "a/one", "a/b/two", "three", "c/four", "five"];
        assert_eq!(seen, set(&everything));
        // Everything that is not a regular file is on the first list. A symbolic link is listed as
        // a name, and its target is not listed.
        for name in ["a", "a/b", "a/link", "c", "empty", "empty/deeper"] {
            assert!(all[0].contains(name.as_bytes()), "{name} is not on the first list");
        }
        assert!(!seen.iter().any(|name| name.starts_with(b"a/link/")), "the link was followed");
    }

    #[test]
    fn files_are_dealt_out_by_size() {
        let scratch = Scratch::new("size");
        scratch.file("huge", 10 << 20);
        for number in 0..10 {
            scratch.file(&format!("small-{number}"), 1 << 20);
        }
        let lists = walked(&scratch, 2);
        assert_eq!(lists.parts(), 2);
        let bytes = |part: u32| -> u64 {
            names(&lists, part)
                .iter()
                .map(|name| fs::metadata(scratch.root().join(OsStr::from_bytes(name))).unwrap().len())
                .sum()
        };
        let (first, second) = (bytes(1), bytes(2));
        assert_eq!(first + second, 20 << 20);
        // Each file went to the part with the smallest load so far. So the parts never differ by
        // more than the largest file, at whatever point of the walk that file came.
        let slack = 11 * ENTRY;
        assert!(first.abs_diff(second) <= (10 << 20) + slack, "{first} and {second} are far apart");
        assert!(first.min(second) >= 5 << 20, "the small files were not shared: {first} and {second}");
    }

    #[test]
    fn links_of_one_file_are_on_one_list() {
        let scratch = Scratch::new("links");
        for number in 0..8 {
            scratch.file(&format!("d{number}/file"), 4096);
            fs::hard_link(
                scratch.root().join(format!("d{number}/file")),
                scratch.root().join(format!("link-{number}")),
            )
            .unwrap();
        }
        let lists = walked(&scratch, 4);
        for part in 1..=lists.parts() {
            let list = names(&lists, part);
            for number in 0..8 {
                let (file, link) = (format!("d{number}/file"), format!("link-{number}"));
                assert_eq!(list.contains(file.as_bytes()), list.contains(link.as_bytes()), "{file} on part {part}");
            }
        }
    }

    #[test]
    fn name_that_is_no_text_is_listed_as_it_is() {
        let scratch = Scratch::new("bytes");
        let odd = OsStr::from_bytes(b"caf\xe9\nline");
        fs::write(scratch.root().join(odd), "x").unwrap();
        let lists = walked(&scratch, 1);
        assert_eq!(names(&lists, 1), BTreeSet::from([b"caf\xe9\nline".to_vec()]));
    }

    #[test]
    fn tree_with_fewer_files_than_parts_gives_fewer_parts() {
        let scratch = Scratch::new("few");
        scratch.file("one", 10);
        scratch.file("two", 10);
        let lists = walked(&scratch, 8);
        assert_eq!(lists.parts(), 2);
        assert!(lists.list(2).is_some());
        assert_eq!(lists.list(3), None, "a part that was not planned has no list");
        assert_eq!(lists.list(0), None);

        let empty = Scratch::new("none");
        let lists = walked(&empty, 4);
        assert_eq!(lists.parts(), 1, "a tree with nothing in it is one part with nothing on its list");
        assert!(names(&lists, 1).is_empty());
    }

    #[test]
    fn lists_are_gone_with_the_pass_and_with_a_walk_that_was_stopped() {
        let scratch = Scratch::new("gone");
        scratch.file("one", 10);
        let lists = walked(&scratch, 2);
        let kept = scratch.lists().join("pass");
        assert!(kept.is_dir());
        drop(lists);
        assert!(!kept.exists());

        let stopped = walk(&scratch.root(), &scratch.lists(), "other", 2, &AtomicBool::new(true)).unwrap_err();
        assert_eq!(stopped.kind(), io::ErrorKind::Interrupted);
        assert!(!scratch.lists().join("other").exists(), "nothing is left of a walk that was stopped");

        let _left = walked(&scratch, 2);
        sweep(&scratch.lists()).unwrap();
        assert!(!scratch.lists().exists());
        sweep(&scratch.lists()).unwrap();
    }

    #[test]
    fn walk_does_not_leave_the_tree_by_a_link_whatever_it_is_called_through() {
        let scratch = Scratch::new("stay");
        let outside = scratch.0.join("outside");
        fs::create_dir_all(outside.join("inner")).unwrap();
        fs::write(outside.join("inner/secret"), "of the node").unwrap();
        scratch.file("d/own", 10);
        // Two symbolic links to directories outside the tree: one inside a directory of the tree,
        // and one in its root.
        std::os::unix::fs::symlink(&outside, scratch.root().join("d/away")).unwrap();
        std::os::unix::fs::symlink(outside.join("inner"), scratch.root().join("straight")).unwrap();
        let lists = walked(&scratch, 2);
        let all: BTreeSet<Vec<u8>> = (1..=lists.parts()).flat_map(|part| names(&lists, part)).collect();
        assert_eq!(all, set(&["d", "d/own", "d/away", "straight"]));
    }
}
