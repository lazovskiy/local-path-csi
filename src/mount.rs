//! Mounts of volumes at the paths that the kubelet gives to pods: bind mounts of volume
//! directories, and mounts of the filesystems of volumes that are block devices.

use std::io;
use std::path::Path;

use rustix::io::Errno;
use rustix::mount::{MountFlags, UnmountFlags};

/// Bind-mounts the directory `source` onto the directory `target`. When the function returns, the
/// mount either exists exactly as requested or does not exist.
pub fn bind(source: &Path, target: &Path, read_only: bool) -> io::Result<()> {
    bind_in_steps(
        read_only,
        || Ok(rustix::mount::mount_bind(source, target)?),
        || set_read_only(target, true),
        || unmount(target),
    )
}

/// Runs the steps of a bind mount. The kernel ignores MS_RDONLY on the bind itself, so a read-only
/// mount takes two calls: `bind` and `protect`. The second call may fail, and the mount of the
/// first call is then writable. If it stayed, the next call that finds the path mounted would take
/// it for the requested mount. So `undo` removes it.
fn bind_in_steps(
    read_only: bool,
    bind: impl FnOnce() -> io::Result<()>,
    protect: impl FnOnce() -> io::Result<()>,
    undo: impl FnOnce() -> io::Result<()>,
) -> io::Result<()> {
    bind()?;
    if !read_only {
        return Ok(());
    }
    let Err(error) = protect() else { return Ok(()) };
    match undo() {
        Ok(()) => Err(error),
        Err(left) => Err(io::Error::other(format!("{error}; the writable mount could not be removed either: {left}"))),
    }
}

/// Makes the bind mount at `target` read-only, or writable again.
pub fn set_read_only(target: &Path, read_only: bool) -> io::Result<()> {
    let protection = if read_only { MountFlags::RDONLY } else { MountFlags::empty() };
    // A remount of a bind mount takes no options of the filesystem.
    Ok(rustix::mount::mount_remount(target, MountFlags::BIND | protection, "")?)
}

/// Mount options in the form the kernel takes them: the options of a mount point as flags, the
/// options of the filesystem as text.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Options {
    /// The options that apply to one mount point of a filesystem: `noatime`, `nodev` and similar.
    pub flags: MountFlags,
    /// The options that are passed to the filesystem, separated by commas. They apply to every
    /// mount point of the filesystem, and the first mount decides them.
    pub data: String,
    /// Whether `ro` was among the options.
    pub read_only: bool,
}

impl Default for Options {
    fn default() -> Self {
        Self { flags: MountFlags::empty(), data: String::new(), read_only: false }
    }
}

/// Splits mount options the way `mount(8)` does. The kernel takes the options of a mount point as
/// flags and does not know their names.
pub fn options<S: AsRef<str>>(options: &[S]) -> Options {
    let mut sorted = Options::default();
    let mut data: Vec<&str> = Vec::new();
    // One entry of the list may contain several options: `mountOptions: ["noatime,nodiratime"]`.
    for option in options.iter().flat_map(|entry| entry.as_ref().split(',')).filter(|option| !option.is_empty()) {
        let (flag, set) = match option {
            "ro" => {
                sorted.read_only = true;
                continue;
            }
            "rw" => {
                sorted.read_only = false;
                continue;
            }
            "defaults" => continue,
            "noatime" => (MountFlags::NOATIME, true),
            "atime" => (MountFlags::NOATIME, false),
            "nodiratime" => (MountFlags::NODIRATIME, true),
            "diratime" => (MountFlags::NODIRATIME, false),
            "relatime" => (MountFlags::RELATIME, true),
            "norelatime" => (MountFlags::RELATIME, false),
            "strictatime" => (MountFlags::STRICTATIME, true),
            "nostrictatime" => (MountFlags::STRICTATIME, false),
            "lazytime" => (MountFlags::LAZYTIME, true),
            "nolazytime" => (MountFlags::LAZYTIME, false),
            "nodev" => (MountFlags::NODEV, true),
            "dev" => (MountFlags::NODEV, false),
            "nosuid" => (MountFlags::NOSUID, true),
            "suid" => (MountFlags::NOSUID, false),
            "noexec" => (MountFlags::NOEXEC, true),
            "exec" => (MountFlags::NOEXEC, false),
            "sync" => (MountFlags::SYNCHRONOUS, true),
            "async" => (MountFlags::SYNCHRONOUS, false),
            "dirsync" => (MountFlags::DIRSYNC, true),
            other => {
                data.push(other);
                continue;
            }
        };
        sorted.flags.set(flag, set);
    }
    sorted.data = data.join(",");
    sorted
}

/// Mounts the filesystem of `device` at the directory `target`. The mount is writable unless the
/// flags of `options` say otherwise. The filesystem may already be mounted elsewhere. The new mount
/// then shows the same filesystem, and the kernel ignores `options.data`.
pub fn filesystem(device: &Path, target: &Path, fs_type: &str, options: &Options) -> io::Result<()> {
    let data = std::ffi::CString::new(options.data.as_str())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "a mount option has a zero byte in it"))?;
    Ok(rustix::mount::mount(device, target, fs_type, options.flags, data.as_c_str())?)
}

/// Makes the mount at `target` read-only, or writable again. `flags` are its other options: a
/// remount sets all of them anew. The other mounts of the filesystem do not change.
pub fn protect(target: &Path, flags: MountFlags, read_only: bool) -> io::Result<()> {
    let protection = if read_only { MountFlags::RDONLY } else { MountFlags::empty() };
    Ok(rustix::mount::mount_remount(target, MountFlags::BIND | flags | protection, "")?)
}

/// Unmounts `target`. A path that is not mounted, or does not exist, counts as unmounted.
pub fn unmount(target: &Path) -> io::Result<()> {
    match rustix::mount::unmount(target, UnmountFlags::empty()) {
        Ok(()) | Err(Errno::INVAL | Errno::NOENT) => Ok(()),
        Err(error) => Err(error.into()),
    }
}

#[cfg(test)]
mod tests {
    use std::cell::RefCell;

    use super::*;

    /// Runs the steps of a bind mount. The second step returns `protected`, and the step that
    /// removes the mount returns `undone`. Returns the result and the names of the steps that ran.
    fn steps(
        read_only: bool,
        protected: io::Result<()>,
        undone: io::Result<()>,
    ) -> (io::Result<()>, Vec<&'static str>) {
        let taken = RefCell::new(Vec::new());
        let step = |name: &'static str, result: io::Result<()>| {
            let taken = &taken;
            move || {
                taken.borrow_mut().push(name);
                result
            }
        };
        let result = bind_in_steps(read_only, step("bind", Ok(())), step("protect", protected), step("undo", undone));
        (result, taken.into_inner())
    }

    fn refused() -> io::Result<()> {
        Err(io::Error::from_raw_os_error(libc::EPERM))
    }

    #[test]
    fn mount_that_could_not_be_made_read_only_is_not_left_writable() {
        let (result, taken) = steps(true, refused(), Ok(()));
        assert_eq!(result.unwrap_err().raw_os_error(), Some(libc::EPERM), "the error is the one of the remount");
        assert_eq!(taken, ["bind", "protect", "undo"]);

        // When the mount cannot be removed either, nothing more can be done: the error has both
        // reasons.
        let (result, taken) = steps(true, refused(), Err(io::Error::from_raw_os_error(libc::EBUSY)));
        let error = result.unwrap_err().to_string();
        assert!(error.contains("could not be removed"), "{error}");
        assert_eq!(taken, ["bind", "protect", "undo"]);
    }

    #[test]
    fn options_of_a_mount_point_become_flags_and_the_rest_goes_to_the_filesystem() {
        let sorted = options(&["noatime", "discard", "nodev,nosuid", "commit=30", "defaults", ""]);
        assert_eq!(sorted.flags, MountFlags::NOATIME | MountFlags::NODEV | MountFlags::NOSUID);
        assert_eq!(sorted.data, "discard,commit=30");
        assert!(!sorted.read_only);

        // When two options contradict each other, the later one wins, as with mount(8).
        assert_eq!(options(&["noatime", "atime"]).flags, MountFlags::empty());
        assert!(options(&["rw", "ro"]).read_only);
        assert!(!options(&["ro", "rw"]).read_only);
        assert_eq!(options::<&str>(&[]), Options::default());
    }

    #[test]
    fn mount_that_is_as_it_was_asked_for_is_left_in_place() {
        let (result, taken) = steps(true, Ok(()), Ok(()));
        assert!(result.is_ok());
        assert_eq!(taken, ["bind", "protect"]);
        let (result, taken) = steps(false, refused(), Ok(()));
        assert!(result.is_ok());
        assert_eq!(taken, ["bind"], "a writable mount takes one step");
    }
}
