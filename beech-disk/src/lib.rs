//! Portable transaction scratch space, atomic publication, and external sorting.
mod worker;
pub use worker::WorkerPool;
mod output;
pub use output::{FileOutput, FileOutputOptions, ThreadPoolFileOutput};
mod kv;
mod merge;
mod pages;
pub use kv::{RedbScratchStore, ScratchStore};
pub use merge::IterMerger;
pub use pages::{PageStats, PageStore};
mod records;
mod sort;
pub use records::Spool;
pub use sort::{ExternalSort, SortLimits, SortedRuns};
use std::{
    fs::{self, File},
    io::{self, Write},
    path::Path,
    sync::Arc,
};
pub use tempfile::{NamedTempFile, TempDir};

/// Scratch files are removed when their last owner is dropped, including on error.
#[derive(Clone)]
pub struct Workspace(Arc<TempDir>);
impl Workspace {
    pub fn new() -> io::Result<Self> {
        Ok(Self(Arc::new(tempfile::tempdir()?)))
    }
    pub fn in_directory(directory: &Path) -> io::Result<Self> {
        Ok(Self(Arc::new(
            tempfile::Builder::new().prefix(".beech-stage-").tempdir_in(directory)?,
        )))
    }
    pub fn close(self) -> io::Result<()> {
        Arc::try_unwrap(self.0).map_err(|_| io::Error::other("scratch workspace still in use"))?.close()
    }
    /// Retain this directory after dropping the workspace and return its path.
    /// Fails while other workspace owners still exist, like `close`.
    pub fn keep(self) -> io::Result<std::path::PathBuf> {
        Ok(Arc::try_unwrap(self.0).map_err(|_| io::Error::other("scratch workspace still in use"))?.keep())
    }
    pub fn path(&self) -> &Path {
        self.0.path()
    }
    /// Write directly to a private staged filename without replacing an existing
    /// file. This is not atomic; the caller must not expose it during writing.
    /// Neither file contents nor the scratch directory are synced.
    /// To publish durably, use `install_file` and sync the destination directory
    /// before publishing any pointer to it. Failure cleans up partial writes.
    pub fn stage_file(
        &self,
        name: &str,
        write: impl FnOnce(&mut File) -> io::Result<()>,
    ) -> io::Result<()> {
        let mut components = Path::new(name).components();
        if !matches!(components.next(), Some(std::path::Component::Normal(_)))
            || components.next().is_some()
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "staged file requires a single filename",
            ));
        }
        let path = self.path().join(name);
        let mut file = fs::OpenOptions::new().write(true).create_new(true).open(&path)?;
        let result = write(&mut file);
        drop(file);
        if result.is_err() {
            fs::remove_file(path)?;
        }
        result
    }
    pub fn file(&self) -> io::Result<NamedTempFile> {
        NamedTempFile::new_in(self.path())
    }
}

/// Write and sync a temporary file, then atomically install it without replacement.
/// Returns AlreadyExists without touching the destination. Both names are on
/// the same filesystem. The temporary name is removed before the directory sync.
/// Windows uses a write-through rename in place of syncing the directory.
/// Cleanup or sync errors after linking can mean the destination was installed;
/// inspect it before retrying. Failed publication retains automatic cleanup.
pub fn atomic_write(path: &Path, write: impl FnOnce(&mut File) -> io::Result<()>) -> io::Result<()> {
    let parent = path.parent().filter(|p| !p.as_os_str().is_empty()).unwrap_or(Path::new("."));
    #[cfg(not(any(unix, windows)))]
    sync_directory(parent)?;
    let mut file = NamedTempFile::new_in(parent)?;
    write(file.as_file_mut())?;
    sync_for_publication(file.as_file(), file.path())?;
    #[cfg(windows)]
    return move_windows(file.path(), path, false);
    #[cfg(not(windows))]
    {
        fs::hard_link(file.path(), path)?;
        let cleanup = file.close();
        sync_directory(parent)?;
        cleanup
    }
}

/// Sync a staged file’s contents, then install it without replacing an existing destination.
/// Both paths must be on the same filesystem. Windows moves the staged file
/// with write-through. On Unix, sync the directory before publishing its pointer.
pub fn install_file(staged: &Path, destination: &Path) -> io::Result<()> {
    #[cfg(unix)]
    let file = File::open(staged)?;
    #[cfg(not(unix))]
    let file = fs::OpenOptions::new().read(true).write(true).open(staged)?;
    sync_for_publication(&file, staged)?;
    #[cfg(windows)]
    return move_windows(staged, destination, false);
    #[cfg(not(windows))]
    fs::hard_link(staged, destination)
}

/// Publish a batch of staged immutable objects on the same filesystem.
/// Existing regular files are trusted to contain the same object. On failure,
/// some objects may be installed; do not publish a root referencing this batch.
///
/// On macOS, fsync each object to the device cache, then use one full sync of
/// the destination directory to flush the batch to permanent storage. Objects
/// are moved with exclusive rename on macOS and Windows; other platforms retain hard links
/// and per-file durability sync. No object bytes are copied. Cross-filesystem
/// publication fails; there is no copy fallback.
pub fn install_files(staging: &Path, destination: &Path) -> io::Result<()> {
    for entry in fs::read_dir(staging)? {
        let entry = entry?;
        let target = destination.join(entry.file_name());
        #[cfg(target_os = "macos")]
        let result = {
            use std::os::fd::AsRawFd;
            let file = File::open(entry.path())?;
            // SAFETY: file owns a live descriptor for the duration of fsync.
            // Unlike Rust's sync_all on macOS, this does not issue F_FULLFSYNC.
            loop {
                if unsafe { libc::fsync(file.as_raw_fd()) } == 0 {
                    break;
                }
                let error = io::Error::last_os_error();
                if error.kind() != io::ErrorKind::Interrupted {
                    return Err(error);
                }
            }
            rename_exclusive(&entry.path(), &target)
        };
        #[cfg(not(target_os = "macos"))]
        let result = install_file(&entry.path(), &target);
        match result {
            Ok(()) => (),
            Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {
                if !fs::metadata(&target)?.is_file() {
                    return Err(error);
                }
            }
            Err(error) => return Err(error),
        }
    }
    // On macOS sync_all uses F_FULLFSYNC: persist directory entries and flush
    // all preceding object writes on this filesystem before publishing a root.
    #[cfg(not(windows))]
    return sync_directory(destination);
    #[cfg(windows)]
    Ok(())
}

#[cfg(target_os = "macos")]
fn rename_exclusive(from: &Path, to: &Path) -> io::Result<()> {
    use std::{ffi::CString, os::unix::ffi::OsStrExt};
    let from = CString::new(from.as_os_str().as_bytes())?;
    let to = CString::new(to.as_os_str().as_bytes())?;
    // SAFETY: both paths are live NUL-terminated strings. RENAME_EXCL prevents
    // replacement of an existing immutable object, including under a race.
    if unsafe { libc::renamex_np(from.as_ptr(), to.as_ptr(), libc::RENAME_EXCL) } == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

/// Atomically replace a pointer file after its referenced objects are installed.
/// Windows uses a write-through rename in place of syncing the directory.
/// A sync error after replacement is an ambiguous commit: inspect the pointer.
pub fn atomic_replace(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let parent = path.parent().filter(|p| !p.as_os_str().is_empty()).unwrap_or(Path::new("."));
    #[cfg(not(any(unix, windows)))]
    sync_directory(parent)?;
    let mut file = NamedTempFile::new_in(parent)?;
    file.write_all(bytes)?;
    sync_for_publication(file.as_file(), file.path())?;
    #[cfg(not(windows))]
    {
        file.persist(path).map_err(|e| e.error)?;
        sync_directory(parent)
    }
    #[cfg(windows)]
    move_windows(file.path(), path, true)
}

fn sync_for_publication(file: &File, path: &Path) -> io::Result<()> {
    #[cfg(not(windows))]
    let _ = path;
    #[cfg(windows)]
    {
        use windows_sys::Win32::Storage::FileSystem::{FILE_ATTRIBUTE_NORMAL, SetFileAttributesW};
        let path = windows_path(path)?;
        // SAFETY: path is a live NUL-terminated buffer. Clear tempfile's temporary
        // attribute before syncing and publishing, as tempfile::persist does.
        if unsafe { SetFileAttributesW(path.as_ptr(), FILE_ATTRIBUTE_NORMAL) } == 0 {
            return Err(io::Error::last_os_error());
        }
    }
    file.sync_all()
}

#[cfg(windows)]
fn windows_path(path: &Path) -> io::Result<Vec<u16>> {
    use std::os::windows::ffi::OsStrExt;
    let mut text: Vec<_> = path.as_os_str().encode_wide().collect();
    if text.contains(&0) {
        return Err(io::Error::new(io::ErrorKind::InvalidInput, "path contains NUL"));
    }
    text.push(0);
    Ok(text)
}

#[cfg(windows)]
fn move_windows(source: &Path, destination: &Path, replace: bool) -> io::Result<()> {
    use windows_sys::Win32::Storage::FileSystem::{
        MOVEFILE_REPLACE_EXISTING, MOVEFILE_WRITE_THROUGH, MoveFileExW,
    };
    let source = windows_path(source)?;
    let destination = windows_path(destination)?;
    // SAFETY: Both buffers are NUL-terminated and live throughout the call.
    let result = unsafe {
        MoveFileExW(
            source.as_ptr(),
            destination.as_ptr(),
            MOVEFILE_WRITE_THROUGH | if replace { MOVEFILE_REPLACE_EXISTING } else { 0 },
        )
    };
    if result == 0 { Err(io::Error::last_os_error()) } else { Ok(()) }
}

/// Sync directory entries. Returns `Unsupported` on platforms without an
/// implementation; success always means the directory sync completed.
pub fn sync_directory(path: &Path) -> io::Result<()> {
    #[cfg(unix)]
    {
        File::open(path)?.sync_all()
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "directory sync is not implemented on this platform",
        ))
    }
}

/// An exclusive advisory lock; the file must never be unlinked while in use.
pub fn lock(path: &Path) -> io::Result<File> {
    let file = fs::OpenOptions::new().read(true).write(true).create(true).truncate(false).open(path)?;
    file.try_lock().map_err(io::Error::other)?;
    Ok(file)
}
/// Read at an explicit offset without sharing an iterator's logical cursor.
/// Supports Unix and Windows; other platforms return Unsupported.
pub fn read_at(file: &File, bytes: &mut [u8], offset: u64) -> io::Result<usize> {
    #[cfg(unix)]
    {
        std::os::unix::fs::FileExt::read_at(file, bytes, offset)
    }
    #[cfg(windows)]
    {
        std::os::windows::fs::FileExt::seek_read(file, bytes, offset)
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = (file, bytes, offset);
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "positional file reads require Unix or Windows",
        ))
    }
}

#[cfg(test)]
mod tests;
