//! Immutable, checksummed batches are authoritative; checkpoints are disposable.
use crate::{
    json::write_wire_json,
    state::{validate_record, IdentityKey, RetainedDocument, State},
    Result, MAX_BATCH_DOCUMENTS,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashSet},
    fs::{self, File, OpenOptions},
    io::{BufReader, BufWriter, Read, Seek, SeekFrom, Write},
    path::{Path, PathBuf},
};
use uuid::Uuid;

const LOG_MAGIC: &[u8; 8] = b"FOLDLOG2";
const LEGACY_LOG_MAGIC: &[u8; 8] = b"FOLDLOG1";
const LOCK_MAGIC: &[u8; 9] = b"FOLDLOCK2";
const CACHE_MAGIC: &[u8; 8] = b"FOLDCAC1";
const FRAME_MAGIC: &[u8; 4] = b"BAT2";
const LEGACY_FRAME_MAGIC: &[u8; 4] = b"BAT1";
const HEADER_SIZE: u64 = 56;
const FRAME_HEADER: usize = 84;
const LEGACY_FRAME_HEADER: usize = 52;
const CACHE_HEADER: u64 = 48;
const IO_BUF_CAPACITY: usize = 65_536;
const SLICE_LOAD_LIMIT: u64 = 64 * 1024 * 1024;
pub const MAX_FRAME_BYTES: usize = 8 * 1024 * 1024;
pub const MAX_CACHE_BYTES: u64 = 1024 * 1024 * 1024;

#[derive(Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Batch {
    pub documents: Vec<RetainedDocument>,
}

#[derive(Serialize)]
struct BatchRef<'a> {
    documents: &'a [&'a RetainedDocument],
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Checkpoint<StateData = State> {
    pub format: u32,
    pub database_id: String,
    pub module_sha256: String,
    pub offset: u64,
    pub prefix: [u8; 32],
    pub batches: u64,
    pub state: StateData,
}

pub(crate) struct Disk {
    file: File,
    _lock: Option<File>,
    path: PathBuf,
    pub database_id: String,
    pub offset: u64,
    pub prefix: [u8; 32],
    pub batches: u64,
    pub poisoned: bool,
    legacy: bool,
    read_only_handle: bool,
    // A migration writes here; `path` appears only once every batch is copied.
    staging: Option<PathBuf>,
}

pub(crate) enum Storage {
    Memory { batches: Vec<Batch> },
    Disk(Disk),
}

fn error(error: impl std::fmt::Display) -> String {
    format!("Native storage: {error}")
}

pub(crate) fn sibling(path: &Path, suffix: &str) -> PathBuf {
    let mut name = path.as_os_str().to_owned();
    name.push(suffix);
    name.into()
}

fn validate_primary_path(path: &Path) -> Result<()> {
    let name = path
        .file_name()
        .ok_or("A database path must name a file")?
        .to_string_lossy()
        .to_ascii_lowercase();
    if name.ends_with(".cache") || name.contains(".cache.") || name.ends_with(".lock") {
        return Err("Database filenames ending in .cache/.lock or containing .cache. are reserved for native sidecars".into());
    }
    Ok(())
}

fn validate_sidecar(path: &Path) -> Result<()> {
    match fs::symlink_metadata(path) {
        Ok(metadata) => {
            if !metadata.is_file() || metadata.file_type().is_symlink() {
                return Err(
                    "Native cache path must be a regular file, not a symbolic link or directory"
                        .into(),
                );
            }
            let mut magic = [0; 8];
            let mut file = File::open(path).map_err(error)?;
            match file.read_exact(&mut magic) {
                Ok(()) if &magic == LOG_MAGIC || &magic == LEGACY_LOG_MAGIC => {
                    return Err("Native cache path contains an authoritative document log; refusing to replace it".into());
                }
                Ok(()) => {}
                Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => {}
                Err(e) => return Err(error(e)),
            }
            Ok(())
        }
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(e) => Err(error(e)),
    }
}

fn preserve_unrecognized_sidecar(path: &Path) -> Result<()> {
    let mut file = match File::open(path) {
        Ok(file) => file,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(e) => return Err(error(e)),
    };
    let mut magic = [0; 8];
    match file.read_exact(&mut magic) {
        Ok(()) if &magic == CACHE_MAGIC => return Ok(()),
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => {}
        Err(e) => return Err(error(e)),
    }
    drop(file);
    let preserved = sibling(path, &format!(".unrecognized.{}", Uuid::new_v4()));
    fs::rename(path, preserved).map_err(error)
}

// Test-only, per-thread failure injection runs the real file operations up to
// each durability boundary without exposing a mutable global production hook.
#[cfg(test)]
thread_local! {
    static FAILURE: std::cell::RefCell<Option<&'static str>> = const { std::cell::RefCell::new(None) };
    static FAILURE_DIRECTORY: std::cell::Cell<Option<PathBuf>> = const { std::cell::Cell::new(None) };
    static RECOVERY_SYNCS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

fn take_failure(name: &str) -> bool {
    #[cfg(test)]
    return FAILURE.with(|failure| {
        if failure
            .borrow()
            .as_ref()
            .is_some_and(|value| *value == name)
        {
            failure.replace(None);
            if let Some(directory) = FAILURE_DIRECTORY.take() {
                std::env::set_current_dir(directory).unwrap();
            }
            true
        } else {
            false
        }
    });
    #[cfg(not(test))]
    {
        let _ = name;
        false
    }
}

fn io_boundary(name: &str) -> Result<()> {
    if take_failure(name) {
        Err(format!("Native storage: injected {name} failure"))
    } else {
        Ok(())
    }
}

fn append_frame(file: &mut File, frame: &[u8]) -> Result<()> {
    if take_failure("append-short-write") || take_failure("append-disk-full") {
        // Leave a real partial frame, so recovery must prove that it preserves
        // the acknowledged prefix rather than merely retrying a no-op failure.
        file.write_all(&frame[..frame.len() / 2]).map_err(error)?;
        return Err("Native storage: injected short write or disk exhaustion".into());
    }
    file.write_all(frame).map_err(error)
}

fn sync_directory(path: &Path) -> Result<()> {
    // Unix fsync of the containing directory makes file creation/rename durable.
    // Windows sync_all flushes the file; opening directories is not portable.
    #[cfg(unix)]
    File::open(
        path.parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or(Path::new(".")),
    )
    .and_then(|file| file.sync_all())
    .map_err(error)?;
    Ok(())
}

fn header_version(id: Uuid, legacy: bool) -> Vec<u8> {
    let mut bytes = if legacy { LEGACY_LOG_MAGIC } else { LOG_MAGIC }.to_vec();
    bytes.extend(id.as_bytes());
    let checksum = Sha256::digest(&bytes);
    bytes.extend(checksum);
    bytes
}

/// Under exclusive ownership a fixed name lets the next writer replace a file
/// left by a killed process, instead of retaining one copy per interruption.
fn stale_files(path: &Path) -> [PathBuf; 2] {
    [
        sibling(path, ".cache.tmp"),
        sibling(path, ".cache.migration.tmp"),
    ]
}

fn remove_if_present(path: &Path) -> Result<()> {
    match fs::remove_file(path) {
        Err(e) if e.kind() != std::io::ErrorKind::NotFound => Err(error(e)),
        _ => Ok(()),
    }
}

/// Synced before the log changes, because an empty log beside a complete marker
/// is reported as data loss.
fn clear_lock_marker(lock: &mut File) -> Result<()> {
    lock.set_len(0).map_err(error)?;
    lock.sync_all().map_err(error)
}

fn write_lock_marker(lock: &mut File, path: &Path) -> Result<()> {
    lock.seek(SeekFrom::Start(0)).map_err(error)?;
    if take_failure("lock-marker-short-write") {
        lock.write_all(&LOCK_MAGIC[..4]).map_err(error)?;
        return Err("Native storage: injected incomplete lock marker".into());
    }
    lock.write_all(LOCK_MAGIC).map_err(error)?;
    lock.set_len(LOCK_MAGIC.len() as u64).map_err(error)?;
    lock.sync_all().map_err(error)?;
    sync_directory(path)
}

// The coordination and log locks must both be held throughout initialization.
//
// An incomplete lock marker records that initialization is in progress. Clear
// it first, and remove old frames before writing the new identity: a process
// killed at any step then leaves the old log, an empty file, or a partial
// header that the next open can recognize and restart. The caller writes the
// marker again once the header is durable.
fn write_new_header(
    file: &mut File,
    lock: Option<&mut File>,
    path: &Path,
) -> Result<(String, [u8; 32])> {
    if let Some(lock) = lock {
        clear_lock_marker(lock)?;
    }
    file.set_len(0).map_err(error)?;
    io_boundary("new-log-truncated")?;
    let id = Uuid::new_v4();
    let bytes = header_version(id, false);
    file.seek(SeekFrom::Start(0)).map_err(error)?;
    if take_failure("new-log-header-short-write") {
        file.write_all(&bytes[..bytes.len() / 2]).map_err(error)?;
        return Err("Native storage: injected incomplete log header".into());
    }
    file.write_all(&bytes).map_err(error)?;
    io_boundary("new-log-header-sync")?;
    file.sync_all().map_err(error)?;
    sync_directory(path)?;
    Ok((id.to_string(), Sha256::digest(bytes).into()))
}

fn chained(prefix: &[u8; 32], frame: &[u8]) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(prefix);
    digest.update(frame);
    digest.finalize().into()
}

fn chained_parts(prefix: &[u8; 32], head: &[u8], payload: &[u8]) -> [u8; 32] {
    let mut digest = Sha256::new();
    digest.update(prefix);
    digest.update(head);
    digest.update(payload);
    digest.finalize().into()
}

fn resolve_primary_path(requested: &Path) -> Result<PathBuf> {
    if requested.exists() {
        return fs::canonicalize(requested).map_err(error);
    }
    let mut current = requested.to_path_buf();
    for _ in 0..40 {
        let metadata = match fs::symlink_metadata(&current) {
            Ok(metadata) => metadata,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                // A new log has no inode to canonicalize yet. Pin its actual
                // parent now, including when a directory alias is retargeted.
                let name = current
                    .file_name()
                    .ok_or("A database path must name a file")?;
                let parent = current.parent().ok_or("Missing database directory")?;
                return Ok(fs::canonicalize(parent).map_err(error)?.join(name));
            }
            Err(e) => return Err(error(e)),
        };
        if !metadata.file_type().is_symlink() {
            return fs::canonicalize(&current).map_err(error);
        }
        let target = fs::read_link(&current).map_err(error)?;
        current = if target.is_absolute() {
            target
        } else {
            current
                .parent()
                .unwrap_or_else(|| Path::new("."))
                .join(target)
        };
        if current.exists() {
            return fs::canonicalize(&current).map_err(error);
        }
    }
    Err("Too many levels of symbolic links".into())
}

// Called with the migration's coordination lock still held, including when
// initialization itself failed and there is no complete header to inspect.
fn remove_created_destination(file: File, path: &Path) -> Result<()> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let created = file.metadata().map_err(error)?;
        let current = fs::symlink_metadata(path).map_err(error)?;
        if (created.dev(), created.ino()) != (current.dev(), current.ino()) {
            return Err("Migration destination was replaced, refusing to remove it".into());
        }
    }
    // On Windows an exclusive share mode prevents rename or replacement until
    // the creating handle is closed. Unix keeps the inode open through unlink.
    #[cfg(not(unix))]
    drop(file);
    fs::remove_file(path).map_err(error)?;
    sync_directory(path)
}

impl Storage {
    pub fn open_with_options(path: &str, reset: bool) -> Result<Self> {
        if path == ":memory:" {
            return Ok(Self::Memory {
                batches: Vec::new(),
            });
        }
        let requested = std::path::absolute(path).map_err(error)?;
        Self::open_mode(&requested, reset, false, false)
    }

    fn open_mode(
        requested: &Path,
        reset: bool,
        create_new: bool,
        migration_source: bool,
    ) -> Result<Self> {
        if !requested.is_absolute() {
            return Err("Database path must resolve to an absolute path".into());
        }
        if !migration_source {
            validate_primary_path(requested)?;
        }
        // A symbolic alias must use its target's sidecars and reservation policy.
        // Actual inode locking below additionally protects hard-link aliases.
        let path = resolve_primary_path(requested)?;
        if !migration_source {
            validate_primary_path(&path)?;
        }
        if create_new
            && (fs::symlink_metadata(requested).is_ok() || fs::symlink_metadata(&path).is_ok())
        {
            return Err("Migration destination already exists".into());
        }
        let lock_path = sibling(&path, ".lock");
        let lock_metadata = fs::symlink_metadata(&lock_path);
        if lock_metadata
            .as_ref()
            .is_ok_and(|m| m.file_type().is_symlink())
        {
            return Err("Native lock path must not be a symbolic link".into());
        }
        let lock_existed = lock_metadata.is_ok();
        let validate_lock_marker = |handle: &mut File| -> Result<usize> {
            let lock_size = handle.metadata().map_err(error)?.len();
            if lock_size > LOCK_MAGIC.len() as u64 {
                return Err("Native lock path contains an unrelated file".into());
            }
            let mut lock_bytes = vec![0; lock_size as usize];
            handle.read_exact(&mut lock_bytes).map_err(error)?;
            if !LOCK_MAGIC.starts_with(&lock_bytes) {
                return Err("Native lock path contains an unrelated file".into());
            }
            Ok(lock_bytes.len())
        };
        let (mut lock, mut lock_bytes_len, writable_lock, deferred_lock_err) =
            match OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(false)
                .open(&lock_path)
            {
                Ok(mut handle) => {
                    handle.try_lock().map_err(|e| {
                        format!("Native storage is already open or cannot be locked: {e}")
                    })?;
                    let len = validate_lock_marker(&mut handle)?;
                    (Some(handle), len, true, None)
                }
                Err(lock_err)
                    if !reset
                        && !create_new
                        && matches!(
                            lock_err.kind(),
                            std::io::ErrorKind::PermissionDenied
                                | std::io::ErrorKind::ReadOnlyFilesystem
                        ) =>
                {
                    match File::open(&lock_path) {
                        Ok(mut handle) => {
                            handle
                                .try_lock()
                                .or_else(|_| handle.try_lock_shared())
                                .map_err(|e| {
                                    format!(
                                        "Native storage is already open or cannot be locked: {e}"
                                    )
                                })?;
                            let len = validate_lock_marker(&mut handle)?;
                            (Some(handle), len, false, Some(error(lock_err)))
                        }
                        Err(open_err) if open_err.kind() == std::io::ErrorKind::NotFound => {
                            (None, LOCK_MAGIC.len(), false, Some(error(lock_err)))
                        }
                        Err(_) => return Err(error(lock_err)),
                    }
                }
                Err(lock_err) => return Err(error(lock_err)),
            };
        // A legacy primary named `<other>.cache` must never be treated as a
        // disposable accelerator. Check even when that other primary is absent.
        validate_sidecar(&sibling(&path, ".cache"))?;
        let staging = create_new.then(|| sibling(&path, ".cache.migration.tmp"));
        if writable_lock && !migration_source {
            // No live process can own these: they are written only under this lock.
            for stale in stale_files(&path) {
                remove_if_present(&stale)?;
            }
        }
        let data_path = staging.as_deref().unwrap_or(&path);
        let log_existed = fs::symlink_metadata(data_path).is_ok();
        if !log_existed && writable_lock && !migration_source && lock_bytes_len > 0 {
            // The log was removed but its lock was kept. Clear the marker before
            // creating the file, or a crash here would look like an emptied log.
            clear_lock_marker(lock.as_mut().expect("writable lock handle"))?;
            lock_bytes_len = 0;
        }
        let mut options = OpenOptions::new();
        options.read(true).write(true).truncate(false);
        #[cfg(unix)]
        {
            use std::os::unix::fs::OpenOptionsExt;
            // Apply only on creation. Reopening must preserve existing modes.
            options.mode(0o600);
        }
        if create_new {
            options.create_new(true);
            #[cfg(windows)]
            {
                use std::os::windows::fs::OpenOptionsExt;
                options.share_mode(0);
            }
        } else {
            options.create(true);
        }
        let (mut file, read_only_handle) = if migration_source {
            (File::open(&path).map_err(error)?, true)
        } else {
            match options.open(data_path) {
                Ok(handle) => (handle, false),
                Err(write_err) if !reset && !create_new => match File::open(&path) {
                    Ok(handle) => (handle, true),
                    Err(_) => return Err(error(write_err)),
                },
                Err(write_err) => return Err(error(write_err)),
            }
        };
        let initialized = (|| -> Result<(String, [u8; 32], bool)> {
            if read_only_handle {
                file.try_lock()
                    .or_else(|_| file.try_lock_shared())
                    .map_err(|e| {
                        format!("Native storage is already open or cannot be locked: {e}")
                    })?;
            } else {
                file.try_lock().map_err(|e| {
                    format!("Native storage is already open or cannot be locked: {e}")
                })?;
            }
            let mut marker_complete = lock_bytes_len == LOCK_MAGIC.len();
            let length = file.metadata().map_err(error)?.len();
            if length == 0 && log_existed && lock_existed && marker_complete && !reset {
                return Err("Native log is empty, but its lock file shows that it was \
                            initialized. Restore the log from a backup, or reset the \
                            database to start over"
                    .into());
            }
            // The marker is completed only after a durable header. A partial
            // header beside an existing incomplete marker is therefore an
            // interrupted initialization, which cannot have accepted a batch.
            // Without that evidence a short file is a damaged log: report it.
            let interrupted = || -> Result<bool> {
                if !lock_existed || marker_complete || length >= HEADER_SIZE {
                    return Ok(false);
                }
                let mut partial = vec![0; length.min(8) as usize];
                (&file).seek(SeekFrom::Start(0)).map_err(error)?;
                (&file).read_exact(&mut partial).map_err(error)?;
                Ok(LOG_MAGIC.starts_with(&partial))
            };
            if !read_only_handle && (reset || length == 0 || interrupted()?) {
                // Keep both coordination and data inode locks for the entire reset.
                // A reset is explicitly destructive; I/O failure is reported rather
                // than hidden, and the stable lock inode is never removed.
                let marker = lock.as_mut().filter(|_| writable_lock);
                write_new_header(&mut file, marker, data_path)?;
                marker_complete = false;
            }
            let mut bytes = [0u8; HEADER_SIZE as usize];
            file.seek(SeekFrom::Start(0)).map_err(error)?;
            file.read_exact(&mut bytes)
                .map_err(|_| "Native log has an incomplete header".to_string())?;
            let legacy = &bytes[..8] == LEGACY_LOG_MAGIC;
            if (&bytes[..8] != LOG_MAGIC && !legacy)
                || Sha256::digest(&bytes[..24])[..] != bytes[24..]
            {
                return Err("Native log header is corrupt or uses an unsupported format".into());
            }
            if !writable_lock && !legacy && !migration_source {
                return Err(deferred_lock_err.unwrap_or_else(|| {
                    "Native log requires write access unless it is a read-only legacy FOLDLOG1 log"
                        .into()
                }));
            }
            if read_only_handle && !legacy && !migration_source {
                return Err(
                    "Native log requires write access unless it is a read-only legacy FOLDLOG1 log"
                        .into(),
                );
            }
            let id = Uuid::from_slice(&bytes[8..24]).map_err(error)?.to_string();
            let prefix: [u8; 32] = Sha256::digest(bytes).into();
            if writable_lock && !marker_complete {
                // Recover only a bounded known marker prefix, and only after
                // the primary file has been locked and its header validated.
                write_lock_marker(lock.as_mut().expect("writable lock handle"), &path)?;
            }
            Ok((id, prefix, legacy))
        })();
        let (id, prefix, legacy) = match initialized {
            Ok(metadata) => metadata,
            Err(failure) => {
                if create_new {
                    // `create_new` proved this file belongs to this migration;
                    // retain coordination ownership while removing a failed init.
                    if let Err(cleanup) = remove_created_destination(file, data_path) {
                        return Err(format!("{failure}; could not remove incomplete migration destination: {cleanup}"));
                    }
                }
                return Err(failure);
            }
        };
        Ok(Self::Disk(Disk {
            file,
            _lock: lock,
            path,
            database_id: id,
            offset: HEADER_SIZE,
            prefix,
            batches: 0,
            poisoned: false,
            legacy,
            read_only_handle,
            staging,
        }))
    }

    /// Reset an already verified projection store without releasing ownership.
    pub(crate) fn reset_owned(&mut self) -> Result<()> {
        let disk = match self {
            Self::Memory { batches } => {
                batches.clear();
                return Ok(());
            }
            Self::Disk(disk) => disk,
        };
        if disk.poisoned {
            return Err("Native log writer is poisoned; close and reopen".into());
        }
        if disk.legacy || disk.read_only_handle {
            return Err("Cannot reset a read-only projection log".into());
        }
        let initialized = (|| {
            let header = write_new_header(&mut disk.file, disk._lock.as_mut(), &disk.path)?;
            if let Some(lock) = disk._lock.as_mut() {
                write_lock_marker(lock, &disk.path)?;
            }
            Ok::<_, String>(header)
        })();
        let (id, prefix) = initialized.map_err(|failure| {
            disk.poisoned = true;
            format!("{failure}; reset outcome may be uncertain, close and reopen")
        })?;
        disk.database_id = id;
        disk.prefix = prefix;
        disk.offset = HEADER_SIZE;
        disk.batches = 0;
        Ok(())
    }

    pub fn migrate(source: &str, destination: &str) -> Result<()> {
        if source == ":memory:" || destination == ":memory:" {
            return Err("Migration requires persistent source and destination paths".into());
        }
        // Source verification can take a long time. Resolve both relative
        // arguments against the same directory before any file operations.
        let base = if Path::new(source).is_relative() || Path::new(destination).is_relative() {
            std::env::current_dir().map_err(error)?
        } else {
            PathBuf::new()
        };
        let source = base.join(source);
        let destination = base.join(destination);
        if !source.is_file() {
            return Err("Migration source must be an existing document log".into());
        }
        let mut original = Self::open_mode(&source, false, false, true)?;
        let mut batches = Vec::new();
        let mut identities = HashSet::new();
        let mut checkpoints = BTreeMap::new();
        match &mut original {
            Self::Disk(disk) => {
                disk.scan_each_with_recovery(false, |_, batch, _, _| {
                    for record in &batch.documents {
                        validate_record(record)?;
                        if !identities.insert(IdentityKey {
                            source: record.source.clone(),
                            id: record.id.clone(),
                        }) || checkpoints
                            .get(&record.source)
                            .is_some_and(|p| record.position <= *p)
                        {
                            return Err(
                                "Native log has invalid immutable identities or source order"
                                    .into(),
                            );
                        }
                        checkpoints.insert(record.source.clone(), record.position);
                    }
                    batches.push(batch);
                    Ok(())
                })?;
            }
            Self::Memory { .. } => unreachable!(),
        }
        let mut copied = Self::open_mode(&destination, false, true, false)?;
        for batch in batches {
            if let Err(failure) = copied.append(batch) {
                // Only this call's exclusively-created destination is removed,
                // while its stable coordination lock remains held. Never unlink
                // source files or an existing destination supplied by a caller.
                let cleanup = copied.discard_new_destination();
                return Err(match cleanup {
                    Ok(()) => failure,
                    Err(cleanup) => format!(
                        "{failure}; could not remove incomplete migration destination: {cleanup}"
                    ),
                });
            }
        }
        copied.publish_new_destination()
    }

    /// Give a completely copied and synced log its final name. Until now a
    /// killed migration leaves no destination, rather than one that opens
    /// normally while missing its later batches.
    fn publish_new_destination(self) -> Result<()> {
        let Self::Disk(disk) = self else {
            return Ok(());
        };
        let Disk {
            file,
            _lock,
            path,
            staging,
            ..
        } = disk;
        let staging = staging.ok_or("Migration destination was not staged")?;
        // Windows opens the new file without sharing, which would block linking.
        #[cfg(windows)]
        drop(file);
        let published = match fs::hard_link(&staging, &path) {
            Ok(()) => fs::remove_file(&staging).map_err(error),
            Err(e) if e.kind() == std::io::ErrorKind::AlreadyExists => {
                Err("Migration destination already exists".into())
            }
            // Some filesystems have no hard links. The coordination lock still
            // excludes other engines between this check and the rename.
            Err(_) if fs::symlink_metadata(&path).is_err() => {
                fs::rename(&staging, &path).map_err(error)
            }
            Err(e) => Err(error(e)),
        };
        if published.is_err() {
            let _ = fs::remove_file(&staging);
        }
        published?;
        sync_directory(&path)?;
        #[cfg(not(windows))]
        drop(file);
        drop(_lock);
        Ok(())
    }

    fn discard_new_destination(self) -> Result<()> {
        let Self::Disk(disk) = self else {
            return Ok(());
        };
        let Disk {
            file,
            _lock,
            path,
            staging,
            ..
        } = disk;
        remove_created_destination(file, staging.as_deref().unwrap_or(&path))?;
        drop(_lock);
        Ok(())
    }

    pub fn legacy_read_only(&self) -> bool {
        matches!(self, Self::Disk(disk) if disk.legacy)
    }

    pub fn scan_each(
        &mut self,
        on_batch: impl FnMut(u64, Batch, u64, [u8; 32]) -> Result<()>,
    ) -> Result<u64> {
        self.scan_each_mode(true, on_batch)
    }

    pub fn scan_each_no_recovery(
        &mut self,
        on_batch: impl FnMut(u64, Batch, u64, [u8; 32]) -> Result<()>,
    ) -> Result<u64> {
        self.scan_each_mode(false, on_batch)
    }

    fn scan_each_mode(
        &mut self,
        recover: bool,
        mut on_batch: impl FnMut(u64, Batch, u64, [u8; 32]) -> Result<()>,
    ) -> Result<u64> {
        match self {
            Self::Memory { batches } => {
                for (index, batch) in batches.iter().cloned().enumerate() {
                    on_batch(index as u64, batch, index as u64 + 1, [0; 32])?;
                }
                Ok(0)
            }
            Self::Disk(disk) => disk.scan_each_with_recovery(recover, on_batch),
        }
    }

    pub fn append(&mut self, batch: Batch) -> Result<()> {
        match self {
            Self::Memory { batches } => {
                validate_memory_frame(&batch)?;
                batches.push(batch);
                Ok(())
            }
            Self::Disk(disk) => disk.append_serializable(&batch),
        }
    }

    pub fn append_records(&mut self, documents: &[&RetainedDocument]) -> Result<()> {
        match self {
            Self::Memory { batches } => {
                let batch_ref = BatchRef { documents };
                validate_memory_frame(&batch_ref)?;
                batches.push(Batch {
                    documents: documents.iter().map(|&doc| doc.clone()).collect(),
                });
                Ok(())
            }
            Self::Disk(disk) => disk.append_serializable(&BatchRef { documents }),
        }
    }

    pub fn load_checkpoint(&self) -> (Option<Checkpoint>, String, u64) {
        let Self::Disk(disk) = self else {
            return (None, "memory".into(), 0);
        };
        let path = sibling(&disk.path, ".cache");
        let result = (|| -> Result<(Checkpoint, u64)> {
            let mut file = File::open(&path).map_err(error)?;
            let size = file.metadata().map_err(error)?.len();
            if !(CACHE_HEADER..=MAX_CACHE_BYTES).contains(&size) {
                return Err("Invalid checkpoint size".into());
            }
            let mut head = [0u8; CACHE_HEADER as usize];
            file.read_exact(&mut head).map_err(error)?;
            let payload_bytes = size - CACHE_HEADER;
            if &head[..8] != CACHE_MAGIC
                || u64::from_le_bytes(head[8..16].try_into().unwrap()) != payload_bytes
            {
                return Err("Invalid checkpoint header".into());
            }
            let checkpoint: Checkpoint = if payload_bytes <= SLICE_LOAD_LIMIT {
                let mut payload = vec![0u8; payload_bytes as usize];
                file.read_exact(&mut payload).map_err(error)?;
                if Sha256::digest(&payload)[..] != head[16..48] {
                    return Err("Checkpoint checksum mismatch".into());
                }
                serde_json::from_slice(&payload).map_err(error)?
            } else {
                let mut reader = DigestReader {
                    reader: file.take(payload_bytes),
                    digest: Sha256::new(),
                    bytes: 0,
                };
                let checkpoint: Checkpoint =
                    serde_json::from_reader(BufReader::with_capacity(IO_BUF_CAPACITY, &mut reader))
                        .map_err(error)?;
                std::io::copy(&mut reader, &mut std::io::sink()).map_err(error)?;
                if reader.bytes != payload_bytes || reader.digest.finalize()[..] != head[16..48] {
                    return Err("Checkpoint checksum mismatch".into());
                }
                checkpoint
            };
            Ok((checkpoint, size))
        })();
        match result {
            Ok((checkpoint, size)) => (Some(checkpoint), "candidate".into(), size),
            Err(_) if !path.exists() => (None, "missing".into(), 0),
            Err(_) => (
                None,
                "invalid".into(),
                fs::metadata(path).map(|m| m.len()).unwrap_or(0),
            ),
        }
    }

    pub fn checkpoint(&self, state: &State, module_sha256: &str) -> Result<u64> {
        let Self::Disk(disk) = self else { return Ok(0) };
        if disk.poisoned {
            return Err(
                "Native log writer is poisoned; close and reopen before checkpointing".into(),
            );
        }
        let checkpoint = Checkpoint {
            format: 1,
            database_id: disk.database_id.clone(),
            module_sha256: module_sha256.into(),
            offset: disk.offset,
            prefix: disk.prefix,
            batches: disk.batches,
            state,
        };
        let destination = sibling(&disk.path, ".cache");
        validate_sidecar(&destination)?;
        let temporary = if disk.read_only_handle {
            // Read-only legacy logs can have several simultaneous readers.
            sibling(&disk.path, &format!(".cache.{}.tmp", Uuid::new_v4()))
        } else {
            let [temporary, _] = stale_files(&disk.path);
            remove_if_present(&temporary)?;
            temporary
        };
        let mut options = OpenOptions::new();
        options.write(true).create_new(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
            // Checkpoints contain the full document history. Limit access at
            // creation, retaining tighter restrictions across atomic replacement.
            let mut mode = disk.file.metadata().map_err(error)?.mode() & 0o600;
            match fs::symlink_metadata(&destination) {
                Ok(current) => mode &= current.mode(),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
                Err(e) => return Err(error(e)),
            }
            options.mode(mode);
        }
        let mut file = options.open(&temporary).map_err(error)?;
        let result = (|| -> Result<u64> {
            file.write_all(&[0u8; CACHE_HEADER as usize])
                .map_err(error)?;
            // Place BufWriter outside DigestWriter so SHA-256 updates on 64 KiB
            // chunks instead of per-token JSON writes.
            let mut writer = BufWriter::with_capacity(
                IO_BUF_CAPACITY,
                DigestWriter {
                    writer: &mut file,
                    digest: Sha256::new(),
                    bytes: 0,
                },
            );
            serde_json::to_writer(&mut writer, &checkpoint).map_err(error)?;
            let inner = writer.into_inner().map_err(|e| error(e.into_error()))?;
            let bytes = inner.bytes;
            let digest = inner.digest.finalize();
            if bytes + CACHE_HEADER > MAX_CACHE_BYTES {
                return Err("Checkpoint exceeds 1 GiB; log remains authoritative".into());
            }
            file.seek(SeekFrom::Start(0)).map_err(error)?;
            file.write_all(CACHE_MAGIC).map_err(error)?;
            file.write_all(&bytes.to_le_bytes()).map_err(error)?;
            file.write_all(&digest).map_err(error)?;
            io_boundary("checkpoint-file-sync")?;
            file.sync_all().map_err(error)?;
            drop(file);
            validate_sidecar(&destination)?;
            // Unrecognized bytes may be a corrupt cache or an unrelated file.
            // Preserve them rather than silently destroying the only copy.
            preserve_unrecognized_sidecar(&destination)?;
            io_boundary("checkpoint-rename")?;
            fs::rename(&temporary, &destination).map_err(error)?;
            io_boundary("checkpoint-directory-sync")?;
            sync_directory(&destination)?;
            Ok(bytes + CACHE_HEADER)
        })();
        if result.is_err() {
            let _ = fs::remove_file(&temporary);
        }
        result
    }

    pub fn poisoned(&self) -> bool {
        matches!(self, Self::Disk(disk) if disk.poisoned)
    }

    pub fn metadata(&self) -> (bool, u64, u64) {
        match self {
            Self::Memory { batches } => (false, 0, batches.len() as u64),
            Self::Disk(disk) => (true, disk.offset, disk.batches),
        }
    }

    pub fn initial_prefix(&self) -> (u64, [u8; 32]) {
        match self {
            Self::Memory { .. } => (0, [0; 32]),
            Self::Disk(disk) => {
                let bytes = header_version(
                    Uuid::parse_str(&disk.database_id).expect("validated UUID"),
                    disk.legacy,
                );
                (HEADER_SIZE, Sha256::digest(bytes).into())
            }
        }
    }
}

fn validate_memory_frame<T: Serialize>(value: &T) -> Result<()> {
    struct FrameLimitWriter(usize);
    impl Write for FrameLimitWriter {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0 = self.0.saturating_add(buf.len());
            if self.0 > MAX_FRAME_BYTES {
                return Err(std::io::Error::other("exceeds MAX_FRAME_BYTES"));
            }
            Ok(buf.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut counter = FrameLimitWriter(0);
    if write_wire_json(&mut counter, value).is_err()
        || counter.0 == 0
        || counter.0 > MAX_FRAME_BYTES
    {
        return Err("Document batch exceeds native log frame limit of 8 MiB".into());
    }
    Ok(())
}

impl Disk {
    fn scan_each_with_recovery(
        &mut self,
        recover: bool,
        mut on_batch: impl FnMut(u64, Batch, u64, [u8; 32]) -> Result<()>,
    ) -> Result<u64> {
        if self.poisoned {
            return Err("Native log writer is poisoned; close and reopen".into());
        }
        let length = self.file.metadata().map_err(error)?.len();
        let bytes = header_version(
            Uuid::parse_str(&self.database_id).expect("validated UUID"),
            self.legacy,
        );
        let mut offset = HEADER_SIZE;
        let mut prefix: [u8; 32] = Sha256::digest(bytes).into();
        self.file.seek(SeekFrom::Start(offset)).map_err(error)?;
        let frame_header = if self.legacy {
            LEGACY_FRAME_HEADER
        } else {
            FRAME_HEADER
        };
        let frame_magic = if self.legacy {
            LEGACY_FRAME_MAGIC
        } else {
            FRAME_MAGIC
        };
        let mut reader = BufReader::with_capacity(IO_BUF_CAPACITY, &mut self.file);
        let mut head_buf = [0u8; FRAME_HEADER];
        let mut payload = Vec::new();
        let mut batch_count = 0u64;
        while offset < length {
            if length - offset < frame_header as u64 {
                let fragment = &mut head_buf[..(length - offset) as usize];
                reader.read_exact(fragment).map_err(error)?;
                if fragment[..fragment.len().min(4)] != frame_magic[..fragment.len().min(4)] {
                    return Err(format!(
                        "Native log partial frame header corrupt at byte {offset}"
                    ));
                }
                if fragment.len() >= 12 {
                    let size = u64::from_le_bytes(fragment[4..12].try_into().unwrap());
                    let complement = (!size).to_le_bytes();
                    let available = fragment.len().saturating_sub(12).min(8);
                    if size == 0
                        || size > MAX_FRAME_BYTES as u64
                        || fragment[12..12 + available] != complement[..available]
                    {
                        return Err(format!(
                            "Native log partial frame length corrupt at byte {offset}"
                        ));
                    }
                }
                if !self.legacy
                    && fragment.len() > 52
                    && fragment[52..] != prefix[..fragment.len() - 52]
                {
                    return Err(format!(
                        "Native log partial frame predecessor mismatch at byte {offset}"
                    ));
                }
                break;
            }
            let head = &mut head_buf[..frame_header];
            reader.read_exact(head).map_err(error)?;
            let size = u64::from_le_bytes(head[4..12].try_into().unwrap());
            let inverse = u64::from_le_bytes(head[12..20].try_into().unwrap());
            if &head[..4] != frame_magic
                || inverse != !size
                || size == 0
                || size > MAX_FRAME_BYTES as u64
            {
                return Err(format!("Native log frame header corrupt at byte {offset}"));
            }
            if !self.legacy && head[52..84] != prefix {
                return Err(format!(
                    "Native log frame predecessor mismatch at byte {offset}"
                ));
            }
            if length - offset - (frame_header as u64) < size {
                break;
            }
            payload.resize(size as usize, 0);
            reader.read_exact(&mut payload).map_err(error)?;
            if Sha256::digest(&payload)[..] != head[20..52] {
                return Err(format!("Native log checksum mismatch at byte {offset}"));
            }
            let batch: Batch = serde_json::from_slice(&payload)
                .map_err(|e| format!("Native log invalid batch at byte {offset}: {e}"))?;
            if batch.documents.is_empty() || batch.documents.len() > MAX_BATCH_DOCUMENTS {
                return Err("Native log batch document count is corrupt".into());
            }
            prefix = chained_parts(&prefix, head, &payload);
            offset += (head.len() + payload.len()) as u64;
            on_batch(batch_count, batch, offset, prefix)?;
            batch_count += 1;
        }
        drop(reader);
        let recovered = length - offset;
        if recovered > 0 {
            if !recover && !self.legacy {
                return Err("Migration source has an incomplete tail; open it normally to recover before migration".into());
            }
            if recover && !self.read_only_handle {
                self.file.set_len(offset).map_err(error)?;
            }
        }
        // A complete final frame can be visible after a failed append sync.
        // An identical retry will perform no writes, so recovery must establish
        // durability before the recovered records are exposed to the caller.
        if recover && !self.read_only_handle && (recovered > 0 || (!self.legacy && batch_count > 0))
        {
            io_boundary("recovery-sync")?;
            self.file.sync_all().map_err(error)?;
            #[cfg(test)]
            RECOVERY_SYNCS.set(RECOVERY_SYNCS.get() + 1);
        }
        self.file.seek(SeekFrom::Start(offset)).map_err(error)?;
        self.offset = offset;
        self.prefix = prefix;
        self.batches = batch_count;
        Ok(recovered)
    }

    fn append_serializable<T: Serialize>(&mut self, payload_value: &T) -> Result<()> {
        if self.poisoned {
            return Err("Native log writer is poisoned; close and reopen".into());
        }
        if self.legacy {
            return Err("Legacy FOLDLOG1 is read-only; copy it with Database.migrate(source, destination) before appending".into());
        }
        let mut frame = Vec::with_capacity(FRAME_HEADER + 256);
        frame.resize(FRAME_HEADER, 0);
        write_wire_json(&mut frame, payload_value).map_err(error)?;
        let payload_len = frame.len() - FRAME_HEADER;
        if payload_len == 0 || payload_len > MAX_FRAME_BYTES {
            return Err("Document batch exceeds native log frame limit of 8 MiB".into());
        }
        let size = payload_len as u64;
        let checksum: [u8; 32] = Sha256::digest(&frame[FRAME_HEADER..]).into();
        frame[0..4].copy_from_slice(FRAME_MAGIC);
        frame[4..12].copy_from_slice(&size.to_le_bytes());
        frame[12..20].copy_from_slice(&(!size).to_le_bytes());
        frame[20..52].copy_from_slice(&checksum);
        frame[52..84].copy_from_slice(&self.prefix);
        let result = (|| -> Result<()> {
            if self.file.metadata().map_err(error)?.len() != self.offset {
                return Err("Native log changed outside the active writer".into());
            }
            self.file
                .seek(SeekFrom::Start(self.offset))
                .map_err(error)?;
            append_frame(&mut self.file, &frame)?;
            io_boundary("append-sync")?;
            self.file.sync_all().map_err(error)?;
            Ok(())
        })();
        if result.is_err() {
            self.poisoned = true;
            return result
                .map_err(|e| format!("{e}; commit outcome may be uncertain, close and reopen"));
        }
        self.offset += frame.len() as u64;
        self.prefix = chained(&self.prefix, &frame);
        self.batches += 1;
        Ok(())
    }
}

struct DigestReader<R> {
    reader: R,
    digest: Sha256,
    bytes: u64,
}
impl<R: Read> Read for DigestReader<R> {
    fn read(&mut self, buffer: &mut [u8]) -> std::io::Result<usize> {
        let read = self.reader.read(buffer)?;
        self.digest.update(&buffer[..read]);
        self.bytes += read as u64;
        Ok(read)
    }
}

struct DigestWriter<W> {
    writer: W,
    digest: Sha256,
    bytes: u64,
}
impl<W: Write> Write for DigestWriter<W> {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        let written = self.writer.write(bytes)?;
        self.digest.update(&bytes[..written]);
        self.bytes += written as u64;
        Ok(written)
    }
    fn flush(&mut self) -> std::io::Result<()> {
        self.writer.flush()
    }
}

#[cfg(test)]
mod failure_tests {
    use super::FAILURE;
    use crate::Engine;
    use serde_json::{json, Value};
    use std::fs;
    use std::io::{Read, Seek, SeekFrom};

    const MODULE: &[u8] = include_bytes!("../../../src/foldlitedb/portable_assets/metrics.wasm");

    fn open(path: &std::path::Path) -> Engine {
        Engine::open(path.to_str().unwrap(), MODULE).unwrap()
    }

    fn request(id: &str, value: i64) -> Value {
        json!({"op":"ingest","documents":[{"id":id,"payload":{"metric":"x","value":value}}]})
    }

    fn bytes(engine: &Engine) -> Vec<u8> {
        let Some(super::Storage::Disk(disk)) = engine.storage.as_ref() else {
            panic!("disk required")
        };
        let mut file = &disk.file;
        file.seek(SeekFrom::Start(0)).unwrap();
        let mut result = Vec::new();
        file.read_to_end(&mut result).unwrap();
        result
    }

    fn inject(name: &'static str) {
        FAILURE.with(|failure| assert!(failure.replace(Some(name)).is_none()));
    }

    #[test]
    fn failed_appends_preserve_acknowledged_prefix_poison_and_recover_named_retries() {
        for boundary in ["append-short-write", "append-disk-full", "append-sync"] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("documents.fold");
            let mut owner = open(&path);
            owner.execute(request("acknowledged", 1)).unwrap();
            let prefix = bytes(&owner);
            inject(boundary);
            assert!(owner
                .execute(request("uncertain", 2))
                .unwrap_err()
                .contains("uncertain"));
            assert!(owner.writer_poisoned());
            assert_eq!(
                owner.execute(json!({"op":"stats"})).unwrap()["documents"],
                1
            );
            assert_eq!(
                owner.execute(json!({"op":"query"})).unwrap()["rows"][0]["result"]["sum"],
                1
            );
            assert!(owner.execute(json!({"op":"checkpoint"})).is_err());
            assert!(owner.execute(request("refused", 3)).is_err());
            assert!(bytes(&owner).starts_with(&prefix));
            drop(owner);
            let successful_syncs = super::RECOVERY_SYNCS.get();
            if boundary == "append-sync" {
                // A complete but unsynced batch must not become a replayable
                // record if the recovery sync also fails.
                let uncertain = fs::read(&path).unwrap();
                inject("recovery-sync");
                let error = Engine::open(path.to_str().unwrap(), MODULE).err().unwrap();
                assert!(error.contains("recovery-sync"), "{error}");
                assert_eq!(fs::read(&path).unwrap(), uncertain);
                assert_eq!(super::RECOVERY_SYNCS.get(), successful_syncs);
            }
            let mut recovered = open(&path);
            assert_eq!(super::RECOVERY_SYNCS.get(), successful_syncs + 1);
            let expected_count = if boundary == "append-sync" { 2 } else { 1 };
            assert_eq!(
                recovered.execute(json!({"op":"stats"})).unwrap()["documents"],
                expected_count
            );
            recovered.execute(request("uncertain", 2)).unwrap();
            assert_eq!(
                recovered.execute(request("uncertain", 2)).unwrap()["replayed"],
                1
            );
            assert_eq!(
                recovered.execute(json!({"op":"stats"})).unwrap()["documents"],
                2
            );
            assert_eq!(
                recovered.execute(json!({"op":"query"})).unwrap()["rows"][0]["result"]["sum"],
                3
            );
            assert!(bytes(&recovered).starts_with(&prefix));
        }
    }

    #[test]
    fn owned_reset_keeps_ownership_and_poisoning_on_header_failures() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("projection.fold");
        let name = path.to_str().unwrap();
        let mut storage = super::Storage::open_with_options(name, false).unwrap();
        let before = storage.initial_prefix();
        storage.reset_owned().unwrap();
        assert_ne!(storage.initial_prefix(), before);
        assert!(super::Storage::open_with_options(name, false).is_err());
        for boundary in ["new-log-header-short-write", "new-log-header-sync"] {
            let failing = directory.path().join(boundary);
            let name = failing.to_str().unwrap();
            let mut storage = super::Storage::open_with_options(name, false).unwrap();
            inject(boundary);
            assert!(storage.reset_owned().unwrap_err().contains("uncertain"));
            assert!(storage.poisoned());
            assert!(storage.reset_owned().unwrap_err().contains("poisoned"));
            assert!(super::Storage::open_with_options(name, true).is_err());
        }
        let legacy = super::header_version(uuid::Uuid::new_v4(), true);
        let path = directory.path().join("legacy.fold");
        fs::write(&path, &legacy).unwrap();
        let mut storage = super::Storage::open_with_options(path.to_str().unwrap(), false).unwrap();
        assert!(storage.reset_owned().unwrap_err().contains("read-only"));
        drop(storage);
        assert_eq!(fs::read(path).unwrap(), legacy);
    }

    #[test]
    fn interrupted_initialization_restarts_but_a_damaged_header_is_reported() {
        for boundary in [
            "new-log-truncated",
            "new-log-header-short-write",
            "new-log-header-sync",
            "lock-marker-short-write",
        ] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("documents.fold");
            let name = path.to_str().unwrap();
            let mut owner = open(&path);
            owner.execute(request("old", 1)).unwrap();
            drop(owner);
            inject(boundary);
            assert!(Engine::open_with_options(name, MODULE, true).is_err());
            // Neither the old frames nor a partial header may block this path.
            let mut restarted = open(&path);
            let stats = restarted.execute(json!({"op":"stats"})).unwrap();
            assert_eq!(stats["documents"], 0, "{boundary}");
            restarted.execute(request("new", 2)).unwrap();
            drop(restarted);

            // The same short header beside a complete marker is data loss.
            let short = fs::read(&path).unwrap()[..28].to_vec();
            fs::write(&path, &short).unwrap();
            let error = Engine::open(name, MODULE).err().unwrap();
            assert!(error.contains("incomplete header"), "{error}");
            assert_eq!(fs::read(&path).unwrap(), short);
        }
    }

    #[test]
    fn relative_paths_survive_directory_changes() {
        // CWD is process-wide, so change it only inside a dedicated child.
        const CHILD: &str = "FOLD_STORAGE_CWD_CHILD";
        let Some(directory) = std::env::var_os(CHILD) else {
            let directory = tempfile::tempdir().unwrap();
            let status = std::process::Command::new(std::env::current_exe().unwrap())
                .args([
                    "--exact",
                    "storage::failure_tests::relative_paths_survive_directory_changes",
                ])
                .env(CHILD, directory.path())
                .status()
                .unwrap();
            assert!(status.success());
            assert!(directory.path().join("source.fold.cache").is_file());
            return;
        };
        std::env::set_current_dir(directory).unwrap();
        let first = std::env::current_dir().unwrap();
        let other = first.join("other");
        fs::create_dir(&other).unwrap();
        let mut unrelated = open(&other.join("copy.fold"));
        unrelated.execute(request("unrelated", 7)).unwrap();
        drop(unrelated);
        let untouched = fs::read(other.join("copy.fold")).unwrap();

        let mut source = open(std::path::Path::new("source.fold"));
        source.execute(request("source", 1)).unwrap();
        std::env::set_current_dir(&other).unwrap();
        source.execute(json!({"op":"close"})).unwrap();
        assert!(first.join("source.fold.cache").is_file());
        assert!(!other.join("source.fold.cache").exists());

        for boundary in ["new-log-header-short-write", "append-short-write"] {
            std::env::set_current_dir(&first).unwrap();
            super::FAILURE_DIRECTORY.set(Some(other.clone()));
            inject(boundary);
            let error = Engine::migrate_log("source.fold", "copy.fold").unwrap_err();
            assert!(error.contains("injected"), "{error}");
            assert_eq!(std::env::current_dir().unwrap(), other);
            assert_eq!(fs::read(other.join("copy.fold")).unwrap(), untouched);
            assert!(!first.join("copy.fold").exists());
        }
    }

    #[cfg(unix)]
    #[test]
    fn migration_cleanup_refuses_a_replaced_destination() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("copy.fold");
        let copy = super::Storage::open_mode(&path, false, true, false).unwrap();
        let path = super::sibling(&path, ".cache.migration.tmp");
        fs::rename(&path, directory.path().join("moved.fold")).unwrap();
        fs::write(&path, b"new occupant").unwrap();
        assert!(copy
            .discard_new_destination()
            .unwrap_err()
            .contains("replaced"));
        assert_eq!(fs::read(path).unwrap(), b"new occupant");
    }

    #[test]
    fn failed_checkpoint_boundaries_never_change_source_or_published_results() {
        for boundary in [
            "checkpoint-file-sync",
            "checkpoint-rename",
            "checkpoint-directory-sync",
        ] {
            let directory = tempfile::tempdir().unwrap();
            let path = directory.path().join("documents.fold");
            let mut owner = open(&path);
            owner.execute(request("one", 1)).unwrap();
            owner.execute(json!({"op":"checkpoint"})).unwrap();
            owner.execute(request("two", 2)).unwrap();
            let original = bytes(&owner);
            let rows = owner.execute(json!({"op":"query"})).unwrap();
            inject(boundary);
            assert!(owner
                .execute(json!({"op":"checkpoint"}))
                .unwrap_err()
                .contains(boundary));
            assert!(!owner.writer_poisoned());
            assert_eq!(bytes(&owner), original);
            assert_eq!(owner.execute(json!({"op":"query"})).unwrap(), rows);
            // Preserve precisely the cache state left by the failed boundary;
            // Drop must not hide the failure by retrying a successful save.
            owner.checkpoint_on_drop = false;
            drop(owner);
            let mut recovered = open(&path);
            assert_eq!(
                recovered.execute(json!({"op":"stats"})).unwrap()["documents"],
                2
            );
            assert_eq!(
                recovered.execute(json!({"op":"query"})).unwrap()["rows"][0]["result"]["sum"],
                3
            );
        }
    }

    #[test]
    fn failed_close_checkpoint_reports_the_error_and_releases_ownership() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("documents.fold");
        let mut owner = open(&path);
        owner.execute(request("one", 1)).unwrap();
        inject("checkpoint-rename");
        assert!(owner.execute(json!({"op":"close"})).is_err());
        let mut recovered = open(&path);
        assert_eq!(
            recovered.execute(json!({"op":"stats"})).unwrap()["documents"],
            1
        );
        recovered.execute(request("two", 2)).unwrap();
    }

    #[test]
    fn migration_failure_removes_only_its_new_destination_and_keeps_source_bytes() {
        let directory = tempfile::tempdir().unwrap();
        let source = directory.path().join("source.fold");
        let destination = directory.path().join("destination.fold");
        let mut owner = open(&source);
        owner.execute(request("one", 1)).unwrap();
        owner.execute(request("two", 2)).unwrap();
        drop(owner);
        let original = std::fs::read(&source).unwrap();
        for boundary in [
            "new-log-header-short-write",
            "append-short-write",
            "append-sync",
        ] {
            inject(boundary);
            assert!(
                Engine::migrate_log(source.to_str().unwrap(), destination.to_str().unwrap())
                    .is_err()
            );
            assert!(!destination.exists());
            assert_eq!(std::fs::read(&source).unwrap(), original);
        }
        Engine::migrate_log(source.to_str().unwrap(), destination.to_str().unwrap()).unwrap();
        let mut copied = open(&destination);
        assert_eq!(
            copied.execute(json!({"op":"stats"})).unwrap()["documents"],
            2
        );
    }

    #[test]
    fn interrupted_lock_marker_is_repaired_after_validating_existing_documents() {
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("documents.fold");
        let mut owner = open(&path);
        owner.execute(request("one", 7)).unwrap();
        drop(owner);
        let original = std::fs::read(&path).unwrap();
        let lock_path = super::sibling(&path, ".lock");
        std::fs::write(&lock_path, []).unwrap();
        inject("lock-marker-short-write");
        assert!(Engine::open(path.to_str().unwrap(), MODULE).is_err());
        assert_eq!(std::fs::read(&path).unwrap(), original);
        assert_eq!(std::fs::read(&lock_path).unwrap(), b"FOLD");
        let mut recovered = open(&path);
        assert_eq!(
            recovered.execute(json!({"op":"stats"})).unwrap()["documents"],
            1
        );
        drop(recovered);
        assert_eq!(std::fs::read(&lock_path).unwrap(), super::LOCK_MAGIC);
        assert_eq!(std::fs::read(&path).unwrap(), original);
    }
}
