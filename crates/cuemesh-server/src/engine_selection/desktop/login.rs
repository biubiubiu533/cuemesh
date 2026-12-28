//! A login view lives only as long as its Windows sharing locks. Refuse
//! redirectors, aliases and competing writers before starting a driver.
use super::*;
use std::fs::{File, OpenOptions};
use std::os::windows::{ffi::OsStrExt, fs::OpenOptionsExt, io::AsRawHandle};
use windows_sys::Win32::Storage::FileSystem::{
    GetDriveTypeW, GetFileInformationByHandle, GetFileType, BY_HANDLE_FILE_INFORMATION,
    FILE_ATTRIBUTE_DIRECTORY, FILE_ATTRIBUTE_REPARSE_POINT, FILE_FLAG_BACKUP_SEMANTICS,
    FILE_FLAG_DELETE_ON_CLOSE, FILE_FLAG_OPEN_REPARSE_POINT, FILE_SHARE_READ, FILE_TYPE_DISK,
};

// Fields drop in declaration order. Remove the link before releasing the
// source and its ancestors. There is no writable phase during normal teardown.
#[must_use]
pub(in crate::engine_selection) struct LoginGuard {
    link: Option<File>,
    source: File,
    _parents: Vec<File>,
    original: PathBuf,
    destination: PathBuf,
    expected: FileId,
}

/// Keep the verified program and every ancestor pinned through process shutdown.
pub(in crate::engine_selection) struct Image {
    pub(in crate::engine_selection) digest: [u8; 32],
    _program: File,
    _parents: Vec<File>,
}

impl Image {
    pub(in crate::engine_selection) fn pin(path: &Path) -> Result<Self, ServerError> {
        use sha2::Digest;
        let mut parents = Vec::new();
        pin_tree(path.parent().ok_or_else(incompatible)?, &mut parents)?;
        let mut program = open(path, FILE_FLAG_OPEN_REPARSE_POINT)?;
        let (volume, high, low) = info(&program, false, false)?;
        let mut digest = Sha256::new();
        for part in [volume, high, low] {
            digest.update(part.to_le_bytes());
        }
        std::io::copy(&mut program, &mut digest).map_err(|_| incompatible())?;
        Ok(Self {
            digest: digest.finalize().into(),
            _program: program,
            _parents: parents,
        })
    }
}

type FileId = (u32, u32, u32);

fn info(file: &File, directory: bool, link: bool) -> Result<FileId, ServerError> {
    let mut data = BY_HANDLE_FILE_INFORMATION::default();
    let handle = file.as_raw_handle();
    // SAFETY: the borrowed file owns a live handle and data is writable for the call.
    if unsafe {
        GetFileType(handle) != FILE_TYPE_DISK || GetFileInformationByHandle(handle, &mut data) == 0
    } {
        return Err(incompatible());
    }
    if (data.dwFileAttributes & FILE_ATTRIBUTE_DIRECTORY != 0) != directory
        || (data.dwFileAttributes & FILE_ATTRIBUTE_REPARSE_POINT != 0) != link
        || (!directory && data.nNumberOfLinks != 1)
        || (data.nFileIndexHigh == 0 && data.nFileIndexLow == 0)
    {
        return Err(incompatible());
    }
    Ok((
        data.dwVolumeSerialNumber,
        data.nFileIndexHigh,
        data.nFileIndexLow,
    ))
}

fn open(path: &Path, flags: u32) -> Result<File, ServerError> {
    OpenOptions::new()
        .read(true)
        .share_mode(FILE_SHARE_READ)
        .custom_flags(flags)
        .open(path)
        .map_err(|_| incompatible())
}

fn pin_tree(path: &Path, pins: &mut Vec<File>) -> Result<(), ServerError> {
    if !local_path(path) {
        return Err(incompatible());
    }
    let parents = path.ancestors().collect::<Vec<_>>();
    let root = parents.last().ok_or_else(incompatible)?;
    let drive = root
        .as_os_str()
        .encode_wide()
        .chain([0])
        .collect::<Vec<_>>();
    const DRIVE_FIXED: u32 = 3;
    // SAFETY: drive is a NUL-terminated absolute volume root.
    if unsafe { GetDriveTypeW(drive.as_ptr()) } != DRIVE_FIXED {
        return Err(incompatible());
    }
    // Walk down with every previous component still pinned. Opening only the
    // leaf with OPEN_REPARSE_POINT would still follow a junction above it.
    for parent in parents.into_iter().rev() {
        let pin = open(
            parent,
            FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT,
        )?;
        info(&pin, true, false)?;
        pins.push(pin);
    }
    Ok(())
}

pub(in crate::engine_selection) fn pin_login(
    source: &Path,
    isolated: &isolation::RuntimeHome,
    engine: &str,
) -> Result<LoginGuard, ServerError> {
    let (folder, name) = match engine {
        "codex" => (".codex", "auth.json"),
        "claude-code" => (".claude", ".credentials.json"),
        _ => return Err(incompatible()),
    };
    if !source.ends_with(folder) {
        return Err(incompatible());
    }
    let mut parents = Vec::new();
    pin_tree(source, &mut parents)?;
    let original = source.join(name);
    let login = open(&original, FILE_FLAG_OPEN_REPARSE_POINT)?;
    let expected = info(&login, false, false)?;

    pin_tree(&isolated.home, &mut parents)?;
    let directory = isolated.home.join(folder);
    std::fs::create_dir(&directory).map_err(|_| incompatible())?;
    let dir = open(
        &directory,
        FILE_FLAG_BACKUP_SEMANTICS | FILE_FLAG_OPEN_REPARSE_POINT,
    )?;
    info(&dir, true, false)?;
    parents.push(dir);
    Ok(LoginGuard {
        link: None,
        source: login,
        _parents: parents,
        original,
        destination: directory.join(name),
        expected,
    })
}

impl LoginGuard {
    /// Publish only after the native child is contained and the grant has
    /// been revalidated. A failed spawn must never leave a login view.
    pub(in crate::engine_selection) fn publish(&mut self) -> Result<(), ServerError> {
        if self.link.is_some() || info(&self.source, false, false)? != self.expected {
            return Err(incompatible());
        }
        let destination = &self.destination;
        std::os::windows::fs::symlink_file(&self.original, destination)
            .map_err(|_| incompatible())?;
        // DELETE_ON_CLOSE applies to the reparse point itself, never the followed file.
        let link = open(
            destination,
            FILE_FLAG_OPEN_REPARSE_POINT | FILE_FLAG_DELETE_ON_CLOSE,
        )
        .inspect_err(|_| {
            let _ = std::fs::remove_file(destination);
        })?;
        info(&link, false, true)?;
        let followed = open(destination, 0)?;
        if info(&followed, false, false)? != self.expected
            || info(&self.source, false, false)? != self.expected
        {
            return Err(incompatible());
        }
        self.link = Some(link);
        Ok(())
    }
}
