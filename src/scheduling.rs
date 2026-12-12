use anyhow::{anyhow, Result};
use chrono::{DateTime, Duration, Utc};
use jiff::Zoned;
#[cfg(any(feature = "legacy", test))]
use jiff::{civil::Date, civil::DateTimeRound, RoundMode, ToSpan, Unit, ZonedRound};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::{
    atomic::{AtomicBool, Ordering},
    Arc,
};

const MAX_STATE_BYTES: usize = 4 * 1024 * 1024;
const MAX_SLOTS: usize = 4096;
const READY_MARKER: &[u8] = b"native-notify-ready-v2\n";

/// Явное расписание для одного профиля; по умолчанию проверяется однократно.
#[derive(Debug, clap::Args)]
pub struct NativeSchedule {
    #[arg(long)]
    profile_id: String,
    #[arg(long)]
    bucket: String,
    /// Явная инициализация журнала для проверенного профиля без доставки.
    #[arg(long)]
    initialize_state: bool,
    /// Архивировать журнал и свернуть завершённые слоты бакета до указанного
    /// момента RFC3339 (исключая границу, минимум сутки назад). Блокирует
    /// все повторы до последнего свёрнутого слота включительно. Без доставки.
    #[arg(long, conflicts_with_all = ["initialize_state", "watch"])]
    compact_before: Option<DateTime<Utc>>,
    /// Явный запуск расписания до Ctrl+C, отключения уведомлений или ошибки.
    #[arg(long, conflicts_with = "initialize_state")]
    watch: bool,
    #[arg(long)]
    time_zone: String,
    #[arg(long, required = true, value_parser = clap::value_parser!(u8).range(0..=23))]
    at_hour: Vec<u8>,
    #[arg(long)]
    paused: bool,
    #[arg(long)]
    pause_until: Option<DateTime<Utc>>,
    #[arg(long, requires = "dnd_end_hour", value_parser = clap::value_parser!(u8).range(0..=23))]
    dnd_start_hour: Option<u8>,
    #[arg(long, requires = "dnd_start_hour", value_parser = clap::value_parser!(u8).range(0..=23))]
    dnd_end_hour: Option<u8>,
}

impl NativeSchedule {
    fn slot(&self, now: DateTime<Utc>) -> Result<Option<DateTime<Utc>>> {
        if self.at_hour.is_empty() || self.at_hour.len() > 24 || self.time_zone.len() > 128 {
            return Err(anyhow!("invalid schedule"));
        }
        let tz = jiff::tz::TimeZone::get(&self.time_zone)?;
        let local = jiff::Timestamp::new(now.timestamp(), now.timestamp_subsec_nanos() as i32)?
            .to_zoned(tz);
        let hour = local.hour() as u8;
        let quiet = match (self.dnd_start_hour, self.dnd_end_hour) {
            (None, None) => false,
            (Some(start), Some(end)) if start < end => start <= hour && hour < end,
            (Some(start), Some(end)) if start > end => hour >= start || hour < end,
            _ => return Err(anyhow!("DND requires two distinct hours")),
        };
        if self.paused
            || self.pause_until.is_some_and(|until| now < until)
            || quiet
            || !self.at_hour.contains(&hour)
        {
            return Ok(None);
        }
        // Jiff resolves a repeated civil hour to the earlier occurrence; both
        // folds share one receipt. A skipped hour is never selected by `local`.
        let boundary = local
            .date()
            .at(hour as i8, 0, 0, 0)
            .to_zoned(local.time_zone().clone())?;
        let end = to_utc(&boundary)?;
        Ok((end <= now).then_some(end))
    }
}

#[derive(Clone, Copy, Deserialize, Serialize, PartialEq, Eq)]
#[serde(tag = "status", rename_all = "snake_case", deny_unknown_fields)]
enum Delivery {
    Claimed {
        claimed_at: DateTime<Utc>,
    },
    Delivered {
        claimed_at: DateTime<Utc>,
        delivered_at: DateTime<Utc>,
    },
    Suppressed {
        claimed_at: DateTime<Utc>,
    },
}

#[derive(Clone, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct ScheduleState {
    version: u8,
    profile_id: String,
    #[serde(deserialize_with = "unique_entries")]
    slots: BTreeMap<String, Delivery>,
    #[serde(
        default,
        skip_serializing_if = "BTreeMap::is_empty",
        deserialize_with = "unique_entries"
    )]
    compacted_through: BTreeMap<String, DateTime<Utc>>,
}

// Дубли ключей не должны заменять Claimed или отодвигать границу назад.
fn unique_entries<'de, D, V>(input: D) -> std::result::Result<BTreeMap<String, V>, D::Error>
where
    D: serde::Deserializer<'de>,
    V: Deserialize<'de>,
{
    struct Entries<V>(std::marker::PhantomData<V>);
    impl<'de, V: Deserialize<'de>> serde::de::Visitor<'de> for Entries<V> {
        type Value = BTreeMap<String, V>;

        fn expecting(&self, fmt: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            fmt.write_str("unique schedule entries")
        }

        fn visit_map<A: serde::de::MapAccess<'de>>(
            self,
            mut map: A,
        ) -> std::result::Result<Self::Value, A::Error> {
            let mut entries = BTreeMap::new();
            while let Some((key, value)) = map.next_entry::<String, V>()? {
                if entries.insert(key, value).is_some() {
                    return Err(serde::de::Error::custom("duplicate schedule entry"));
                }
            }
            Ok(entries)
        }
    }
    input.deserialize_map(Entries::<V>(std::marker::PhantomData))
}

impl ScheduleState {
    fn compacted(&self, bucket: &str, end: DateTime<Utc>) -> bool {
        self.compacted_through
            .get(bucket)
            .is_some_and(|last| end <= *last)
    }

    fn compact(
        &mut self,
        bucket: &str,
        before: DateTime<Utc>,
        now: DateTime<Utc>,
    ) -> Result<usize> {
        if before.timestamp_nanos_opt().is_none() || now - before < Duration::days(1) {
            return Err(anyhow!(
                "--compact-before requires a cutoff at least 24 hours ago"
            ));
        }
        let mut keys = Vec::new();
        let mut last = None;
        for (key, delivery) in &self.slots {
            if matches!(delivery, Delivery::Claimed { .. }) {
                continue;
            }
            let (name, end): (String, DateTime<Utc>) = serde_json::from_str(key)?;
            if name == bucket && end < before {
                keys.push(key.clone());
                last = last.max(Some(end));
            }
        }
        if let Some(last) = last {
            self.compacted_through
                .entry(bucket.to_owned())
                .and_modify(|previous| *previous = (*previous).max(last))
                .or_insert(last);
            self.version = 3;
            for key in &keys {
                self.slots.remove(key);
            }
        }
        Ok(keys.len())
    }
}

fn regular_file(path: &Path) -> Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(metadata) if metadata.is_file() && !metadata.file_type().is_symlink() => {
            #[cfg(unix)]
            {
                use std::os::unix::fs::MetadataExt;
                if metadata.nlink() != 1
                    || metadata.mode() & 0o077 != 0
                    || metadata.uid() != effective_uid()
                {
                    return Err(anyhow!(
                        "schedule state requires a private single-link file"
                    ));
                }
            }
            #[cfg(windows)]
            {
                use std::os::windows::fs::MetadataExt;
                if metadata.file_attributes() & 0x400 != 0 {
                    return Err(anyhow!("schedule state cannot be a reparse point"));
                }
            }
            Ok(true)
        }
        Ok(_) => Err(anyhow!("schedule state must be a regular file")),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error.into()),
    }
}

fn check_directory(path: &Path) -> Result<()> {
    if !path.is_absolute() {
        return Err(anyhow!("schedule state directory must be absolute"));
    }
    #[cfg(windows)]
    require_local_disk(path)?;
    if path
        .components()
        .any(|part| matches!(part, std::path::Component::ParentDir))
    {
        return Err(anyhow!(
            "schedule state directory cannot contain parent traversal"
        ));
    }
    let ancestors: Vec<_> = path.ancestors().filter(|part| part.has_root()).collect();
    for ancestor in ancestors.into_iter().rev() {
        let metadata = fs::symlink_metadata(ancestor)?;
        if !metadata.is_dir() || metadata.file_type().is_symlink() {
            return Err(anyhow!("schedule state requires ordinary directories"));
        }
        #[cfg(windows)]
        {
            use std::os::windows::fs::MetadataExt;
            if metadata.file_attributes() & 0x400 != 0 {
                return Err(anyhow!(
                    "schedule state directory cannot be a reparse point"
                ));
            }
        }
        #[cfg(unix)]
        {
            use std::os::unix::fs::MetadataExt;
            if metadata.mode() & 0o022 != 0
                || metadata.uid() != 0 && metadata.uid() != effective_uid()
            {
                return Err(anyhow!("schedule state directory has a writable ancestor"));
            }
        }
    }
    Ok(())
}

#[cfg(unix)]
fn effective_uid() -> libc::uid_t {
    // SAFETY: geteuid не принимает указателей и не меняет состояние процесса.
    unsafe { libc::geteuid() }
}

#[cfg(unix)]
fn account_home() -> Result<PathBuf> {
    use std::ffi::{CStr, OsStr};
    use std::os::unix::ffi::OsStrExt;
    // HOME и XDG_STATE_HOME не должны создавать альтернативный журнал
    // того же profile ID. Берём домашний каталог эффективного UID из ОС.
    let uid = effective_uid();
    let mut capacity = 16 * 1024;
    loop {
        let mut buffer = vec![0u8; capacity];
        let mut entry = std::mem::MaybeUninit::<libc::passwd>::uninit();
        let mut result = std::ptr::null_mut();
        // SAFETY: все выходные буферы действительны на время getpwuid_r.
        let code = unsafe {
            libc::getpwuid_r(
                uid,
                entry.as_mut_ptr(),
                buffer.as_mut_ptr().cast(),
                buffer.len(),
                &mut result,
            )
        };
        if code == libc::ERANGE && capacity < 1024 * 1024 {
            capacity *= 2;
            continue;
        }
        if code != 0 {
            return Err(std::io::Error::from_raw_os_error(code).into());
        }
        if result.is_null() {
            return Err(anyhow!("effective OS account home unavailable"));
        }
        // SAFETY: успешный результат указывает на заполненную запись; pw_dir
        // проверяется и копируется до освобождения buffer.
        let entry = unsafe { entry.assume_init() };
        if entry.pw_dir.is_null() {
            return Err(anyhow!("effective OS account home unavailable"));
        }
        let home = PathBuf::from(OsStr::from_bytes(
            unsafe { CStr::from_ptr(entry.pw_dir) }.to_bytes(),
        ));
        if !home.is_absolute() {
            return Err(anyhow!("effective OS account home is not absolute"));
        }
        return Ok(home);
    }
}

/// Журнал привязан к неизменяемому ID, а не к порту, AW_PROFILE или AW_DATA_DIR.
/// Каталог создаётся только при явной инициализации.
fn canonical_state_directory(create: bool) -> Result<Option<PathBuf>> {
    #[cfg(windows)]
    let (base, suffix): (Option<PathBuf>, &[&str]) = (
        ::dirs::data_local_dir(),
        &["activitywatch", "aw-notify", "native-receipts"],
    );
    #[cfg(target_os = "macos")]
    let (base, suffix): (Option<PathBuf>, &[&str]) = (
        Some(account_home()?),
        &[
            "Library",
            "Application Support",
            "activitywatch",
            "aw-notify",
            "native-receipts",
        ],
    );
    #[cfg(all(unix, not(target_os = "macos")))]
    let (base, suffix): (Option<PathBuf>, &[&str]) = (
        Some(account_home()?),
        &[
            ".local",
            "state",
            "activitywatch",
            "aw-notify",
            "native-receipts",
        ],
    );
    #[cfg(not(any(windows, unix)))]
    let (base, suffix): (Option<PathBuf>, &[&str]) = (None, &[]);
    let mut path = base.ok_or_else(|| anyhow!("local user state directory unavailable"))?;
    check_directory(&path)?;
    for part in suffix {
        path.push(part);
        match fs::symlink_metadata(&path) {
            Ok(_) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                if !create {
                    return Ok(None);
                }
                let mut builder = fs::DirBuilder::new();
                #[cfg(unix)]
                {
                    use std::os::unix::fs::DirBuilderExt;
                    builder.mode(0o700);
                }
                match builder.create(&path) {
                    Ok(()) => sync_parent(&path)?,
                    Err(error) if error.kind() == std::io::ErrorKind::AlreadyExists => {}
                    Err(error) => return Err(error.into()),
                }
            }
            Err(error) => return Err(error.into()),
        }
        check_directory(&path)?;
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let metadata = fs::symlink_metadata(&path)?;
        if metadata.mode() & 0o077 != 0 || metadata.uid() != effective_uid() {
            return Err(anyhow!("schedule receipt directory must be private"));
        }
    }
    let path = path.canonicalize()?;
    check_directory(&path)?;
    Ok(Some(path))
}

fn sync_parent(path: &Path) -> Result<()> {
    #[cfg(unix)]
    File::open(
        path.parent()
            .ok_or_else(|| anyhow!("missing state directory"))?,
    )?
    .sync_all()?;
    #[cfg(not(unix))]
    let _ = path;
    Ok(())
}

fn open_state_file(path: &Path, write: bool, create: bool) -> Result<File> {
    let mut options = OpenOptions::new();
    options.read(true).write(write).create_new(create);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt;
        use windows_sys::Win32::Storage::FileSystem::{
            FILE_FLAG_OPEN_REPARSE_POINT, FILE_SHARE_READ, FILE_SHARE_WRITE,
        };
        // Запрещаем удаление открытого lock или журнала до освобождения handle.
        options
            .custom_flags(FILE_FLAG_OPEN_REPARSE_POINT)
            .share_mode(FILE_SHARE_READ | FILE_SHARE_WRITE);
    }
    let file = options.open(path)?;
    if !file.metadata()?.is_file() || !regular_file(path)? {
        return Err(anyhow!("invalid schedule state file"));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let opened = file.metadata()?;
        let named = fs::symlink_metadata(path)?;
        if opened.dev() != named.dev()
            || opened.ino() != named.ino()
            || opened.nlink() != 1
            || opened.uid() != effective_uid()
            || opened.mode() & 0o077 != 0
        {
            return Err(anyhow!("schedule state file identity changed"));
        }
    }
    #[cfg(windows)]
    {
        use std::os::windows::fs::MetadataExt;
        use std::os::windows::io::AsRawHandle;
        use windows_sys::Win32::Storage::FileSystem::{
            GetFileInformationByHandle, BY_HANDLE_FILE_INFORMATION,
        };
        if file.metadata()?.file_attributes() & 0x400 != 0 {
            return Err(anyhow!("schedule state cannot be a reparse point"));
        }
        let mut info = std::mem::MaybeUninit::<BY_HANDLE_FILE_INFORMATION>::uninit();
        // SAFETY: дескриптор открыт и буфер предназначен для структуры Win32.
        if unsafe { GetFileInformationByHandle(file.as_raw_handle(), info.as_mut_ptr()) } == 0 {
            return Err(std::io::Error::last_os_error().into());
        }
        if unsafe { info.assume_init() }.nNumberOfLinks != 1 {
            return Err(anyhow!("schedule state requires a single-link file"));
        }
    }
    Ok(file)
}

#[cfg(windows)]
fn require_local_disk(path: &Path) -> Result<()> {
    use std::path::{Component, Prefix};
    let drive = match path.components().next() {
        Some(Component::Prefix(prefix)) => match prefix.kind() {
            Prefix::Disk(drive) | Prefix::VerbatimDisk(drive) => drive,
            _ => return Err(anyhow!("schedule state requires a local disk")),
        },
        _ => return Err(anyhow!("schedule state requires a local disk")),
    };
    let root: Vec<u16> = format!("{}:\\", char::from(drive))
        .encode_utf16()
        .chain(Some(0))
        .collect();
    // DRIVE_FIXED = 3. Не допускаем переносимый журнал или сетевой диск.
    // SAFETY: root is a NUL-terminated UTF-16 drive root.
    let kind = unsafe { windows_sys::Win32::Storage::FileSystem::GetDriveTypeW(root.as_ptr()) };
    if kind != 3 {
        return Err(anyhow!("schedule state requires a local disk"));
    }
    Ok(())
}

fn load_state(path: &Path, profile_id: &str) -> Result<ScheduleState> {
    if !regular_file(path)? {
        return Err(anyhow!(
            "schedule state is missing; explicit recovery required"
        ));
    }
    let mut bytes = Vec::new();
    open_state_file(path, false, false)?
        .take((MAX_STATE_BYTES + 1) as u64)
        .read_to_end(&mut bytes)?;
    if bytes.len() > MAX_STATE_BYTES {
        return Err(anyhow!("schedule state exceeds its limit"));
    }
    let state: ScheduleState = serde_json::from_slice(&bytes)
        .map_err(|_| anyhow!("invalid schedule state; explicit recovery required"))?;
    let expected_version = if state.compacted_through.is_empty() {
        2
    } else {
        3
    };
    if state.version != expected_version
        || state.profile_id != profile_id
        || state.slots.len() > MAX_SLOTS
        || state
            .compacted_through
            .iter()
            .any(|(bucket, end)| !valid_bucket(bucket) || end.timestamp_nanos_opt().is_none())
    {
        return Err(anyhow!(
            "incompatible schedule state; explicit recovery required"
        ));
    }
    for key in state.slots.keys() {
        let (bucket, slot): (String, DateTime<Utc>) =
            serde_json::from_str(key).map_err(|_| anyhow!("invalid schedule receipt identity"))?;
        if !valid_bucket(&bucket)
            || slot.timestamp_nanos_opt().is_none()
            || serde_json::to_string(&(&bucket, slot))? != *key
        {
            return Err(anyhow!("invalid schedule receipt identity"));
        }
    }
    Ok(state)
}

fn valid_bucket(bucket: &str) -> bool {
    !bucket.is_empty()
        && bucket.len() <= 512
        && !matches!(bucket, "." | "..")
        && bucket
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.'))
}

fn persist_state(path: &Path, state: &ScheduleState, replace: bool) -> Result<()> {
    let bytes = serde_json::to_vec(state)?;
    if state.slots.len() > MAX_SLOTS || bytes.len() > MAX_STATE_BYTES {
        return Err(anyhow!(
            "schedule receipt capacity reached; explicit retention decision required"
        ));
    }
    if regular_file(path)? != replace {
        return Err(anyhow!("schedule journal existence changed"));
    }
    let tmp = path.with_extension(format!(
        "tmp-{}-{}",
        std::process::id(),
        Utc::now()
            .timestamp_nanos_opt()
            .ok_or_else(|| anyhow!("invalid clock"))?
    ));
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options.open(&tmp)?;
    let result = (|| -> Result<()> {
        file.write_all(&bytes)?;
        file.sync_all()?;
        drop(file);
        #[cfg(windows)]
        {
            use std::os::windows::ffi::OsStrExt;
            use windows_sys::Win32::Storage::FileSystem::{
                MoveFileExW, MOVEFILE_REPLACE_EXISTING, MOVEFILE_WRITE_THROUGH,
            };
            let from: Vec<u16> = tmp.as_os_str().encode_wide().chain(Some(0)).collect();
            let to: Vec<u16> = path.as_os_str().encode_wide().chain(Some(0)).collect();
            // SAFETY: both paths are NUL-terminated UTF-16 buffers.
            if unsafe {
                MoveFileExW(
                    from.as_ptr(),
                    to.as_ptr(),
                    MOVEFILE_WRITE_THROUGH
                        | if replace {
                            MOVEFILE_REPLACE_EXISTING
                        } else {
                            0
                        },
                )
            } == 0
            {
                return Err(std::io::Error::last_os_error().into());
            }
        }
        #[cfg(not(windows))]
        {
            // Стабильный lock удерживается и каталог закрыт для других
            // пользователей. Одна rename не оставляет hard-link crash gap.
            if regular_file(path)? != replace {
                return Err(anyhow!("schedule journal existence changed"));
            }
            fs::rename(&tmp, path)?;
        }
        sync_parent(path)?;
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(&tmp);
    }
    result
}

/// Стабильный lock-файл никогда не заменяется. До записи READY_MARKER
/// доставка невозможна; явный init может завершить только пустой журнал.
fn lock_state(
    dir: &Path,
    profile_id: &str,
    initialize: bool,
) -> Result<Option<(File, PathBuf, ScheduleState)>> {
    let path = dir.join(format!("native-notify-{profile_id}.json"));
    let lock_path = path.with_extension("lock");
    let mut lock = if regular_file(&lock_path)? {
        open_state_file(&lock_path, true, false)?
    } else {
        if regular_file(&path)? {
            return Err(anyhow!(
                "schedule lock is missing; explicit recovery required"
            ));
        }
        if !initialize {
            return Ok(None);
        }
        match open_state_file(&lock_path, true, true) {
            Ok(file) => file,
            Err(error)
                if error
                    .downcast_ref::<std::io::Error>()
                    .is_some_and(|e| e.kind() == std::io::ErrorKind::AlreadyExists) =>
            {
                open_state_file(&lock_path, true, false)?
            }
            Err(error) => return Err(error),
        }
    };
    lock.try_lock()
        .map_err(|_| anyhow!("schedule state is locked or locking is unavailable"))?;
    let mut marker = Vec::new();
    (&mut lock)
        .take((READY_MARKER.len() + 1) as u64)
        .read_to_end(&mut marker)?;
    if marker == READY_MARKER {
        let state = load_state(&path, profile_id)?;
        if initialize {
            // Повтор init после неопределённого sync подтверждает оба файла.
            open_state_file(&path, true, false)?.sync_all()?;
            lock.sync_all()?;
            sync_parent(&lock_path)?;
        }
        return Ok(Some((lock, path, state)));
    }
    if !READY_MARKER.starts_with(&marker) {
        return Err(anyhow!(
            "invalid schedule lock marker; explicit recovery required"
        ));
    }
    if !initialize {
        return Err(anyhow!(
            "schedule state initialization incomplete; rerun --initialize-state"
        ));
    }
    let state = if regular_file(&path)? {
        let state = load_state(&path, profile_id)?;
        if !state.slots.is_empty() || !state.compacted_through.is_empty() {
            return Err(anyhow!(
                "nonempty journal has no ready marker; explicit recovery required"
            ));
        }
        state
    } else {
        if !marker.is_empty() {
            return Err(anyhow!(
                "schedule journal missing after initialization started; explicit recovery required"
            ));
        }
        let state = ScheduleState {
            version: 2,
            profile_id: profile_id.into(),
            slots: BTreeMap::new(),
            compacted_through: BTreeMap::new(),
        };
        persist_state(&path, &state, false)?;
        state
    };
    // В том числе после прерванной первой публикации: journal durable до ready.
    open_state_file(&path, true, false)?.sync_all()?;
    sync_parent(&path)?;
    lock.write_all(&READY_MARKER[marker.len()..])?;
    lock.sync_all()?;
    sync_parent(&lock_path)?;
    Ok(Some((lock, path, state)))
}

fn report_preview(
    args: &NativeSchedule,
    end: Option<DateTime<Utc>>,
    status: &str,
    seconds: Option<f64>,
) {
    println!(
        "{}",
        serde_json::json!({
            "preview": true, "profile_id": args.profile_id, "bucket": args.bucket,
            "time_zone": args.time_zone, "slot_end": end,
            "slot_start": end.and_then(|end| end.checked_sub_signed(Duration::hours(1))),
            "status": status, "would_deliver": status == "eligible",
            "duration_seconds": seconds, "notification_sent": false, "receipt_written": false
        })
    );
}

pub fn run_native_schedule(port: u16, args: &NativeSchedule, preview: bool) -> Result<()> {
    use aw_client_rust::native::{valid_profile_id, NativeClient};
    if !valid_profile_id(&args.profile_id) || port == 0 || !valid_bucket(&args.bucket) {
        return Err(anyhow!("invalid native profile, bucket or port"));
    }
    if preview && args.initialize_state {
        return Err(anyhow!("preview cannot initialize schedule state"));
    }
    if args.watch && (preview || args.initialize_state) {
        return Err(anyhow!(
            "watch requires delivery mode and an initialized state"
        ));
    }
    let slot = args.slot(Utc::now())?;
    if let Some(before) = args.compact_before {
        if args.watch || args.initialize_state {
            return Err(anyhow!("compaction requires a separate invocation"));
        }
        NativeClient::for_profile(port, &args.profile_id)?.verify_durable()?;
        let dir =
            canonical_state_directory(false)?.ok_or_else(|| anyhow!("schedule state missing"))?;
        let (_lock, path, original) = lock_state(&dir, &args.profile_id, false)?
            .ok_or_else(|| anyhow!("schedule state missing"))?;
        let mut state = original.clone();
        let count = state.compact(&args.bucket, before, Utc::now())?;
        let write = count != 0 && !preview;
        if write {
            // Сначала сохраняем полную историю в новом файле. Сбой архивации
            // не меняет рабочий журнал. Граница и слоты публикуются вместе.
            let archive = path.with_extension(format!(
                "archive-{}.json",
                Utc::now()
                    .timestamp_nanos_opt()
                    .ok_or_else(|| anyhow!("invalid clock"))?
            ));
            let mut file = open_state_file(&archive, true, true)?;
            file.write_all(&serde_json::to_vec(&original)?)?;
            file.sync_all()?;
            sync_parent(&archive)?;
            persist_state(&path, &state, true)?;
        }
        println!(
            "{}",
            serde_json::json!({
                "preview": preview, "notification_sent": false, "receipt_written": write,
                "compactable_slots": count, "remaining_slots": state.slots.len(),
                "compacted_through": state.compacted_through.get(&args.bucket),
                "uncertain_slots": state.slots.values().filter(|d| matches!(d, Delivery::Claimed { .. })).count()
            })
        );
        return Ok(());
    }
    if args.watch {
        return watch_native_schedule(port, args);
    }
    if args.initialize_state {
        let client = NativeClient::for_profile(port, &args.profile_id)?;
        client.verify_durable()?;
        let dir = canonical_state_directory(true)?
            .ok_or_else(|| anyhow!("missing canonical schedule directory"))?;
        let (_lock, _, _) = lock_state(&dir, &args.profile_id, true)?
            .ok_or_else(|| anyhow!("schedule initialization did not complete"))?;
        println!(
            "{}",
            serde_json::json!({"profile_id": args.profile_id, "state": "ready", "notification_sent": false})
        );
        return Ok(());
    }
    let Some(end) = slot else {
        if preview {
            report_preview(args, None, "not_due", None);
        }
        return Ok(());
    };
    let client = NativeClient::for_profile(port, &args.profile_id)?;
    run_native_schedule_slot(&client, args, end, preview, || false).map(|_| ())
}

fn watch_native_schedule(port: u16, args: &NativeSchedule) -> Result<()> {
    use aw_client_rust::native::NativeClient;
    if args.paused {
        return Ok(());
    }
    let stopped = Arc::new(AtomicBool::new(false));
    let handler_stopped = Arc::clone(&stopped);
    let (wake, wait) = std::sync::mpsc::sync_channel(1);
    ctrlc::set_handler(move || {
        handler_stopped.store(true, Ordering::Release);
        let _ = wake.try_send(());
    })?;
    let should_stop = || stopped.load(Ordering::Acquire);
    let client = NativeClient::for_profile(port, &args.profile_id)?;
    if should_stop() {
        return Ok(());
    }
    client.verify_durable()?;
    if should_stop() || !client.notifications_enabled()? || should_stop() {
        return Ok(());
    }
    // Запуск не инициализирует и не восстанавливает журнал автоматически.
    let dir = canonical_state_directory(false)?
        .ok_or_else(|| anyhow!("schedule state missing; explicit --initialize-state required"))?;
    let state = lock_state(&dir, &args.profile_id, false)?
        .ok_or_else(|| anyhow!("schedule state missing; explicit --initialize-state required"))?;
    drop(state);
    let mut last_attempted_slot = None;
    loop {
        // Отзыв opt-in, смена профиля или недоступность Engine завершают
        // процесс. Повторный запуск всегда требует явного действия.
        if should_stop() || !client.notifications_enabled()? || should_stop() {
            return Ok(());
        }
        if let Some(end) = args.slot(Utc::now())? {
            if last_attempted_slot != Some(end) {
                if run_native_schedule_slot(&client, args, end, false, &should_stop)?
                    == SlotOutcome::Stop
                {
                    return Ok(());
                }
                last_attempted_slot = Some(end);
            }
        }
        // Ограниченная частота проверки согласия; запросы событий выполняются
        // лишь для выбранных слотов. Durable journal остаётся источником dedup.
        match wait.recv_timeout(std::time::Duration::from_secs(30)) {
            Err(std::sync::mpsc::RecvTimeoutError::Timeout) => continue,
            _ => return Ok(()),
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
enum SlotOutcome {
    Continue,
    Stop,
}

#[derive(Debug, PartialEq, Eq)]
enum Eligibility {
    Eligible,
    Skip,
    Stop,
}

fn slot_eligibility(
    args: &NativeSchedule,
    end: DateTime<Utc>,
    should_stop: &impl Fn() -> bool,
    enabled: impl FnOnce() -> Result<bool>,
    now: impl FnOnce() -> DateTime<Utc>,
) -> Result<Eligibility> {
    if should_stop() || !enabled()? || should_stop() {
        return Ok(Eligibility::Stop);
    }
    // Check the time after the potentially blocking opt-in request.
    if args.slot(now())? != Some(end) {
        return Ok(Eligibility::Skip);
    }
    Ok(Eligibility::Eligible)
}

fn run_native_schedule_slot(
    client: &aw_client_rust::native::NativeClient,
    args: &NativeSchedule,
    end: DateTime<Utc>,
    preview: bool,
    should_stop: impl Fn() -> bool,
) -> Result<SlotOutcome> {
    if should_stop() {
        return Ok(SlotOutcome::Stop);
    }
    let start = end
        .checked_sub_signed(Duration::hours(1))
        .ok_or_else(|| anyhow!("invalid schedule interval"))?;
    client.verify_durable()?;
    if should_stop() || !client.notifications_enabled()? || should_stop() {
        if preview {
            report_preview(args, Some(end), "disabled", None);
        }
        return Ok(SlotOutcome::Stop);
    }
    let state = match canonical_state_directory(false)? {
        Some(dir) => lock_state(&dir, &args.profile_id, false)?,
        None => None,
    };
    let Some((lock, state_path, mut state)) = state else {
        if preview {
            report_preview(args, Some(end), "state_uninitialized", None);
            return Ok(SlotOutcome::Continue);
        }
        return Err(anyhow!(
            "schedule state missing; explicit --initialize-state required"
        ));
    };
    let key = serde_json::to_string(&(&args.bucket, end))?;
    if let Some(status) = state.slots.get(&key) {
        if preview {
            let status = match status {
                Delivery::Claimed { .. } => "delivery_uncertain",
                Delivery::Delivered { .. } => "already_delivered",
                Delivery::Suppressed { .. } => "suppressed",
            };
            report_preview(args, Some(end), status, None);
            return Ok(SlotOutcome::Continue);
        }
        if matches!(status, Delivery::Claimed { .. }) {
            return Err(anyhow!(
                "previous delivery outcome is uncertain; automatic retry suppressed"
            ));
        }
        return Ok(SlotOutcome::Continue);
    }
    if state.compacted(&args.bucket, end) {
        if preview {
            report_preview(args, Some(end), "compacted", None);
        }
        return Ok(SlotOutcome::Continue);
    }
    if state.slots.len() >= MAX_SLOTS {
        if preview {
            report_preview(args, Some(end), "receipt_capacity_reached", None);
            return Ok(SlotOutcome::Continue);
        }
        return Err(anyhow!(
            "schedule receipt limit ({MAX_SLOTS}) reached: use --compact-before <RFC3339> for a bucket with old finalized receipts; uncertain deliveries cannot be compacted"
        ));
    }
    if should_stop() {
        return Ok(SlotOutcome::Stop);
    }
    let Some(seconds) = crate::native_summary(client, &args.bucket, start, end, &should_stop)?
    else {
        if preview {
            report_preview(args, Some(end), "disabled", None);
        }
        return Ok(SlotOutcome::Stop);
    };
    let eligibility = slot_eligibility(
        args,
        end,
        &should_stop,
        || Ok(client.notifications_enabled()?),
        Utc::now,
    )?;
    if eligibility != Eligibility::Eligible {
        if preview {
            report_preview(args, Some(end), "no_longer_eligible", None);
        }
        return Ok(if eligibility == Eligibility::Stop {
            SlotOutcome::Stop
        } else {
            SlotOutcome::Continue
        });
    }
    if preview {
        report_preview(args, Some(end), "eligible", Some(seconds));
        return Ok(SlotOutcome::Continue);
    }
    // Завершаем durability lock marker перед первым возможным claim.
    lock.sync_all()?;
    sync_parent(&state_path)?;
    // Сначала durable claim, затем внешний эффект. После сбоя между ними
    // повтор запрещён: backend уведомлений не поддерживает idempotency key.
    let claimed_at = Utc::now();
    state
        .slots
        .insert(key.clone(), Delivery::Claimed { claimed_at });
    persist_state(&state_path, &state, true)?;
    let eligibility = slot_eligibility(
        args,
        end,
        &should_stop,
        || Ok(client.notifications_enabled()?),
        Utc::now,
    )?;
    if eligibility != Eligibility::Eligible || should_stop() {
        state.slots.insert(key, Delivery::Suppressed { claimed_at });
        persist_state(&state_path, &state, true)?;
        return Ok(if eligibility == Eligibility::Stop || should_stop() {
            SlotOutcome::Stop
        } else {
            SlotOutcome::Continue
        });
    }
    crate::deliver_native_summary(seconds, false)?;
    state.slots.insert(
        key,
        Delivery::Delivered {
            claimed_at,
            delivered_at: Utc::now(),
        },
    );
    persist_state(&state_path, &state, true)?;
    Ok(SlotOutcome::Continue)
}

pub fn to_utc(time: &Zoned) -> Result<DateTime<Utc>> {
    let nanos = time.timestamp().as_nanosecond();
    DateTime::from_timestamp(
        nanos.div_euclid(1_000_000_000) as i64,
        nanos.rem_euclid(1_000_000_000) as u32,
    )
    .ok_or_else(|| anyhow!("Timestamp is out of range"))
}

/// The logical day `now` belongs to: days start at 04:00, so 02:00 is still yesterday.
#[cfg(any(feature = "legacy", test))]
pub fn logical_date(now: &Zoned) -> Result<Date> {
    let offset = crate::TIME_OFFSET.num_hours().hours();
    Ok(now.datetime().checked_sub(offset)?.date())
}

/// Bounds of the logical day containing `date`, from 04:00 to 04:00.
/// Each boundary resolves on its own calendar date, preserving 23/25-hour days.
#[cfg(any(feature = "legacy", test))]
pub fn day_bounds(date: &Zoned) -> Result<(DateTime<Utc>, DateTime<Utc>)> {
    let start = logical_date(date)?.at(crate::TIME_OFFSET.num_hours() as i8, 0, 0, 0);
    let timezone = date.time_zone();
    Ok((
        to_utc(&start.to_zoned(timezone.clone())?)?,
        to_utc(&start.tomorrow()?.to_zoned(timezone.clone())?)?,
    ))
}

/// Next civil hour: Jiff shifts gaps forward and chooses the earlier fold.
#[cfg(any(feature = "legacy", test))]
pub fn next_hour_delay(now: &Zoned) -> Result<std::time::Duration> {
    let next = now
        .datetime()
        .checked_add(1.hour())?
        .round(DateTimeRound::from(Unit::Hour).mode(RoundMode::Floor))?
        .to_zoned(now.time_zone().clone())?
        // A half-hour gap can resolve 02:00 to 02:30; keep check-ins on the hour.
        .round(ZonedRound::from(Unit::Hour).mode(RoundMode::Ceil))?;
    Ok(now.duration_until(&next).try_into()?)
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Duration;

    fn schedule(zone: &str, hours: Vec<u8>) -> NativeSchedule {
        NativeSchedule {
            profile_id: "a".repeat(32),
            bucket: "synthetic".into(),
            initialize_state: false,
            compact_before: None,
            watch: false,
            time_zone: zone.into(),
            at_hour: hours,
            paused: false,
            pause_until: None,
            dnd_start_hour: None,
            dnd_end_hour: None,
        }
    }

    #[test]
    fn full_journal_compacts_only_finalized_slots_and_blocks_replay() -> Result<()> {
        let mut state: ScheduleState =
            serde_json::from_str(r#"{"version":2,"profile_id":"test","slots":{}}"#)?;
        let start: DateTime<Utc> = "2025-01-01T00:00:00Z".parse()?;
        let key = |bucket: &str, hour: i64| {
            serde_json::to_string(&(bucket, start + Duration::hours(hour)))
        };
        let uncertain = Delivery::Claimed { claimed_at: start };
        let delivered = Delivery::Delivered {
            claimed_at: start,
            delivered_at: start,
        };
        state.slots.insert(key("a", 0)?, uncertain);
        state.slots.insert(key("b", 1)?, delivered);
        state.slots.insert(key("a", 2)?, delivered);
        for hour in 3..MAX_SLOTS as i64 {
            state
                .slots
                .insert(key("a", hour)?, Delivery::Suppressed { claimed_at: start });
        }
        assert_eq!(state.slots.len(), MAX_SLOTS);
        let before = start + Duration::hours(4);
        let now = start + Duration::days(200);
        assert!(state.compact("a", now, now).is_err());
        assert_eq!(state.slots.len(), MAX_SLOTS);
        assert_eq!(state.compact("a", before, now)?, 2);
        let mut restored: ScheduleState = serde_json::from_slice(&serde_json::to_vec(&state)?)?;
        assert_eq!(restored.version, 3);
        assert_eq!(restored.slots.len(), MAX_SLOTS - 2);
        assert!(restored.slots.get(&key("a", 0)?) == Some(&uncertain));
        assert!(restored.slots.get(&key("b", 1)?) == Some(&delivered));
        assert!(restored.slots.contains_key(&key("a", 4)?));
        assert!(restored.compacted("a", start + Duration::hours(1)));
        assert!(restored.compacted("a", start + Duration::hours(3)));
        assert!(!restored.compacted("a", before));
        assert!(!restored.compacted("b", start));
        assert_eq!(restored.compact("a", start + Duration::hours(2), now)?, 0);
        assert!(restored.compacted("a", start + Duration::hours(3)));
        assert_eq!(restored.compact("a", before + Duration::hours(1), now)?, 1);
        assert!(restored.compacted("a", before));
        Ok(())
    }

    #[test]
    fn duplicate_receipts_and_boundaries_are_rejected() {
        for json in [
            r#"{"version":2,"profile_id":"test","slots":{"a":{"status":"claimed","claimed_at":"2025-01-01T00:00:00Z"},"a":{"status":"suppressed","claimed_at":"2025-01-01T00:00:00Z"}}}"#,
            r#"{"version":3,"profile_id":"test","slots":{},"compacted_through":{"a":"2025-01-02T00:00:00Z","a":"2025-01-01T00:00:00Z"}}"#,
        ] {
            assert!(serde_json::from_str::<ScheduleState>(json).is_err());
        }
    }

    #[test]
    fn native_watch_rejects_preview_and_initialization_before_connecting() {
        let mut args = schedule("Europe/Berlin", vec![10]);
        args.watch = true;
        assert!(run_native_schedule(5600, &args, true).is_err());
        args.initialize_state = true;
        assert!(run_native_schedule(5600, &args, false).is_err());
        args.initialize_state = false;
        args.compact_before = Some(Utc::now());
        assert!(run_native_schedule(5600, &args, false).is_err());
        args.watch = false;
        args.initialize_state = true;
        assert!(run_native_schedule(5600, &args, false).is_err());
    }

    #[test]
    fn native_watch_eligibility_checks_opt_in_before_current_slot() -> Result<()> {
        use std::cell::Cell;
        let args = schedule("UTC", vec![10]);
        let end: DateTime<Utc> = "2026-01-01T10:00:00Z".parse()?;
        let now = Cell::new(end + Duration::minutes(59));
        let eligibility = slot_eligibility(
            &args,
            end,
            &|| false,
            || {
                now.set(end + Duration::hours(1));
                Ok(true)
            },
            || now.get(),
        )?;
        assert_eq!(eligibility, Eligibility::Skip);
        assert_eq!(
            slot_eligibility(
                &args,
                end,
                &|| false,
                || Ok(false),
                || panic!("revoked opt-in")
            )?,
            Eligibility::Stop
        );
        assert_eq!(
            slot_eligibility(
                &args,
                end,
                &|| true,
                || panic!("already stopped"),
                || panic!("already stopped")
            )?,
            Eligibility::Stop
        );
        Ok(())
    }

    #[test]
    fn native_schedule_init_recovers_only_before_delivery() -> Result<()> {
        let dir = std::env::temp_dir().join(format!(
            "aw-notify-init-{}-{}",
            std::process::id(),
            Utc::now().timestamp_nanos_opt().unwrap()
        ));
        let mut builder = fs::DirBuilder::new();
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        builder.create(&dir)?;
        let result = (|| -> Result<()> {
            let id = "a".repeat(32);
            let path = dir.join(format!("native-notify-{id}.json"));
            let lock_path = path.with_extension("lock");
            assert!(lock_state(&dir, &id, false)?.is_none());
            assert!(!lock_path.exists());
            // Сбой после создания lock, до первой публикации журнала.
            drop(open_state_file(&lock_path, true, true)?);
            assert!(lock_state(&dir, &id, false).is_err());
            let (lock, _, state) = lock_state(&dir, &id, true)?.unwrap();
            assert!(state.slots.is_empty());
            drop(lock);
            assert_eq!(fs::read(&lock_path)?, READY_MARKER);
            // После ready исчезновение журнала блокирует даже явный init.
            fs::remove_file(&path)?;
            assert!(lock_state(&dir, &id, false).is_err());
            assert!(lock_state(&dir, &id, true).is_err());

            let id = "b".repeat(32);
            let path = dir.join(format!("native-notify-{id}.json"));
            let mut lock = open_state_file(&path.with_extension("lock"), true, true)?;
            let state = ScheduleState {
                version: 2,
                profile_id: id.clone(),
                slots: BTreeMap::new(),
                compacted_through: BTreeMap::new(),
            };
            persist_state(&path, &state, false)?;
            lock.write_all(&READY_MARKER[..4])?;
            drop(lock);
            // Сбой между публикацией пустого журнала и durable ready.
            assert!(lock_state(&dir, &id, false).is_err());
            let (lock, _, state) = lock_state(&dir, &id, true)?.unwrap();
            assert!(state.slots.is_empty());
            drop(lock);
            assert_eq!(fs::read(path.with_extension("lock"))?, READY_MARKER);
            Ok(())
        })();
        fs::remove_dir_all(&dir)?;
        result
    }

    #[test]
    fn native_schedule_uses_one_slot_for_both_dst_folds() -> Result<()> {
        let args = schedule("America/New_York", vec![1, 2]);
        let first = args.slot("2026-11-01T05:30:00Z".parse()?)?;
        let second = args.slot("2026-11-01T06:30:00Z".parse()?)?;
        assert_eq!(first, Some("2026-11-01T05:00:00Z".parse()?));
        assert_eq!(first, second);
        assert_eq!(
            schedule("America/New_York", vec![2]).slot("2026-03-08T07:30:00Z".parse()?)?,
            None
        );
        Ok(())
    }

    #[test]
    fn native_schedule_respects_wrapping_dnd_and_pause() -> Result<()> {
        let mut args = schedule("Europe/Berlin", vec![3, 10, 23]);
        args.dnd_start_hour = Some(22);
        args.dnd_end_hour = Some(6);
        assert_eq!(args.slot("2026-01-01T22:15:00Z".parse()?)?, None);
        assert_eq!(args.slot("2026-01-02T02:15:00Z".parse()?)?, None);
        let morning = "2026-01-02T09:15:00Z".parse()?;
        assert!(args.slot(morning)?.is_some());
        args.pause_until = Some("2026-01-02T09:30:00Z".parse()?);
        assert_eq!(args.slot(morning)?, None);
        args.paused = true;
        assert_eq!(args.slot("2026-01-02T09:45:00Z".parse()?)?, None);
        Ok(())
    }

    #[test]
    fn daily_boundaries_stay_at_four_across_dst() -> Result<()> {
        for (date, hours) in [("2026-03-07", 23), ("2026-10-31", 25), ("2026-01-01", 24)] {
            let now: Zoned = format!("{date}T12:00[America/New_York]").parse()?;
            let (start, end) = day_bounds(&now)?;
            assert_eq!(end - start, Duration::hours(hours));
            for boundary in [start, end] {
                let local = jiff::Timestamp::from_second(boundary.timestamp())?
                    .to_zoned(now.time_zone().clone());
                assert_eq!(local.hour(), 4);
            }
        }
        Ok(())
    }

    #[test]
    fn hourly_checkins_follow_jiff_transition_policy() -> Result<()> {
        for (input, minutes) in [
            ("2026-03-08T01:30-05:00[America/New_York]", 30),
            ("2026-11-01T00:30-04:00[America/New_York]", 30),
            ("2026-11-01T01:00-04:00[America/New_York]", 120),
            ("2026-11-01T01:30-05:00[America/New_York]", 30),
            ("2026-01-01T23:00[Asia/Kathmandu]", 60),
            ("2026-04-05T01:15[Australia/Lord_Howe]", 75),
            ("2026-10-04T01:45[Australia/Lord_Howe]", 45),
            ("2026-10-04T02:30[Australia/Lord_Howe]", 30),
        ] {
            assert_eq!(
                next_hour_delay(&input.parse()?)?,
                std::time::Duration::from_secs(minutes * 60)
            );
        }
        Ok(())
    }

    /// Between 00:00 and 04:00 local, "today" is still the logical day that
    /// started at 04:00 on the previous calendar date.
    #[test]
    fn day_bounds_contain_now_before_day_start_offset() -> Result<()> {
        for input in [
            "2026-01-02T02:00[Europe/Stockholm]",
            "2026-01-02T00:30[America/New_York]",
            "2026-01-02T03:59[Asia/Tokyo]",
            "2026-01-02T04:00[Europe/Stockholm]",
            "2026-01-02T23:59[Europe/Stockholm]",
        ] {
            let now: Zoned = input.parse()?;
            let (start, end) = day_bounds(&now)?;
            let now_utc = to_utc(&now)?;
            assert!(
                start <= now_utc && now_utc < end,
                "{input}: window {start}..{end} does not contain now ({now_utc})"
            );
        }
        Ok(())
    }
}
