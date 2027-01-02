// Copyright 2026 Nowledge
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::num::NonZeroUsize;
use std::path::{Path, PathBuf};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum StorageMediaKind {
    Rotational,
    NonRotational,
    Memory,
    Network,
    Virtual,
    #[default]
    Unknown,
}

impl StorageMediaKind {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Rotational => "rotational",
            Self::NonRotational => "non_rotational",
            Self::Memory => "memory",
            Self::Network => "network",
            Self::Virtual => "virtual",
            Self::Unknown => "unknown",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum StorageDeviceDiscoverySource {
    LinuxSysfs,
    AppleFileSystem,
    WindowsStorageQuery,
    HostProvided,
    #[default]
    Unsupported,
}

impl StorageDeviceDiscoverySource {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::LinuxSysfs => "linux_sysfs",
            Self::AppleFileSystem => "apple_filesystem",
            Self::WindowsStorageQuery => "windows_storage_query",
            Self::HostProvided => "host_provided",
            Self::Unsupported => "unsupported",
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct StorageDeviceProfile {
    pub media_kind: StorageMediaKind,
    pub queue_depth_hint: Option<NonZeroUsize>,
    pub discovery_source: StorageDeviceDiscoverySource,
}

impl StorageDeviceProfile {
    pub fn detect(database_path: impl AsRef<Path>) -> Self {
        let path =
            nearest_existing_path(database_path.as_ref()).unwrap_or_else(|| PathBuf::from("."));
        detect_platform_device(&path)
    }

    pub const fn host_provided(
        media_kind: StorageMediaKind,
        queue_depth_hint: Option<NonZeroUsize>,
    ) -> Self {
        Self {
            media_kind,
            queue_depth_hint,
            discovery_source: StorageDeviceDiscoverySource::HostProvided,
        }
    }
}

fn nearest_existing_path(path: &Path) -> Option<PathBuf> {
    path.ancestors()
        .find(|candidate| !candidate.as_os_str().is_empty() && candidate.exists())
        .map(Path::to_path_buf)
}

#[cfg(target_os = "linux")]
fn detect_platform_device(path: &Path) -> StorageDeviceProfile {
    use std::os::unix::fs::MetadataExt;

    let Some(device) = std::fs::metadata(path).ok().map(|metadata| metadata.dev()) else {
        return StorageDeviceProfile::default();
    };
    let (major, minor) = linux_device_numbers(device);
    let sysfs_path = PathBuf::from(format!("/sys/dev/block/{major}:{minor}"));
    detect_linux_sysfs_device(&sysfs_path).unwrap_or_default()
}

#[cfg(any(target_os = "linux", test))]
fn linux_device_numbers(device: u64) -> (u64, u64) {
    let major = ((device & 0x0000_0000_000f_ff00) >> 8) | ((device & 0xffff_f000_0000_0000) >> 32);
    let minor = (device & 0x0000_0000_0000_00ff) | ((device & 0x0000_0fff_fff0_0000) >> 12);
    (major, minor)
}

#[cfg(any(target_os = "linux", test))]
fn detect_linux_sysfs_device(path: &Path) -> Option<StorageDeviceProfile> {
    let mut current = std::fs::canonicalize(path).ok()?;
    loop {
        let queue = current.join("queue");
        let media_kind = std::fs::read_to_string(queue.join("rotational"))
            .ok()
            .and_then(|value| parse_linux_rotational(&value));
        let queue_depth_hint = std::fs::read_to_string(queue.join("nr_requests"))
            .ok()
            .and_then(|value| value.trim().parse::<usize>().ok())
            .and_then(NonZeroUsize::new);
        if media_kind.is_some() || queue_depth_hint.is_some() {
            return Some(StorageDeviceProfile {
                media_kind: media_kind.unwrap_or(StorageMediaKind::Unknown),
                queue_depth_hint,
                discovery_source: StorageDeviceDiscoverySource::LinuxSysfs,
            });
        }
        current = current.parent()?.to_path_buf();
    }
}

#[cfg(any(target_os = "linux", test))]
fn parse_linux_rotational(value: &str) -> Option<StorageMediaKind> {
    match value.trim() {
        "0" => Some(StorageMediaKind::NonRotational),
        "1" => Some(StorageMediaKind::Rotational),
        _ => None,
    }
}

#[cfg(any(target_os = "macos", target_os = "ios"))]
fn detect_platform_device(path: &Path) -> StorageDeviceProfile {
    let Some(file_system) = apple_file_system_type(path) else {
        return StorageDeviceProfile::default();
    };
    StorageDeviceProfile {
        media_kind: classify_apple_file_system(&file_system),
        queue_depth_hint: None,
        discovery_source: StorageDeviceDiscoverySource::AppleFileSystem,
    }
}

#[cfg(any(target_os = "macos", target_os = "ios", test))]
fn classify_apple_file_system(file_system: &str) -> StorageMediaKind {
    match file_system {
        "apfs" | "hfs" => StorageMediaKind::NonRotational,
        "tmpfs" => StorageMediaKind::Memory,
        "nfs" | "smbfs" | "webdav" | "afpfs" => StorageMediaKind::Network,
        "devfs" | "procfs" => StorageMediaKind::Virtual,
        _ => StorageMediaKind::Unknown,
    }
}

#[cfg(any(target_os = "macos", target_os = "ios"))]
#[expect(unsafe_code, reason = "Apple filesystem type detection FFI")]
fn apple_file_system_type(path: &Path) -> Option<String> {
    use std::ffi::CString;
    use std::mem::MaybeUninit;
    use std::os::unix::ffi::OsStrExt;

    let path = CString::new(path.as_os_str().as_bytes()).ok()?;
    let mut statistics = MaybeUninit::<libc::statfs>::uninit();
    // SAFETY: path is NUL-terminated and statfs writes into the sized output buffer.
    if unsafe { libc::statfs(path.as_ptr(), statistics.as_mut_ptr()) } != 0 {
        return None;
    }
    // SAFETY: the successful statfs call initialized statistics.
    let statistics = unsafe { statistics.assume_init() };
    let bytes = statistics
        .f_fstypename
        .iter()
        .copied()
        .take_while(|byte| *byte != 0)
        .map(|byte| byte as u8)
        .collect::<Vec<_>>();
    String::from_utf8(bytes).ok()
}

#[cfg(any(windows, test))]
const WIN_DRIVE_REMOVABLE: u32 = 2;
#[cfg(any(windows, test))]
const WIN_DRIVE_FIXED: u32 = 3;
#[cfg(any(windows, test))]
const WIN_DRIVE_REMOTE: u32 = 4;
#[cfg(any(windows, test))]
const WIN_DRIVE_RAMDISK: u32 = 6;
#[cfg(any(windows, test))]
const WIN_BUS_TYPE_VIRTUAL: u32 = 14;
#[cfg(any(windows, test))]
const WIN_BUS_TYPE_FILE_BACKED_VIRTUAL: u32 = 15;
#[cfg(any(windows, test))]
const WIN_BUS_TYPE_NVME: u32 = 17;

#[cfg(any(windows, test))]
fn classify_windows_storage(
    drive_type: u32,
    bus_type: Option<u32>,
    incurs_seek_penalty: Option<bool>,
) -> (StorageMediaKind, Option<NonZeroUsize>) {
    match drive_type {
        WIN_DRIVE_REMOTE => return (StorageMediaKind::Network, None),
        WIN_DRIVE_RAMDISK => return (StorageMediaKind::Memory, None),
        WIN_DRIVE_FIXED | WIN_DRIVE_REMOVABLE => {}
        _ => return (StorageMediaKind::Unknown, None),
    }
    if matches!(
        bus_type,
        Some(WIN_BUS_TYPE_VIRTUAL | WIN_BUS_TYPE_FILE_BACKED_VIRTUAL)
    ) {
        return (StorageMediaKind::Virtual, None);
    }
    match incurs_seek_penalty {
        Some(true) => (StorageMediaKind::Rotational, None),
        Some(false) => {
            let queue_depth = (bus_type == Some(WIN_BUS_TYPE_NVME))
                .then(|| NonZeroUsize::new(16))
                .flatten();
            (StorageMediaKind::NonRotational, queue_depth)
        }
        None if bus_type == Some(WIN_BUS_TYPE_NVME) => {
            (StorageMediaKind::NonRotational, NonZeroUsize::new(16))
        }
        None => (StorageMediaKind::Unknown, None),
    }
}

#[cfg(any(windows, test))]
fn windows_volume_device_path(volume_root: &[u16]) -> Option<Vec<u16>> {
    let mut trimmed = volume_root;
    while trimmed.last() == Some(&0) {
        trimmed = &trimmed[..trimmed.len() - 1];
    }
    while trimmed.last() == Some(&(b'\\' as u16)) {
        trimmed = &trimmed[..trimmed.len() - 1];
    }
    if trimmed.is_empty() {
        return None;
    }
    let mut device = Vec::with_capacity(trimmed.len() + 5);
    let has_device_prefix = trimmed.len() >= 4
        && trimmed[0] == b'\\' as u16
        && trimmed[1] == b'\\' as u16
        && (trimmed[2] == b'?' as u16 || trimmed[2] == b'.' as u16)
        && trimmed[3] == b'\\' as u16;
    if !has_device_prefix {
        device.extend_from_slice(&[b'\\' as u16, b'\\' as u16, b'.' as u16, b'\\' as u16]);
    }
    device.extend_from_slice(trimmed);
    device.push(0);
    Some(device)
}

#[cfg(windows)]
#[expect(unsafe_code, reason = "Windows storage device media detection FFI")]
fn detect_platform_device(path: &Path) -> StorageDeviceProfile {
    use std::ffi::c_void;
    use std::os::windows::ffi::OsStrExt;

    const FILE_SHARE_READ: u32 = 0x0000_0001;
    const FILE_SHARE_WRITE: u32 = 0x0000_0002;
    const OPEN_EXISTING: u32 = 3;
    const IOCTL_STORAGE_QUERY_PROPERTY: u32 = 0x002D_1400;
    const IOCTL_VOLUME_GET_VOLUME_DISK_EXTENTS: u32 = 0x0056_0000;
    const STORAGE_DEVICE_PROPERTY: u32 = 0;
    const STORAGE_DEVICE_SEEK_PENALTY_PROPERTY: u32 = 7;

    #[repr(C)]
    struct StoragePropertyQuery {
        _property_id: u32,
        _query_type: u32,
        _additional_parameters: [u8; 1],
    }

    #[repr(C)]
    #[derive(Default)]
    struct DeviceSeekPenaltyDescriptor {
        _version: u32,
        _size: u32,
        incurs_seek_penalty: u8,
    }

    #[repr(C)]
    struct StorageDeviceDescriptorHeader {
        _version: u32,
        _size: u32,
        _device_type: u8,
        _device_type_modifier: u8,
        _removable_media: u8,
        _command_queueing: u8,
        _vendor_id_offset: u32,
        _product_id_offset: u32,
        _product_revision_offset: u32,
        _serial_number_offset: u32,
        bus_type: u32,
        _raw_properties_length: u32,
    }

    #[repr(C)]
    #[derive(Default)]
    struct DiskExtent {
        disk_number: u32,
        _starting_offset: i64,
        _extent_length: i64,
    }

    #[repr(C)]
    #[derive(Default)]
    struct VolumeDiskExtents {
        number_of_disk_extents: u32,
        extents: [DiskExtent; 1],
    }

    #[link(name = "kernel32")]
    unsafe extern "system" {
        fn GetVolumePathNameW(
            file_name: *const u16,
            volume_path_name: *mut u16,
            buffer_length: u32,
        ) -> i32;
        fn GetDriveTypeW(root_path_name: *const u16) -> u32;
        fn CreateFileW(
            file_name: *const u16,
            desired_access: u32,
            share_mode: u32,
            security_attributes: *mut c_void,
            creation_disposition: u32,
            flags_and_attributes: u32,
            template_file: *mut c_void,
        ) -> *mut c_void;
        fn DeviceIoControl(
            device: *mut c_void,
            io_control_code: u32,
            in_buffer: *const c_void,
            in_buffer_size: u32,
            out_buffer: *mut c_void,
            out_buffer_size: u32,
            bytes_returned: *mut u32,
            overlapped: *mut c_void,
        ) -> i32;
        fn CloseHandle(handle: *mut c_void) -> i32;
    }

    struct OwnedHandle(*mut c_void);
    impl Drop for OwnedHandle {
        fn drop(&mut self) {
            // SAFETY: OwnedHandle exclusively owns a valid Win32 handle.
            unsafe {
                CloseHandle(self.0);
            }
        }
    }

    let open_device = |device_path: &[u16]| -> Option<OwnedHandle> {
        // dwDesiredAccess = 0 queries storage metadata without requiring
        // administrator privileges.
        // SAFETY: device_path is NUL-terminated UTF-16.
        let handle = unsafe {
            CreateFileW(
                device_path.as_ptr(),
                0,
                FILE_SHARE_READ | FILE_SHARE_WRITE,
                std::ptr::null_mut(),
                OPEN_EXISTING,
                0,
                std::ptr::null_mut(),
            )
        };
        if handle.is_null() || handle == std::ptr::without_provenance_mut(usize::MAX) {
            None
        } else {
            Some(OwnedHandle(handle))
        }
    };

    let query_handle = |handle: *mut c_void| -> (Option<u32>, Option<bool>) {
        let mut bytes_returned: u32 = 0;
        let seek_query = StoragePropertyQuery {
            _property_id: STORAGE_DEVICE_SEEK_PENALTY_PROPERTY,
            _query_type: 0,
            _additional_parameters: [0],
        };
        let mut seek_out = DeviceSeekPenaltyDescriptor::default();
        // SAFETY: Both buffers are repr(C) and outlive the synchronous call.
        let seek_ok = unsafe {
            DeviceIoControl(
                handle,
                IOCTL_STORAGE_QUERY_PROPERTY,
                std::ptr::from_ref(&seek_query).cast(),
                u32::try_from(std::mem::size_of::<StoragePropertyQuery>())
                    .expect("StoragePropertyQuery fits in u32"),
                std::ptr::from_mut(&mut seek_out).cast(),
                u32::try_from(std::mem::size_of::<DeviceSeekPenaltyDescriptor>())
                    .expect("DeviceSeekPenaltyDescriptor fits in u32"),
                &mut bytes_returned,
                std::ptr::null_mut(),
            )
        };
        let seek_penalty = (seek_ok != 0).then_some(seek_out.incurs_seek_penalty != 0);

        let dev_query = StoragePropertyQuery {
            _property_id: STORAGE_DEVICE_PROPERTY,
            _query_type: 0,
            _additional_parameters: [0],
        };
        let mut dev_buf = [0u64; 128];
        // SAFETY: dev_buf is 8-byte aligned and 1024 bytes, larger than
        // StorageDeviceDescriptorHeader.
        let dev_ok = unsafe {
            DeviceIoControl(
                handle,
                IOCTL_STORAGE_QUERY_PROPERTY,
                std::ptr::from_ref(&dev_query).cast(),
                u32::try_from(std::mem::size_of::<StoragePropertyQuery>())
                    .expect("StoragePropertyQuery fits in u32"),
                dev_buf.as_mut_ptr().cast(),
                u32::try_from(std::mem::size_of_val(&dev_buf)).expect("dev_buf fits in u32"),
                &mut bytes_returned,
                std::ptr::null_mut(),
            )
        };
        let bus_type = if dev_ok != 0
            && (bytes_returned as usize) >= std::mem::size_of::<StorageDeviceDescriptorHeader>()
        {
            // SAFETY: dev_buf is aligned and DeviceIoControl initialized at least
            // the StorageDeviceDescriptorHeader prefix.
            let header = unsafe { &*dev_buf.as_ptr().cast::<StorageDeviceDescriptorHeader>() };
            Some(header.bus_type)
        } else {
            None
        };
        (bus_type, seek_penalty)
    };

    let absolute = std::path::absolute(path).unwrap_or_else(|_| path.to_path_buf());
    let mut wide_path: Vec<u16> = absolute.as_os_str().encode_wide().collect();
    if wide_path.contains(&0) {
        return StorageDeviceProfile::default();
    }
    wide_path.push(0);

    let mut volume_root = vec![0u16; wide_path.len().max(260)];
    // SAFETY: wide_path is NUL-terminated; volume_root is writable with length in UTF-16 units.
    let resolved = unsafe {
        GetVolumePathNameW(
            wide_path.as_ptr(),
            volume_root.as_mut_ptr(),
            u32::try_from(volume_root.len()).unwrap_or(u32::MAX),
        )
    };
    if resolved == 0 {
        return StorageDeviceProfile::default();
    }
    // SAFETY: GetVolumePathNameW writes a NUL-terminated UTF-16 string.
    let drive_type = unsafe { GetDriveTypeW(volume_root.as_ptr()) };
    if matches!(drive_type, WIN_DRIVE_REMOTE | WIN_DRIVE_RAMDISK) {
        let (media_kind, queue_depth_hint) = classify_windows_storage(drive_type, None, None);
        return StorageDeviceProfile {
            media_kind,
            queue_depth_hint,
            discovery_source: StorageDeviceDiscoverySource::WindowsStorageQuery,
        };
    }
    if !matches!(drive_type, WIN_DRIVE_FIXED | WIN_DRIVE_REMOVABLE) {
        return StorageDeviceProfile::default();
    }

    let Some(device_path) = windows_volume_device_path(&volume_root) else {
        return StorageDeviceProfile::default();
    };
    let Some(volume_handle) = open_device(&device_path) else {
        return StorageDeviceProfile::default();
    };
    let (mut bus_type, mut seek_penalty) = query_handle(volume_handle.0);

    // Multi-partition SATA/HDD volumes can reject IOCTL_STORAGE_QUERY_PROPERTY
    // directly on \\.\X: with ERROR_INVALID_FUNCTION. Resolve the underlying
    // PhysicalDrive via IOCTL_VOLUME_GET_VOLUME_DISK_EXTENTS and re-query.
    if seek_penalty.is_none() && bus_type.is_none() {
        let mut extents = VolumeDiskExtents::default();
        let mut bytes_returned: u32 = 0;
        // SAFETY: extents matches VOLUME_DISK_EXTENTS with one extent entry.
        let extents_ok = unsafe {
            DeviceIoControl(
                volume_handle.0,
                IOCTL_VOLUME_GET_VOLUME_DISK_EXTENTS,
                std::ptr::null(),
                0,
                std::ptr::from_mut(&mut extents).cast(),
                u32::try_from(std::mem::size_of::<VolumeDiskExtents>())
                    .expect("VolumeDiskExtents fits in u32"),
                &mut bytes_returned,
                std::ptr::null_mut(),
            )
        };
        if extents_ok != 0 && extents.number_of_disk_extents >= 1 {
            let disk_number = extents.extents[0].disk_number;
            let physical: Vec<u16> = format!("\\\\.\\PhysicalDrive{disk_number}\0")
                .encode_utf16()
                .collect();
            if let Some(physical_handle) = open_device(&physical) {
                (bus_type, seek_penalty) = query_handle(physical_handle.0);
            }
        }
    }

    let (media_kind, queue_depth_hint) =
        classify_windows_storage(drive_type, bus_type, seek_penalty);
    if media_kind == StorageMediaKind::Unknown && queue_depth_hint.is_none() {
        StorageDeviceProfile::default()
    } else {
        StorageDeviceProfile {
            media_kind,
            queue_depth_hint,
            discovery_source: StorageDeviceDiscoverySource::WindowsStorageQuery,
        }
    }
}

#[cfg(not(any(target_os = "linux", target_os = "macos", target_os = "ios", windows)))]
fn detect_platform_device(_path: &Path) -> StorageDeviceProfile {
    StorageDeviceProfile::default()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn linux_rotational_values_require_exact_kernel_evidence() {
        assert_eq!(
            parse_linux_rotational("0\n"),
            Some(StorageMediaKind::NonRotational)
        );
        assert_eq!(
            parse_linux_rotational("1"),
            Some(StorageMediaKind::Rotational)
        );
        assert_eq!(parse_linux_rotational("unknown"), None);
    }

    #[test]
    fn linux_device_number_decoding_preserves_extended_major_and_minor_bits() {
        let major = 0x1abc;
        let minor = 0x23456;
        let device = (minor & 0xff)
            | ((major & 0xfff) << 8)
            | ((minor & !0xff) << 12)
            | ((major & !0xfff) << 32);

        assert_eq!(linux_device_numbers(device), (major, minor));
    }

    #[test]
    fn host_profile_is_explicit_and_does_not_copy_a_device_identifier() {
        let profile = StorageDeviceProfile::host_provided(
            StorageMediaKind::NonRotational,
            NonZeroUsize::new(16),
        );

        assert_eq!(
            profile.discovery_source,
            StorageDeviceDiscoverySource::HostProvided
        );
        assert_eq!(profile.queue_depth_hint, NonZeroUsize::new(16));
    }

    #[test]
    fn apple_file_system_classification_recognizes_local_storage() {
        assert_eq!(
            classify_apple_file_system("apfs"),
            StorageMediaKind::NonRotational
        );
        assert_eq!(
            classify_apple_file_system("hfs"),
            StorageMediaKind::NonRotational
        );
        assert_eq!(
            classify_apple_file_system("smbfs"),
            StorageMediaKind::Network
        );
        assert_eq!(
            classify_apple_file_system("tmpfs"),
            StorageMediaKind::Memory
        );
        assert_eq!(
            classify_apple_file_system("devfs"),
            StorageMediaKind::Virtual
        );
        assert_eq!(
            classify_apple_file_system("unknown"),
            StorageMediaKind::Unknown
        );
    }

    #[test]
    fn linux_partition_inherits_queue_evidence_from_parent_device() {
        let root =
            std::env::temp_dir().join(format!("hawdb-qos-device-sysfs-{}", std::process::id()));
        let device = root.join("nvme0n1");
        let partition = device.join("nvme0n1p1");
        let queue = device.join("queue");
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&partition).unwrap();
        std::fs::create_dir_all(&queue).unwrap();
        std::fs::write(queue.join("rotational"), "0\n").unwrap();
        std::fs::write(queue.join("nr_requests"), "64\n").unwrap();

        let profile = detect_linux_sysfs_device(&partition).unwrap();

        assert_eq!(profile.media_kind, StorageMediaKind::NonRotational);
        assert_eq!(profile.queue_depth_hint, NonZeroUsize::new(64));
        assert_eq!(
            profile.discovery_source,
            StorageDeviceDiscoverySource::LinuxSysfs
        );
        std::fs::remove_dir_all(root).unwrap();
    }

    #[test]
    fn windows_storage_classification_distinguishes_nvme_sata_hdd_network_and_ramdisk() {
        assert_eq!(
            classify_windows_storage(WIN_DRIVE_FIXED, Some(WIN_BUS_TYPE_NVME), Some(false)),
            (StorageMediaKind::NonRotational, NonZeroUsize::new(16))
        );
        assert_eq!(
            classify_windows_storage(WIN_DRIVE_FIXED, Some(11), Some(false)),
            (StorageMediaKind::NonRotational, None)
        );
        assert_eq!(
            classify_windows_storage(WIN_DRIVE_FIXED, Some(11), Some(true)),
            (StorageMediaKind::Rotational, None)
        );
        assert_eq!(
            classify_windows_storage(WIN_DRIVE_FIXED, Some(WIN_BUS_TYPE_VIRTUAL), Some(false)),
            (StorageMediaKind::Virtual, None)
        );
        assert_eq!(
            classify_windows_storage(
                WIN_DRIVE_FIXED,
                Some(WIN_BUS_TYPE_FILE_BACKED_VIRTUAL),
                None,
            ),
            (StorageMediaKind::Virtual, None)
        );
        assert_eq!(
            classify_windows_storage(WIN_DRIVE_REMOTE, None, None),
            (StorageMediaKind::Network, None)
        );
        assert_eq!(
            classify_windows_storage(WIN_DRIVE_RAMDISK, None, None),
            (StorageMediaKind::Memory, None)
        );
        assert_eq!(
            classify_windows_storage(WIN_DRIVE_FIXED, None, None),
            (StorageMediaKind::Unknown, None)
        );

        let drive_c: Vec<u16> = "C:\\\0".encode_utf16().collect();
        let expected_c: Vec<u16> = "\\\\.\\C:\0".encode_utf16().collect();
        assert_eq!(windows_volume_device_path(&drive_c), Some(expected_c));

        let guid_vol: Vec<u16> = "\\\\?\\Volume{abc}\\\0".encode_utf16().collect();
        let expected_guid: Vec<u16> = "\\\\?\\Volume{abc}\0".encode_utf16().collect();
        assert_eq!(windows_volume_device_path(&guid_vol), Some(expected_guid));
    }

    #[test]
    fn detection_uses_nearest_existing_ancestor() {
        let nested = std::env::temp_dir()
            .join("hawdb-device-discovery-missing")
            .join("database");

        let profile = StorageDeviceProfile::detect(nested);

        assert_ne!(
            profile.discovery_source,
            StorageDeviceDiscoverySource::HostProvided
        );
    }
}
