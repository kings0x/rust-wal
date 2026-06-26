use anyhow::Result;
use crc32fast::Hasher;
use prost::Message;
use std::fs::{read_dir, remove_file};
use std::io::{ErrorKind, Read, Write};
use std::os::windows::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::{
    fs::{File, create_dir, rename},
    io::BufWriter,
    time::Duration,
};
use tokio::sync::Notify;
use tokio::task::JoinHandle;
use tokio::{select, time::interval};
use wal::WalEntry;

const SEGMENT_PREFIX: &str = "segment-";
const SYNC_INTERVAL: u64 = 200;

mod wal {
    include!(concat!(env!("OUT_DIR"), "/walentry.rs"));
}

pub struct WalInner {
    directory: PathBuf,
    current_segment: BufWriter<File>,
    current_segment_path: PathBuf,
    last_seq_number: u64,
    should_file_sync: bool,
    notify_reset: Option<Arc<Notify>>,
    max_file_size: u64,
    max_segments: u64,
    current_segment_index: u64,
}

pub struct Wal {
    inner: Arc<Mutex<WalInner>>,
    _sync_interval: JoinHandle<()>,
}
impl Wal {
    pub fn new(
        directory: &Path,
        enable_file_sync: bool,
        max_file_size: u64,
        max_segments: u64,
    ) -> Self {
        let notify = Arc::new(Notify::new());
        let mut inner =
            WalInner::new(directory, enable_file_sync, max_file_size, max_segments).unwrap();
        inner.notify_reset = Some(notify.clone());

        let wal_inner = Arc::new(Mutex::new(inner));
        let wal_inner_sync = wal_inner.clone();

        let sync_interval = tokio::spawn(async move {
            let mut timer_interval = interval(Duration::from_millis(SYNC_INTERVAL));

            timer_interval.tick().await;
            loop {
                select! {
                    _ = timer_interval.tick() => {
                        let inner = wal_inner_sync.lock().unwrap();
                        let _ = inner.reset_timer();

                    }

                    _ = notify.notified() => {
                        timer_interval.reset();
                    }
                }
            }
        });

        let wal = Self {
            inner: wal_inner,
            _sync_interval: sync_interval,
        };

        wal
    }

    pub fn write_entry(&self, data: &[u8], is_checkpoint: bool) -> Result<()> {
        let mut inner_wal = self
            .inner
            .lock()
            .map_err(|e| anyhow::anyhow!(e.to_string()))?;

        inner_wal.write_entry(data, is_checkpoint)?;

        Ok(())
    }

    pub fn read_all(&self, read_from_checkpoint: bool) -> Result<()> {
        let mut inner_wal = self
            .inner
            .lock()
            .map_err(|e| anyhow::anyhow!(e.to_string()))?;

        inner_wal.read_all(read_from_checkpoint)?;

        Ok(())
    }

    pub fn read_all_from_offset(&self, offset: u64, read_from_checkpoint: bool) -> Result<()> {
        let inner_wal = self
            .inner
            .lock()
            .map_err(|e| anyhow::anyhow!(e.to_string()))?;

        inner_wal.read_all_from_offset(offset, read_from_checkpoint)?;

        Ok(())
    }

    pub fn repair(&self) -> Result<()> {
        let mut inner_wal = self
            .inner
            .lock()
            .map_err(|e| anyhow::anyhow!(e.to_string()))?;

        inner_wal.repair()?;
        Ok(())
    }
}

impl WalInner {
    fn new(
        directory: &Path,
        enable_file_sync: bool,
        max_file_size: u64,
        max_segments: u64,
    ) -> Result<Self> {
        let _ = create_dir(directory)?;

        let segments = glob(directory)?;

        let mut latest_segment = 0;

        if segments.len() > 0 {
            latest_segment = find_last_segment_index(directory, segments)?;
        } else {
            let path = segment_path(directory, latest_segment);
            let _ = File::create_new(&path)?;
        }

        let path = segment_path(directory, latest_segment);

        let file = File::open(&path)?;

        let mut inner = Self {
            directory: directory.to_owned(),
            current_segment: BufWriter::new(file),
            current_segment_path: path,
            last_seq_number: 0,
            should_file_sync: enable_file_sync,
            notify_reset: None,
            max_file_size,
            max_segments,
            current_segment_index: latest_segment,
        };

        inner.last_seq_number = inner.get_last_sequence_number()?;

        Ok(inner)
    }

    fn write_entry(&mut self, data: &[u8], is_checkpoint: bool) -> Result<()> {
        self.rotate_log_if_needed()?;

        self.last_seq_number += 1;

        let entry = WalEntry {
            log_sequence_number: self.last_seq_number,
            data: data.to_vec(),
            crc: checksum(data),
            is_checkpoint,
        };

        if is_checkpoint {
            self.sync()?;
        }

        self.write_entry_to_buffer(entry)?;

        Ok(())
    }

    fn write_entry_to_buffer(&mut self, entry: WalEntry) -> Result<()> {
        let entry = entry.encode_to_vec();

        let size = entry.len();
        self.current_segment.write_all(&size.to_le_bytes())?;
        self.current_segment.write_all(&entry)?;

        Ok(())
    }

    fn rotate_log_if_needed(&mut self) -> Result<()> {
        let metadata = self.current_segment.get_ref().metadata()?;

        //there is still something you have to look up here
        if metadata.file_size() >= self.max_file_size {
            self.rotate_log()?;
        }

        Ok(())
    }

    fn rotate_log(&mut self) -> Result<()> {
        self.sync()?;

        self.current_segment_index += 1;

        if self.current_segment_index > self.max_segments {
            self.delete_oldest_segment_file()?;
        }
        let path = segment_path(&self.directory, self.current_segment_index);
        let file = File::create(&path)?;

        self.current_segment = BufWriter::new(file);
        self.current_segment_path = path;

        Ok(())
    }

    fn delete_oldest_segment_file(&self) -> Result<()> {
        let segment_files = glob(&self.directory)?;
        if segment_files.len() > 0 {
            let oldest_segment = self.find_oldest_segment_file(segment_files)?;

            remove_file(&oldest_segment)?;
        }

        Ok(())
    }

    fn find_oldest_segment_file(&self, segment_files: Vec<PathBuf>) -> Result<PathBuf> {
        let mut oldest_segment_index = u64::MAX;

        for file in segment_files {
            let file_path = file.to_str().unwrap();
            let path = Path::new(&self.directory).join(SEGMENT_PREFIX);

            let segment_path = path.to_str().unwrap();
            let segment_index: u64 = file_path.trim_start_matches(segment_path).parse()?;

            if segment_index < oldest_segment_index {
                oldest_segment_index = segment_index;
            }
        }

        let oldest_segment_path = segment_path(&self.directory, oldest_segment_index);

        Ok(oldest_segment_path)
    }

    fn read_all(&mut self, read_from_checkpoint: bool) -> Result<Vec<WalEntry>> {
        let mut entries = Vec::new();
        let file = File::open(&self.current_segment_path)?;
        let (file_entries, checkpoint_lsn) = self.read_all_entries_from_file(file)?;

        if read_from_checkpoint && checkpoint_lsn <= 0 {
            entries.clear();
            return Ok(entries);
        }
        entries.extend_from_slice(&file_entries);
        Ok(entries)
    }

    fn read_all_from_offset(
        &self,
        offset: u64,
        read_from_checkpoint: bool,
    ) -> Result<Vec<WalEntry>> {
        let mut prev_checkpoint_log_seq_number = 0;
        let mut entries = Vec::new();

        let all_files = glob(&self.directory)?;
        let prefix = self.directory.join(SEGMENT_PREFIX);

        let prefix = prefix.to_str().unwrap();

        for file in all_files {
            let segement_idx: u64 = file
                .to_str()
                .unwrap()
                .strip_prefix(prefix)
                .unwrap()
                .parse()?;

            if segement_idx < offset {
                continue;
            }

            let segement_path = segment_path(&self.directory, segement_idx);

            let file = File::open(segement_path)?;

            let (segement_entries, checkpoint_lsn) = self.read_all_entries_from_file(file)?;

            if read_from_checkpoint && (checkpoint_lsn > prev_checkpoint_log_seq_number) {
                prev_checkpoint_log_seq_number = checkpoint_lsn;
                entries.clear();
            }

            entries.extend_from_slice(&segement_entries);
        }

        Ok(entries)
    }

    fn read_all_entries_from_file(&self, mut file: File) -> Result<(Vec<WalEntry>, u64)> {
        let mut checkpoint_log_seq_number = 0;
        let mut entries = Vec::new();

        while let Some(entry) = read_entry(&mut file)? {
            if entry.is_checkpoint {
                checkpoint_log_seq_number = entry.log_sequence_number;
                entries.clear();
            }

            entries.push(entry);
        }

        Ok((entries, checkpoint_log_seq_number))
    }

    fn sync(&mut self) -> Result<()> {
        self.current_segment.flush()?;

        if self.should_file_sync {
            self.current_segment.get_mut().sync_all()?;
        }

        if let Some(reset) = self.notify_reset.clone() {
            reset.notify_one();
        };

        Ok(())
    }
    fn reset_timer(&self) {
        if let Some(reset) = self.notify_reset.clone() {
            reset.notify_one();
        };
    }

    fn repair(&mut self) -> Result<()> {
        let segment_files = glob(&self.directory)?;

        let last_segment_index;
        if segment_files.len() > 0 {
            last_segment_index = find_last_segment_index(&self.directory, segment_files)?;
        } else {
            return Err(anyhow::anyhow!("no segement found"));
        }

        let segment_path = segment_path(&self.directory, last_segment_index);

        let mut file = File::open(segment_path)?;

        let mut entries = Vec::new();

        loop {
            match read_entry(&mut file) {
                Ok(Some(val)) => {
                    entries.push(val);
                }

                Ok(None) => {
                    break;
                }
                Err(e) => {
                    if e.kind() == ErrorKind::InvalidData {
                        self.replace_with_fixed_file(entries)?;
                        break;
                    }
                    return Err(e.into());
                }
            }
        }

        Ok(())
    }

    fn replace_with_fixed_file(&self, entries: Vec<WalEntry>) -> Result<()> {
        let segment_file = self
            .current_segment_path
            .strip_prefix(&self.directory)?
            .to_str()
            .unwrap();
        let temp_file_path = format!("tmp{}", segment_file);

        let mut temp_file = File::create(&temp_file_path)?;

        for entry in entries {
            let entry_buf = entry.encode_to_vec();
            let size = entry_buf.len();

            temp_file.write_all(&u32::to_le_bytes(size as u32))?;
            temp_file.write_all(&entry_buf)?;
        }

        rename(temp_file_path, segment_file)?;

        Ok(())
    }

    pub fn get_last_sequence_number(&mut self) -> Result<u64> {
        let entry = self.get_last_entry_in_log()?;

        if entry.log_sequence_number == 0 && entry.is_checkpoint == false && entry.crc == 0 {
            return Ok(0);
        }

        Ok(entry.log_sequence_number)
    }

    fn get_last_entry_in_log(&mut self) -> Result<WalEntry> {
        let file = self.current_segment.get_mut();
        let mut last_entry = WalEntry {
            log_sequence_number: 0,
            data: vec![0u8],
            crc: 0,
            is_checkpoint: false,
        };
        loop {
            if let Some(file) = read_entry(file)? {
                last_entry = file;
                continue;
            } else {
                break;
            }
        }

        Ok(last_entry)
    }
}

fn segment(id: u64) -> String {
    format!("{}{}", SEGMENT_PREFIX, id)
}

fn segment_path(directory: &Path, segment_id: u64) -> PathBuf {
    Path::new(directory).join(&segment(segment_id))
}

fn checksum(data: &[u8]) -> u32 {
    let mut hasher = Hasher::new();
    hasher.update(data);
    hasher.finalize()
}

fn glob(directory: &Path) -> Result<Vec<PathBuf>> {
    let segment_files: Vec<PathBuf> = read_dir(directory)?
        .filter(|val| val.is_ok())
        .map(|val| val.unwrap().path())
        .filter(|entry| {
            entry
                .file_name()
                .and_then(|file| file.to_str())
                .map(|file| file.starts_with(SEGMENT_PREFIX))
                .unwrap_or(false)
        })
        .collect();

    return Ok(segment_files);
}

fn find_last_segment_index(directory: &Path, segment_files: Vec<PathBuf>) -> Result<u64> {
    let mut latest_segment_index = 0;

    for file in segment_files {
        let file_path = file.to_str().unwrap();
        let path = Path::new(directory).join(SEGMENT_PREFIX);

        let segment_path = path.to_str().unwrap();
        let segment_index: u64 = file_path.trim_start_matches(segment_path).parse()?;

        if segment_index > latest_segment_index {
            latest_segment_index = segment_index;
        }
    }

    Ok(latest_segment_index)
}

fn read_entry(file: &mut File) -> std::io::Result<Option<WalEntry>> {
    let mut size_data = [0u8; 4];

    match file.read_exact(&mut size_data) {
        Ok(()) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(e),
    }

    let size = u32::from_le_bytes(size_data);

    let mut entry_data = vec![0u8; size as usize];

    let _ = file.read_exact(&mut entry_data)?;

    let entry = WalEntry::decode(entry_data.as_slice())
        .map_err(|e| std::io::Error::new(std::io::ErrorKind::InvalidData, e))?;

    let hashed_data = checksum(&entry_data);

    if hashed_data != entry.crc {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "Checksum mismatch",
        ));
    }

    Ok(Some(entry))
}
