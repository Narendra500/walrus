use crate::{
    connection::Connection,
    db::Data,
    errors::WalrusError,
    frame::Frame,
    parse::{Parse, ParseError},
};
use bytes::Bytes;
use std::sync::atomic::{AtomicUsize, Ordering};

static PEAK_MEMORY: AtomicUsize = AtomicUsize::new(0);

/// INFO command, returns information and statistics about the server.
/// Supports `INFO [section]` such as `INFO memory`.
#[derive(Debug)]
pub struct Info {
    section: Option<Bytes>,
}

impl Info {
    /// Creates a new `Info` command with optional `section`.
    pub fn new(section: Option<Bytes>) -> Info {
        Info { section }
    }

    /// Parse an `Info` instance.
    /// The 'INFO' string is already consumed.
    pub(crate) fn parse_frames(parse: &mut Parse) -> Result<Info, WalrusError> {
        match parse.next_bytes() {
            Ok(section) => Ok(Info {
                section: Some(section),
            }),
            Err(ParseError::EndOfStream) => Ok(Info { section: None }),
            Err(e) => Err(e.into()),
        }
    }

    /// Execute the `INFO` command.
    pub(crate) async fn execute(self, conn: &mut Connection) -> Result<(), WalrusError> {
        let is_memory = match &self.section {
            None => true,
            Some(s) => {
                s.eq_ignore_ascii_case(b"memory")
                    || s.eq_ignore_ascii_case(b"all")
                    || s.eq_ignore_ascii_case(b"default")
            }
        };

        let response_str = if is_memory {
            Self::get_memory_info()
        } else {
            String::new()
        };

        conn.write_data(&Data::Bytes(Bytes::from(response_str)));
        Ok(())
    }

    /// Generates the `# Memory` info section formatted like standard Redis / Valkey.
    pub fn get_memory_info() -> String {
        #[cfg(not(target_env = "msvc"))]
        {
            use tikv_jemalloc_ctl::{epoch, stats};

            // Advance the jemalloc epoch to ensure fresh statistics
            let _ = epoch::advance();

            let allocated = stats::allocated::read().unwrap_or(0);
            let active = stats::active::read().unwrap_or(0);
            let resident = stats::resident::read().unwrap_or(0);
            let metadata = stats::metadata::read().unwrap_or(0);
            let mapped = stats::mapped::read().unwrap_or(0);
            let retained = stats::retained::read().unwrap_or(0);

            // Update peak memory
            PEAK_MEMORY.fetch_max(allocated, Ordering::Relaxed);
            let peak = PEAK_MEMORY.load(Ordering::Relaxed).max(allocated);

            // Internal fragmentation (active - allocated)
            let internal_frag_bytes = active.saturating_sub(allocated);
            let internal_frag_ratio = if allocated > 0 {
                active as f64 / allocated as f64
            } else {
                1.0
            };

            // External fragmentation (resident - active)
            let external_frag_bytes = resident.saturating_sub(active);
            let external_frag_ratio = if active > 0 {
                resident as f64 / active as f64
            } else {
                1.0
            };

            // Total fragmentation ratio (resident / allocated)
            let total_frag_ratio = if allocated > 0 {
                resident as f64 / allocated as f64
            } else {
                1.0
            };
            let total_frag_bytes = resident.saturating_sub(allocated);

            format!(
                "# Memory\r\n\
                used_memory:{allocated}\r\n\
                used_memory_human:{allocated_h}\r\n\
                used_memory_rss:{resident}\r\n\
                used_memory_rss_human:{resident_h}\r\n\
                used_memory_peak:{peak}\r\n\
                used_memory_peak_human:{peak_h}\r\n\
                used_memory_active:{active}\r\n\
                used_memory_active_human:{active_h}\r\n\
                used_memory_metadata:{metadata}\r\n\
                used_memory_metadata_human:{metadata_h}\r\n\
                used_memory_mapped:{mapped}\r\n\
                used_memory_mapped_human:{mapped_h}\r\n\
                used_memory_retained:{retained}\r\n\
                used_memory_retained_human:{retained_h}\r\n\
                mem_fragmentation_ratio:{total_frag_ratio:.2}\r\n\
                mem_fragmentation_bytes:{total_frag_bytes}\r\n\
                mem_internal_fragmentation_ratio:{internal_frag_ratio:.2}\r\n\
                mem_internal_fragmentation_bytes:{internal_frag_bytes}\r\n\
                mem_external_fragmentation_ratio:{external_frag_ratio:.2}\r\n\
                mem_external_fragmentation_bytes:{external_frag_bytes}\r\n\
                mem_allocator:jemalloc\r\n",
                allocated = allocated,
                allocated_h = bytes_to_human(allocated),
                resident = resident,
                resident_h = bytes_to_human(resident),
                peak = peak,
                peak_h = bytes_to_human(peak),
                active = active,
                active_h = bytes_to_human(active),
                metadata = metadata,
                metadata_h = bytes_to_human(metadata),
                mapped = mapped,
                mapped_h = bytes_to_human(mapped),
                retained = retained,
                retained_h = bytes_to_human(retained),
                total_frag_ratio = total_frag_ratio,
                total_frag_bytes = total_frag_bytes,
                internal_frag_ratio = internal_frag_ratio,
                internal_frag_bytes = internal_frag_bytes,
                external_frag_ratio = external_frag_ratio,
                external_frag_bytes = external_frag_bytes,
            )
        }
        #[cfg(target_env = "msvc")]
        {
            "# Memory\r\nused_memory:0\r\nused_memory_human:0B\r\nmem_allocator:default\r\n".to_string()
        }
    }

    /// Convert `Info` instance to a `Frame` consuming `self`.
    pub(crate) fn into_frame(self) -> Frame {
        let mut frame = Frame::array();
        frame.push_bulk(Bytes::from("info"));

        if let Some(section) = self.section {
            frame.push_bulk(section);
        }

        frame
    }
}

fn bytes_to_human(bytes: usize) -> String {
    const KB: f64 = 1024.0;
    const MB: f64 = KB * 1024.0;
    const GB: f64 = MB * 1024.0;
    let b = bytes as f64;
    if b < KB {
        format!("{}B", bytes)
    } else if b < MB {
        format!("{:.2}K", b / KB)
    } else if b < GB {
        format!("{:.2}M", b / MB)
    } else {
        format!("{:.2}G", b / GB)
    }
}
