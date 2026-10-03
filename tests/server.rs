#[cfg(not(target_env = "msvc"))]
use tikv_jemallocator::Jemalloc;

#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: Jemalloc = Jemalloc;
use bytes::Bytes;
use tikv_jemalloc_ctl::{epoch, stats};
use tokio::net::{TcpListener, TcpStream};
use walrus::Connection;
use walrus::cmd::Command;
use walrus::db::{Data, Db};
use walrus::frame::Frame;
#[tokio::test]
async fn test_server_lpush_1m_memory_and_fragmentation() {
    let db = Db::new();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (client_res, server_res) = tokio::join!(TcpStream::connect(addr), listener.accept(),);
    let _client_stream = client_res.unwrap();
    let (server_stream, _) = server_res.unwrap();
    let mut conn = Connection::new(server_stream, None, None);
    let list_key = Bytes::from("lpush_1m_server_list");
    // Advance jemalloc epoch to refresh statistics before list creation
    epoch::advance().unwrap();
    let before_allocated = stats::allocated::read().unwrap();
    let before_active = stats::active::read().unwrap();
    let before_resident = stats::resident::read().unwrap();

    let total_elements = 1_000_000usize;
    let batch_size = 50_000usize;
    let batches = total_elements / batch_size;
    for b in 0..batches {
        // Construct the LPUSH command frame as received on the server
        let mut frames = Vec::with_capacity(batch_size + 2);
        frames.push(Frame::Bulk(Bytes::from("lpush")));
        frames.push(Frame::Bulk(list_key.clone()));
        for i in 0..batch_size {
            frames.push(Frame::Integer((b * batch_size + i) as i64));
        }
        // Parse and execute the LPUSH command directly through the server command pipeline
        let cmd = Command::from_frame(Frame::Array(frames)).unwrap();
        cmd.execute(&db, &mut conn).await.unwrap();
        // Flush and clear write buffer so it doesn't accumulate response frames
        conn.flush().await.unwrap();
    }
    // Advance jemalloc epoch to refresh statistics after list creation
    epoch::advance().unwrap();
    let allocated = stats::allocated::read().unwrap();
    let active = stats::active::read().unwrap();
    let resident = stats::resident::read().unwrap();
    let metadata = stats::metadata::read().unwrap();
    let mapped = stats::mapped::read().unwrap();
    let retained = stats::retained::read().unwrap();
    // Verify server-side list state
    let stored_data = db.get(&list_key).expect("List key should exist in Db");
    let actual_len = match stored_data {
        Data::Array(ref vec) => vec.len(),
        _ => panic!("Expected Data::Array in Db"),
    };
    assert_eq!(actual_len, total_elements);
    let delta_allocated = allocated.saturating_sub(before_allocated);
    let delta_active = active.saturating_sub(before_active);
    let delta_resident = resident.saturating_sub(before_resident);
    // Internal fragmentation: memory in active pages that is not used by allocations (active - allocated)
    let internal_frag_bytes = active.saturating_sub(allocated);
    let internal_frag_pct = if allocated > 0 {
        (internal_frag_bytes as f64 / allocated as f64) * 100.0
    } else {
        0.0
    };
    // External fragmentation: resident pages mapped by OS that are not actively holding application allocations (resident - active)
    let external_frag_bytes = resident.saturating_sub(active);
    let external_frag_pct = if active > 0 {
        (external_frag_bytes as f64 / active as f64) * 100.0
    } else {
        0.0
    };
    // Total fragmentation ratio (Resident / Allocated)
    let total_frag_ratio = if allocated > 0 {
        resident as f64 / allocated as f64
    } else {
        1.0
    };
    let bytes_per_element = delta_allocated as f64 / total_elements as f64;
    println!("\n==========================================================================");
    println!("=== Server-Side 1M LPUSH List Memory Usage & Fragmentation Report (Jemalloc) ===");
    println!("==========================================================================");
    println!("Total List Elements:           {}", total_elements);
    println!("--------------------------------------------------------------------------");
    println!("Jemalloc Global Metrics:");
    println!(
        "  Allocated (application):     {:.2} MiB ({} bytes)",
        allocated as f64 / (1024.0 * 1024.0),
        allocated
    );
    println!(
        "  Active (active pages):       {:.2} MiB ({} bytes)",
        active as f64 / (1024.0 * 1024.0),
        active
    );
    println!(
        "  Resident (RSS):              {:.2} MiB ({} bytes)",
        resident as f64 / (1024.0 * 1024.0),
        resident
    );
    println!(
        "  Metadata:                    {:.2} MiB ({} bytes)",
        metadata as f64 / (1024.0 * 1024.0),
        metadata
    );
    println!(
        "  Mapped (extents):            {:.2} MiB ({} bytes)",
        mapped as f64 / (1024.0 * 1024.0),
        mapped
    );
    println!(
        "  Retained (extents):          {:.2} MiB ({} bytes)",
        retained as f64 / (1024.0 * 1024.0),
        retained
    );
    println!("--------------------------------------------------------------------------");
    println!("Server-Side 1M List Memory Delta:");
    println!(
        "  Delta Allocated:             {:.2} MiB ({} bytes)",
        delta_allocated as f64 / (1024.0 * 1024.0),
        delta_allocated
    );
    println!(
        "  Delta Active:                {:.2} MiB ({} bytes)",
        delta_active as f64 / (1024.0 * 1024.0),
        delta_active
    );
    println!(
        "  Delta Resident:              {:.2} MiB ({} bytes)",
        delta_resident as f64 / (1024.0 * 1024.0),
        delta_resident
    );
    println!(
        "  Average Memory / Element:    {:.2} bytes/element",
        bytes_per_element
    );
    println!("--------------------------------------------------------------------------");
    println!("Fragmentation Analysis:");
    println!(
        "  Internal Fragmentation:      {:.2} MiB ({} bytes, {:.2}%)",
        internal_frag_bytes as f64 / (1024.0 * 1024.0),
        internal_frag_bytes,
        internal_frag_pct
    );
    println!(
        "  External Fragmentation:      {:.2} MiB ({} bytes, {:.2}%)",
        external_frag_bytes as f64 / (1024.0 * 1024.0),
        external_frag_bytes,
        external_frag_pct
    );
    println!(
        "  Total Fragmentation Ratio:   {:.3} (Resident / Allocated)",
        total_frag_ratio
    );
    println!("==========================================================================\n");
    assert_eq!(actual_len, total_elements);
    assert!(allocated > 0);
    assert!(resident > 0);
    assert!(delta_allocated > 0);
}
