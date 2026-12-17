//! A fetch into GPU memory. Runs only where a CUDA driver is installed
//! (`libcuda.so.1`); elsewhere it says so and passes.

use sha2::{Digest, Sha256};
use std::sync::Arc;
use weights::cuda::CudaSink;
use weights::{Item, Options, Sink, Source, fetch};

#[test]
fn files_land_in_gpu_memory_with_the_disk_off() {
    let sink = match CudaSink::new(0, 8, 1 << 20) {
        Ok(s) => Arc::new(s),
        Err(e) => {
            eprintln!("skipped: {e:#}");
            return;
        }
    };
    let d = std::env::temp_dir().join(format!("weights-cuda-{}", std::process::id()));
    std::fs::create_dir_all(&d).unwrap();
    let bodies: Vec<Vec<u8>> = (0..3u8)
        .map(|k| {
            (0..(5 << 20) + k as usize * 12345)
                .map(|i| (i * 31 + k as usize) as u8)
                .collect()
        })
        .collect();
    let mut items = Vec::new();
    for (k, b) in bodies.iter().enumerate() {
        let src = d.join(format!("src{k}"));
        std::fs::write(&src, b).unwrap();
        let hex = format!("{:x}", Sha256::digest(b));
        items.push(
            Item::new(
                Source::Path(src),
                d.join(format!("out{k}")),
                Some(b.len() as u64),
            )
            .with_sha256(hex),
        );
    }
    let o = Options {
        jobs: 4,
        chunk: 1 << 20,
        progress_s: 0,
        sink: Some(sink.clone()),
        disk: false,
        ..Options::default()
    };
    fetch(&items, &o).unwrap();
    for (k, b) in bodies.iter().enumerate() {
        assert!(!d.join(format!("out{k}")).exists());
        let mut back = vec![0u8; b.len()];
        sink.read(k, 0, &mut back).unwrap();
        assert_eq!(&back, b, "item {k} read back from the GPU");
    }
    let _ = std::fs::remove_dir_all(&d);
}
