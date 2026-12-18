// -----------------------------------------------------------------------------
// I/O
// -----------------------------------------------------------------------------

use flate2::write::GzEncoder;
use flate2::Compression;
use flate2::read::GzDecoder;
use std::fs::File;
use std::io::{BufRead, BufReader, BufWriter, Write};

pub(crate) fn open_reader(path: &str) -> std::io::Result<Box<dyn BufRead + Send>> {
    let file = File::open(path)?;
    let capacity = 32 * 1024 * 1024; // 32MB buffer for better I/O throughput
    if path.ends_with(".gz") {
        Ok(Box::new(BufReader::with_capacity(
            capacity,
            GzDecoder::new(file),
        )))
    } else {
        Ok(Box::new(BufReader::with_capacity(capacity, file)))
    }
}

pub(crate) fn open_writer(path: &str) -> std::io::Result<Box<dyn Write + Send>> {
    let file = File::create(path)?;
    let capacity = 32 * 1024 * 1024; // 32MB buffer for better I/O throughput
    let buffered = BufWriter::with_capacity(capacity, file);
    if path.ends_with(".gz") {
        Ok(Box::new(GzEncoder::new(buffered, Compression::fast())))
    } else {
        Ok(Box::new(buffered))
    }
}
