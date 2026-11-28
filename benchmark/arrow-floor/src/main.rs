use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::arrow::ProjectionMask;
use std::{fs::File, time::Instant};
fn run(path: &str, cols: Option<Vec<usize>>) -> (f64, usize) {
    let t = Instant::now();
    let mut b = ParquetRecordBatchReaderBuilder::try_new(File::open(path).unwrap()).unwrap().with_batch_size(8192);
    if let Some(c) = cols { let m = ProjectionMask::roots(b.parquet_schema(), c); b = b.with_projection(m); }
    let mut rows = 0;
    for batch in b.build().unwrap() { rows += batch.unwrap().num_rows(); }
    (t.elapsed().as_secs_f64(), rows)
}
fn main() {
    let p = std::env::args().nth(1).unwrap();
    write_bench(&p);
    for (name, cols) in [("all 5 cols", None), ("3 numeric", Some(vec![0,1,2])), ("age only", Some(vec![1])), ("name only", Some(vec![3]))] {
        let best = (0..3).map(|_| run(&p, cols.clone())).fold((f64::MAX, 0), |a, b| if b.0 < a.0 { b } else { a });
        println!("arrow-rs decode only, {:<12} {:.3}s  {:.1} M rows/s", name, best.0, best.1 as f64 / best.0 / 1e6);
    }
}
#[allow(dead_code)]
pub fn write_bench(path: &str) {
    use parquet::arrow::ArrowWriter;
    let b = ParquetRecordBatchReaderBuilder::try_new(File::open(path).unwrap()).unwrap().with_batch_size(8192);
    let schema = b.schema().clone();
    let batches: Vec<_> = b.build().unwrap().map(|x| x.unwrap()).collect();
    for codec in ["uncompressed", "zstd"] {
        let best = (0..3).map(|_| {
            let props = parquet::file::properties::WriterProperties::builder().set_compression(
                if codec == "zstd" { parquet::basic::Compression::ZSTD(Default::default()) } else { parquet::basic::Compression::UNCOMPRESSED }).build();
            let t = Instant::now();
            let mut w = ArrowWriter::try_new(File::create(std::env::temp_dir().join("parket-arrow-floor-out.parquet")).unwrap(), schema.clone(), Some(props)).unwrap();
            for b in &batches { w.write(b).unwrap(); }
            w.close().unwrap();
            t.elapsed().as_secs_f64()
        }).fold(f64::MAX, f64::min);
        println!("arrow-rs encode only ({codec}): {:.3}s  {:.1} M rows/s", best, 2.0 / best);
    }
}
