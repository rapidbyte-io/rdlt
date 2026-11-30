//! JSON shredding throughput: each corpus on one core, and the nested corpus as one stream over
//! more cores.
//!
//! `RDLT_SHRED_CORPUS` names a JSON lines file to measure as one more corpus, such as the corpus
//! of the comparison with the old engine (docs/perf/shred.md). Run as a test, as the smoke run of
//! every bench runs it, each generated corpus is [`TESTED_BYTES`] and each column of JSON checked
//! [`TESTED_JSON_ROWS`] rows.

#![forbid(unsafe_code)]

use std::hint::black_box;
use std::sync::Arc;

use arrow_schema::{DataType, Field as ArrowField, Schema, SchemaRef};
use bytes::Bytes;
use criterion::{BenchmarkId, Criterion, Throughput, criterion_group, criterion_main};
use rdlt_engine::bench::{
    CHUNK_BYTES, CORPUS_BYTES, Corpus, Normalizing, PUSH_BYTES, check_json, json_column,
    logical_bytes, pool_cores, shred, shred_counted, shred_on,
};
use rdlt_engine::{Cores, Env, SystemEnv};

/// Bytes of each generated corpus run as a test: enough to cross several chunks.
const TESTED_BYTES: usize = 4 << 20;
/// Rows of each column of JSON checked when timed.
const JSON_ROWS: usize = 100_000;
/// Rows of each column of JSON checked as a test.
const TESTED_JSON_ROWS: usize = 8_192;

/// Whether criterion times the benchmarks, rather than running each once as a test.
fn timed() -> bool {
    std::env::args().any(|arg| arg == "--bench")
}

/// Bytes of each generated corpus: [`CORPUS_BYTES`] when timed, [`TESTED_BYTES`] as a test.
fn corpus_bytes() -> usize {
    if timed() { CORPUS_BYTES } else { TESTED_BYTES }
}

fn single_core(c: &mut Criterion) {
    let mut corpora: Vec<(String, Vec<Bytes>)> = Corpus::SHREDDED
        .into_iter()
        .map(|corpus| (corpus.name(), corpus.pushes(corpus_bytes())))
        .collect();
    if let Ok(path) = std::env::var("RDLT_SHRED_CORPUS") {
        let file = std::fs::read_to_string(path).expect("RDLT_SHRED_CORPUS names a readable file");
        let lines: Vec<&str> = file.lines().collect();
        let per_push = lines
            .len()
            .div_ceil(file.len().div_ceil(PUSH_BYTES).max(1))
            .max(1);
        let pushes = lines
            .chunks(per_push)
            .map(|lines| Bytes::from(lines.join("\n")))
            .collect();
        corpora.push(("file".to_owned(), pushes));
    }
    let mut group = c.benchmark_group("shred");
    group.sample_size(10);
    for (name, pushes) in &corpora {
        let bytes: usize = pushes.iter().map(Bytes::len).sum();
        group.throughput(Throughput::Bytes(u64::try_from(bytes).unwrap_or(u64::MAX)));
        group.bench_function(name, |b| {
            b.iter(|| black_box(shred(pushes, CHUNK_BYTES).expect("the corpus shreds")));
        });
    }
    group.finish();
}

/// The cliff corpora on one core, each with its passes printed: where the shredder parses a
/// chunk again, observes it, or reads its numbers exactly.
#[expect(
    clippy::print_stdout,
    reason = "each corpus's passes are printed beside criterion's times"
)]
fn cliffs(c: &mut Criterion) {
    let mut group = c.benchmark_group("shred_cliffs");
    group.sample_size(10);
    for corpus in Corpus::CLIFFS {
        let pushes = corpus.pushes(corpus_bytes());
        let bytes: usize = pushes.iter().map(Bytes::len).sum();
        group.throughput(Throughput::Bytes(u64::try_from(bytes).unwrap_or(u64::MAX)));
        let mut counted = false;
        group.bench_function(corpus.name(), |b| {
            if !std::mem::replace(&mut counted, true) {
                let counts = shred_counted(&pushes, CHUNK_BYTES).expect("the corpus shreds");
                println!(
                    "shred_cliffs/{}: parsed {}, tripped {}, observed {}, rebuilt {}, exact {}",
                    corpus.name(),
                    counts.parsed,
                    counts.tripped,
                    counts.observed,
                    counts.rebuilt,
                    counts.exact
                );
            }
            b.iter(|| black_box(shred(&pushes, CHUNK_BYTES).expect("the corpus shreds")));
        });
    }
    group.finish();
}

/// The nested corpus shredded by pools of each count of cores [`pool_cores`] gives for the
/// host's, each beside the bench's one runtime worker, which only waits.
///
/// Each 8 MiB push is a flush, shredded alone as a partition shreds one.
#[expect(
    clippy::print_stdout,
    reason = "criterion reports times; each pool's threads are printed beside them"
)]
fn many_cores(c: &mut Criterion) {
    let pushes = Corpus::Nested.pushes(corpus_bytes());
    let bytes: usize = pushes.iter().map(Bytes::len).sum();
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .expect("a runtime starts");
    let mut group = c.benchmark_group("shred_cores");
    group.sample_size(10);
    group.throughput(Throughput::Bytes(u64::try_from(bytes).unwrap_or(u64::MAX)));
    let host = Cores::try_from_host().expect("the host says how many cores the bench may use");
    for count in pool_cores(host.count()) {
        let cores = Cores::new(count);
        let mut pool = None;
        group.bench_function(BenchmarkId::from_parameter(count), |b| {
            let pool = pool.get_or_insert_with(|| {
                println!("shred_cores/{count}: 1 runtime worker, {count} compute threads");
                let env: Arc<dyn Env> =
                    Arc::new(SystemEnv::try_new(cores).expect("the pool starts"));
                env
            });
            b.iter(|| {
                for push in &pushes {
                    let batches =
                        runtime.block_on(shred_on(pool, std::slice::from_ref(push), CHUNK_BYTES));
                    black_box(batches.expect("the corpus shreds"));
                }
            });
        });
    }
    group.finish();
}

/// The arrow-json decoder against the shredder on flat JSON of a known schema, the fast path
/// ADR 0008 evaluated.
fn arrow_json_fast_path(c: &mut Criterion) {
    let narrow = Schema::new(vec![
        ArrowField::new("id", DataType::Int64, true),
        ArrowField::new("value", DataType::Int64, true),
        ArrowField::new("flag", DataType::Boolean, true),
    ]);
    let columns: u16 = 200;
    let wide = Schema::new(
        (0..columns)
            .map(|column| {
                let kind = if column % 2 == 0 {
                    DataType::Int64
                } else {
                    DataType::Utf8
                };
                ArrowField::new(format!("c{column}"), kind, true)
            })
            .collect::<Vec<_>>(),
    );
    let mut group = c.benchmark_group("fast_path");
    group.sample_size(10);
    for (corpus, schema) in [(Corpus::FlatNarrow, narrow), (Corpus::Wide(columns), wide)] {
        let pushes = corpus.pushes(corpus_bytes());
        let bytes: usize = pushes.iter().map(Bytes::len).sum();
        group.throughput(Throughput::Bytes(u64::try_from(bytes).unwrap_or(u64::MAX)));
        group.bench_function(BenchmarkId::new("shredder", corpus.name()), |b| {
            b.iter(|| black_box(shred(&pushes, CHUNK_BYTES).expect("the corpus shreds")));
        });
        let schema = Arc::new(schema);
        group.bench_function(BenchmarkId::new("arrow_json", corpus.name()), |b| {
            b.iter(|| black_box(decode(&pushes, &schema)));
        });
    }
    group.finish();
}

/// The rows of `pushes` as arrow-json decodes them against `schema`.
fn decode(pushes: &[Bytes], schema: &SchemaRef) -> usize {
    let mut rows = 0;
    for push in pushes {
        let mut decoder = arrow_json::ReaderBuilder::new(Arc::clone(schema))
            .with_batch_size(1 << 16)
            .build_decoder()
            .expect("the schema decodes");
        let mut offset = 0;
        while offset < push.len() {
            let read = decoder.decode(&push[offset..]).expect("the corpus decodes");
            offset += read;
            rows += decoder
                .flush()
                .expect("rows decode")
                .map_or(0, |batch| batch.num_rows());
            if read == 0 {
                break;
            }
        }
        rows += decoder
            .flush()
            .expect("rows decode")
            .map_or(0, |batch| batch.num_rows());
    }
    rows
}

/// Shredding rows with arrays, alone and normalized into child tables with their lineage:
/// keyed roots, a merge's, hash their key, and keyless ones carry their positions, from which
/// lowering builds their ids.
fn normalizing(c: &mut Criterion) {
    let pushes = Corpus::WithArrays.pushes(corpus_bytes());
    let bytes: usize = pushes.iter().map(Bytes::len).sum();
    let mut group = c.benchmark_group("normalize");
    group.sample_size(10);
    group.throughput(Throughput::Bytes(u64::try_from(bytes).unwrap_or(u64::MAX)));
    group.bench_function("shred_only", |b| {
        b.iter(|| black_box(shred(&pushes, CHUNK_BYTES).expect("the corpus shreds")));
    });
    for (name, key) in [("keyed", &["id"][..]), ("keyless", &[][..])] {
        group.bench_function(name, |b| {
            let mut normalizing = Normalizing::new(8, key);
            b.iter(|| {
                let batches = shred(&pushes, CHUNK_BYTES).expect("the corpus shreds");
                let parts: usize = batches
                    .iter()
                    .map(|batch| {
                        normalizing
                            .normalize(batch)
                            .expect("the batch normalizes")
                            .len()
                    })
                    .sum();
                black_box(parts)
            });
        });
    }
    group.finish();
}

/// The check of a column of JSON, plain and with escapes, as an Arrow push's is checked.
fn json_checking(c: &mut Criterion) {
    let rows = if timed() { JSON_ROWS } else { TESTED_JSON_ROWS };
    let mut group = c.benchmark_group("json_check");
    group.sample_size(10);
    for (name, escaped) in [("plain", false), ("escaped", true)] {
        let batch = json_column(rows, escaped);
        group.throughput(Throughput::Bytes(logical_bytes(std::slice::from_ref(
            &batch,
        ))));
        group.bench_function(name, |b| {
            b.iter(|| check_json(&batch).expect("the column is JSON"));
        });
    }
    group.finish();
}

criterion_group!(
    benches,
    single_core,
    cliffs,
    many_cores,
    arrow_json_fast_path,
    normalizing,
    json_checking
);
criterion_main!(benches);
