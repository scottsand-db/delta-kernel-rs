//! TEMPORARY research probe for read-side handling of NaN, signed zero, and infinity in per-file
//! statistics. Not for merge.
//!
//! Run: `cargo nextest run -p delta_kernel --all-features --test tmp_nan_stats_read --no-capture`
//! External tables: set `NAN_STATS_TABLES_DIR` to a directory whose subdirectories are Delta
//! tables.

use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use delta_kernel::arrow::array::{
    Array, ArrayRef, Float32Array, Float64Array, Int64Array, RecordBatch, StructArray,
};
use delta_kernel::expressions::{Expression, Predicate as Pred, Scalar};
use delta_kernel::scan::{Scan, StatsOptions};
use delta_kernel::{Engine, Snapshot};
use serde_json::{Value, json};
use test_utils::{create_default_engine, into_record_batch, read_scan, record_batch_to_bytes};
use url::Url;

fn es<E: std::fmt::Display>(e: E) -> String {
    e.to_string()
}

fn fmt_f64(v: f64) -> String {
    if v.is_nan() {
        format!("{}NaN", if v.is_sign_negative() { "-" } else { "+" })
    } else if v == 0.0 {
        if v.is_sign_negative() {
            "-0.0".into()
        } else {
            "+0.0".into()
        }
    } else if v.is_infinite() {
        if v > 0.0 {
            "+Inf".into()
        } else {
            "-Inf".into()
        }
    } else {
        format!("{v}")
    }
}

/// Min and max of column `d` in the first row group of a Parquet footer, as written by parquet-rs.
fn footer_stats(path: &Path) -> String {
    use parquet_60::file::reader::{FileReader, SerializedFileReader};
    use parquet_60::file::statistics::Statistics;
    let file = fs::File::open(path).unwrap();
    let reader = SerializedFileReader::new(file).unwrap();
    let meta = reader.metadata();
    let col = meta.row_group(0).column(0);
    match col.statistics() {
        Some(Statistics::Double(s)) => format!(
            "min={} max={} (nan_count={:?})",
            s.min_opt()
                .map(|v| fmt_f64(*v))
                .unwrap_or_else(|| "absent".into()),
            s.max_opt()
                .map(|v| fmt_f64(*v))
                .unwrap_or_else(|| "absent".into()),
            s.nan_count_opt()
        ),
        other => format!("{other:?}"),
    }
}

/// Writes a one-file Delta table with columns `d DOUBLE` and `f FLOAT`. The stats JSON uses the
/// raw JSON tokens `min_tok` and `max_tok` for both columns, so bare tokens stay invalid JSON
/// inside the `add.stats` string.
fn write_table(root: &Path, name: &str, min_tok: &str, max_tok: &str, d: &[f64]) -> Url {
    let dir = root.join(name);
    fs::create_dir_all(dir.join("_delta_log")).unwrap();
    let f: Vec<f32> = d.iter().map(|v| *v as f32).collect();
    let batch = RecordBatch::try_from_iter(vec![
        ("d", Arc::new(Float64Array::from(d.to_vec())) as ArrayRef),
        ("f", Arc::new(Float32Array::from(f)) as ArrayRef),
    ])
    .unwrap();
    let parquet = record_batch_to_bytes(&batch);
    let size = parquet.len();
    fs::write(dir.join("part-0.parquet"), parquet).unwrap();
    let stats = format!(
        r#"{{"numRecords":{n},"minValues":{{"d":{min_tok},"f":{min_tok}}},"maxValues":{{"d":{max_tok},"f":{max_tok}}},"nullCount":{{"d":0,"f":0}}}}"#,
        n = d.len()
    );
    let schema = json!({"type": "struct", "fields": [
        {"name": "d", "type": "double", "nullable": true, "metadata": {}},
        {"name": "f", "type": "float", "nullable": true, "metadata": {}},
    ]})
    .to_string();
    let proto = json!({"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}}).to_string();
    let meta = json!({"metaData": {
        "id": "nan-stats", "format": {"provider": "parquet", "options": {}},
        "schemaString": schema, "partitionColumns": [], "configuration": {}, "createdTime": 0
    }})
    .to_string();
    let add = json!({"add": {
        "path": "part-0.parquet", "partitionValues": {}, "size": size,
        "modificationTime": 0, "dataChange": true, "stats": stats
    }})
    .to_string();
    fs::write(
        dir.join("_delta_log/00000000000000000000.json"),
        format!("{proto}\n{meta}\n{add}\n"),
    )
    .unwrap();
    Url::from_directory_path(&dir).unwrap()
}

#[derive(Clone, Copy)]
enum Op {
    Gt,
    Ge,
    Lt,
    Le,
    Eq,
    Ne,
    NotNull,
    Distinct,
}

fn build_pred(op: Op, column: &str, v: f64, is_float: bool) -> Pred {
    let lit = || {
        if is_float {
            Scalar::Float(v as f32)
        } else {
            Scalar::Double(v)
        }
    };
    let c = || Expression::column([column]);
    match op {
        Op::Gt => Pred::gt(c(), lit()),
        Op::Ge => Pred::ge(c(), lit()),
        Op::Lt => Pred::lt(c(), lit()),
        Op::Le => Pred::le(c(), lit()),
        Op::Eq => Pred::eq(c(), lit()),
        Op::Ne => Pred::ne(c(), lit()),
        Op::NotNull => Pred::is_not_null(c()),
        Op::Distinct => Pred::distinct(c(), lit()),
    }
}

/// `(label, op, literal)` for the skipping matrix. Literals are applied to the column under test.
const MATRIX: &[(&str, Op, f64)] = &[
    ("d > 6", Op::Gt, 6.0),
    ("d >= 5", Op::Ge, 5.0),
    ("d < 1", Op::Lt, 1.0),
    ("d < 0", Op::Lt, 0.0),
    ("d <= -1", Op::Le, -1.0),
    ("d = NaN", Op::Eq, f64::NAN),
    ("d >= NaN", Op::Ge, f64::NAN),
    ("d > +Inf", Op::Gt, f64::INFINITY),
    ("d < -Inf", Op::Lt, f64::NEG_INFINITY),
    ("d = 0.0", Op::Eq, 0.0),
    ("d = -0.0", Op::Eq, -0.0),
    ("d < 0.0", Op::Lt, 0.0),
    ("d > 0.0", Op::Gt, 0.0),
    ("d >= 0.0", Op::Ge, 0.0),
    ("d <= -0.0", Op::Le, -0.0),
    ("d != 0.0", Op::Ne, 0.0),
    ("d = -NaN", Op::Eq, -f64::NAN),
    ("d IS NOT NULL", Op::NotNull, 0.0),
    ("d != 5", Op::Ne, 5.0),
    ("d DISTINCT FROM 5", Op::Distinct, 5.0),
];

/// Returns `(kept_files, total_files, rows)` for a scan of `url` with an optional predicate on
/// `column`. `rows` prints the values of `column` in every returned row.
fn run_scan(
    url: &Url,
    pred: Option<Pred>,
    column: &str,
) -> Result<(usize, usize, Vec<String>), String> {
    let engine = create_default_engine(url).map_err(es)?;
    let engine_dyn: Arc<dyn Engine> = engine.clone();
    let snapshot = Snapshot::builder_for(url.clone())
        .build(engine.as_ref())
        .map_err(es)?;
    let total = {
        let scan = snapshot.clone().scan_builder().build().map_err(es)?;
        count_selected(&scan, engine.as_ref())?
    };
    let scan = snapshot
        .scan_builder()
        .with_predicate(pred.map(Arc::new))
        .build()
        .map_err(es)?;
    let kept = count_selected(&scan, engine.as_ref())?;
    let rows = rows_of(&scan, engine_dyn, column)?;
    Ok((kept, total, rows))
}

fn count_selected(scan: &Scan, engine: &dyn Engine) -> Result<usize, String> {
    let mut kept = 0;
    for sm in scan.scan_metadata(engine).map_err(es)? {
        let (_data, selection) = sm.map_err(es)?.scan_files.into_parts();
        kept += selection.iter().filter(|b| **b).count();
    }
    Ok(kept)
}

fn rows_of(scan: &Scan, engine: Arc<dyn Engine>, column: &str) -> Result<Vec<String>, String> {
    let batches = read_scan(scan, engine).map_err(es)?;
    let mut out = Vec::new();
    for batch in batches {
        collect_column(&batch, column, &mut out)?;
    }
    Ok(out)
}

fn collect_column(batch: &RecordBatch, column: &str, out: &mut Vec<String>) -> Result<(), String> {
    let arr = batch.column_by_name(column).ok_or("column missing")?;
    if let Some(a) = arr.as_any().downcast_ref::<Float64Array>() {
        for i in 0..a.len() {
            out.push(if a.is_null(i) {
                "null".into()
            } else {
                fmt_f64(a.value(i))
            });
        }
    } else if let Some(a) = arr.as_any().downcast_ref::<Float32Array>() {
        for i in 0..a.len() {
            out.push(if a.is_null(i) {
                "null".into()
            } else {
                fmt_f64(a.value(i) as f64)
            });
        }
    }
    Ok(())
}

fn fmt_result(r: Result<(usize, usize, Vec<String>), String>) -> String {
    match r {
        Ok((kept, total, rows)) => format!("kept {kept}/{total} rows {rows:?}"),
        Err(e) => format!("ERROR: {e}"),
    }
}

/// Parsed per-file stats for each row of the scan output, read from `stats_parsed`.
fn parsed_stats(url: &Url) -> Result<Vec<String>, String> {
    let engine = create_default_engine(url).map_err(es)?;
    let snapshot = Snapshot::builder_for(url.clone())
        .build(engine.as_ref())
        .map_err(es)?;
    let scan = snapshot
        .scan_builder()
        .with_stats(StatsOptions::all())
        .build()
        .map_err(es)?;
    let mut out = Vec::new();
    for sm in scan.scan_metadata(engine.as_ref()).map_err(es)? {
        let (data, selection) = sm.map_err(es)?.scan_files.into_parts();
        let batch = into_record_batch(data);
        let Some(stats) = batch.column_by_name("stats_parsed") else {
            return Err("stats_parsed missing".into());
        };
        let stats = stats
            .as_any()
            .downcast_ref::<StructArray>()
            .ok_or("not struct")?;
        for (row, &selected) in selection.iter().enumerate().take(batch.num_rows()) {
            if !selected {
                continue;
            }
            if stats.is_null(row) {
                out.push("stats_parsed NULL (whole struct)".into());
                continue;
            }
            let num_records = stats
                .column_by_name("numRecords")
                .and_then(|c| {
                    c.as_any()
                        .downcast_ref::<Int64Array>()
                        .map(|a| a.value(row))
                })
                .map(|v| v.to_string())
                .unwrap_or_else(|| "?".into());
            let mut parts = vec![format!("numRecords={num_records}")];
            for (label, parent) in [("min", "minValues"), ("max", "maxValues")] {
                let p = stats
                    .column_by_name(parent)
                    .and_then(|c| c.as_any().downcast_ref::<StructArray>())
                    .ok_or("minValues/maxValues missing")?;
                for field in ["d", "f"] {
                    let s = match p.column_by_name(field) {
                        Some(c) if c.is_null(row) => "null".to_string(),
                        Some(c) => {
                            if let Some(a) = c.as_any().downcast_ref::<Float64Array>() {
                                fmt_f64(a.value(row))
                            } else if let Some(a) = c.as_any().downcast_ref::<Float32Array>() {
                                fmt_f64(a.value(row) as f64)
                            } else {
                                "?type".into()
                            }
                        }
                        None => "absent".into(),
                    };
                    parts.push(format!("{label} {field}={s}"));
                }
            }
            out.push(parts.join(" "));
        }
    }
    Ok(out)
}

// Token matrix (a): `min = max = token` for both `d DOUBLE` and `f FLOAT`, one-row file.
const TOKENS: &[&str] = &[
    r#""NaN""#,
    r#""-NaN""#,
    r#""+NaN""#,
    r#""nan""#,
    r#""Infinity""#,
    r#""+Infinity""#,
    r#""-Infinity""#,
    r#""infinity""#,
    r#""Inf""#,
    r#""+Inf""#,
    r#""-Inf""#,
    r#""INF""#,
    r#""+INF""#,
    r#""-INF""#,
    r#""inf""#,
    r#""1.5""#,
    r#""1e400""#,
    r#""-0.0""#,
    r#""abc""#,
    r#""""#,
    "NaN",
    "Infinity",
    "-Infinity",
    "1.5",
    "1e400",
    "-0.0",
];

#[test]
fn tmp_nan_stats_read_token_matrix() {
    let root = tempfile::tempdir().unwrap();
    println!("== token matrix (a): min=max=token, d DOUBLE and f FLOAT, data d=[1.0]");
    for (i, tok) in TOKENS.iter().enumerate() {
        let url = write_table(root.path(), &format!("tok{i}"), tok, tok, &[1.0]);
        let parsed = match parsed_stats(&url) {
            Ok(v) => v.join(" | "),
            Err(e) => format!("ERROR: {e}"),
        };
        let pred = build_pred(Op::Gt, "d", 100.0, false);
        let kept = fmt_result(run_scan(&url, Some(pred), "d"));
        let none = fmt_result(run_scan(&url, None, "d"));
        println!("token {tok}\n  parsed: {parsed}\n  d > 100: {kept}\n  no predicate: {none}");
    }
}

#[test]
fn tmp_nan_stats_read_skipping_matrix() {
    let root = tempfile::tempdir().unwrap();
    let neg_nan = f64::from_bits(f64::NAN.to_bits() | (1u64 << 63));
    // (name, min token, max token, data values)
    let cases: Vec<(&str, &str, &str, Vec<f64>)> = vec![
        (
            "spark {1,5,NaN}",
            r#""1.0""#,
            r#""NaN""#,
            vec![1.0, 5.0, f64::NAN],
        ),
        (
            "spark all-NaN",
            r#""NaN""#,
            r#""NaN""#,
            vec![f64::NAN, f64::NAN],
        ),
        (
            "spark zeros {-0.0,0.0}",
            r#""-0.0""#,
            r#""0.0""#,
            vec![-0.0, 0.0],
        ),
        (
            "spark zeros {0.0,-0.0}",
            r#""0.0""#,
            r#""0.0""#,
            vec![0.0, -0.0],
        ),
        (
            "spark {-Inf,2,Inf}",
            r#""-Infinity""#,
            r#""Infinity""#,
            vec![f64::NEG_INFINITY, 2.0, f64::INFINITY],
        ),
        (
            "arrow {1,5,-NaN}",
            r#""-NaN""#,
            "5.0",
            vec![1.0, 5.0, neg_nan],
        ),
        (
            "arrow {-NaN,+NaN}",
            r#""-NaN""#,
            r#""NaN""#,
            vec![neg_nan, f64::NAN],
        ),
        // Footer-path controls: JSON stats keep the file (max=100), so only the Parquet
        // row-group footer can prune it.
        ("control {1,5} json max=100", "1.0", "100.0", vec![1.0, 5.0]),
        (
            "control {1,5,NaN} json max=100",
            "1.0",
            "100.0",
            vec![1.0, 5.0, f64::NAN],
        ),
    ];
    println!("== skipping matrix (b): predicates on d; file kept or skipped, rows returned");
    for (name, min_tok, max_tok, data) in cases {
        let safe = name.replace(|c: char| !c.is_alphanumeric(), "_");
        let url = write_table(root.path(), &safe, min_tok, max_tok, &data);
        println!(
            "-- {name}: min={min_tok} max={max_tok} data={:?}",
            data.iter().map(|v| fmt_f64(*v)).collect::<Vec<_>>()
        );
        println!(
            "  footer d: {}",
            footer_stats(&root.path().join(&safe).join("part-0.parquet"))
        );
        for (label, op, v) in MATRIX {
            let pred = build_pred(*op, "d", *v, false);
            println!(
                "  {label:<18} {}",
                fmt_result(run_scan(&url, Some(pred), "d"))
            );
        }
    }
}

/// Two files in one commit: A has `d=[1,5,NaN]` with JSON max `"NaN"`, B has `d=[1,5]` with JSON
/// max `5.0`. A kernel checkpoint with `writeStatsAsStruct=true` then carries both in
/// `stats_parsed`. Checks file-level skipping before and after the checkpoint is read.
#[tokio::test(flavor = "multi_thread")]
async fn tmp_nan_stats_read_checkpoint_rowgroup() {
    let root = tempfile::tempdir().unwrap();
    let dir = root.path().join("ckpt");
    fs::create_dir_all(dir.join("_delta_log")).unwrap();
    let write_file = |name: &str, d: Vec<f64>| -> usize {
        let f: Vec<f32> = d.iter().map(|v| *v as f32).collect();
        let batch = RecordBatch::try_from_iter(vec![
            ("d", Arc::new(Float64Array::from(d)) as ArrayRef),
            ("f", Arc::new(Float32Array::from(f)) as ArrayRef),
        ])
        .unwrap();
        let bytes = record_batch_to_bytes(&batch);
        let size = bytes.len();
        fs::write(dir.join(name), bytes).unwrap();
        size
    };
    let size_a = write_file("a.parquet", vec![1.0, 5.0, f64::NAN]);
    let size_b = write_file("b.parquet", vec![1.0, 5.0]);
    let add = |path: &str, size: usize, max: &str| {
        let stats = format!(
            r#"{{"numRecords":3,"minValues":{{"d":1.0,"f":1.0}},"maxValues":{{"d":{max},"f":{max}}},"nullCount":{{"d":0,"f":0}}}}"#
        );
        json!({"add": {"path": path, "partitionValues": {}, "size": size,
            "modificationTime": 0, "dataChange": true, "stats": stats}})
        .to_string()
    };
    let schema = json!({"type": "struct", "fields": [
        {"name": "d", "type": "double", "nullable": true, "metadata": {}},
        {"name": "f", "type": "float", "nullable": true, "metadata": {}},
    ]})
    .to_string();
    let proto = json!({"protocol": {"minReaderVersion": 1, "minWriterVersion": 2}}).to_string();
    let meta = json!({"metaData": {
        "id": "ckpt", "format": {"provider": "parquet", "options": {}},
        "schemaString": schema, "partitionColumns": [],
        "configuration": {"delta.checkpoint.writeStatsAsStruct": "true"}, "createdTime": 0
    }})
    .to_string();
    let commit = format!(
        "{proto}\n{meta}\n{}\n{}\n",
        add("a.parquet", size_a, r#""NaN""#),
        add("b.parquet", size_b, "5.0")
    );
    fs::write(dir.join("_delta_log/00000000000000000000.json"), commit).unwrap();
    let url = Url::from_directory_path(&dir).unwrap();

    let preds = |column: &str| -> Vec<(&str, Pred)> {
        MATRIX
            .iter()
            .map(|(label, op, v)| (*label, build_pred(*op, column, *v, false)))
            .collect()
    };
    println!("== checkpoint row-group check (file A max=NaN, file B max=5.0); kept is file-level");
    let before: Vec<String> = preds("d")
        .into_iter()
        .map(|(label, p)| format!("{label}: {}", fmt_result(run_scan(&url, Some(p), "d"))))
        .collect();
    let engine = test_utils::create_default_engine_mt_executor(&url).unwrap();
    let snapshot = Snapshot::builder_for(url.clone())
        .build(engine.as_ref())
        .unwrap();
    snapshot.checkpoint(engine.as_ref(), None).unwrap();
    let ckpt = dir.join("_delta_log/00000000000000000000.checkpoint.parquet");
    println!("checkpoint exists: {}", ckpt.exists());
    println!(
        "checkpoint footer add.stats_parsed.maxValues.d: {}",
        ckpt_max_footer(&ckpt)
    );
    for (line, (label, p)) in before.iter().zip(preds("d")) {
        println!("  before  {line}");
        let after = fmt_result(run_scan(&url, Some(p), "d"));
        println!("  after   {label}: {after}");
    }
}

/// Footer min/max of the checkpoint column `add.stats_parsed.maxValues.d`.
fn ckpt_max_footer(path: &Path) -> String {
    use parquet_60::file::reader::{FileReader, SerializedFileReader};
    use parquet_60::file::statistics::Statistics;
    let reader = SerializedFileReader::new(fs::File::open(path).unwrap()).unwrap();
    let meta = reader.metadata();
    for rg in 0..meta.num_row_groups() {
        for c in meta.row_group(rg).columns() {
            if c.column_path().string() == "add.stats_parsed.maxValues.d" {
                return match c.statistics() {
                    Some(Statistics::Double(s)) => format!(
                        "row_group {rg} min={} max={}",
                        s.min_opt()
                            .map(|v| fmt_f64(*v))
                            .unwrap_or_else(|| "absent".into()),
                        s.max_opt()
                            .map(|v| fmt_f64(*v))
                            .unwrap_or_else(|| "absent".into())
                    ),
                    other => format!("row_group {rg} stats {other:?}"),
                };
            }
        }
    }
    "column not found".into()
}

fn stats_strings(table: &Path) -> Vec<String> {
    let mut out = Vec::new();
    let log = table.join("_delta_log");
    let Ok(entries) = fs::read_dir(&log) else {
        return out;
    };
    let mut files: Vec<PathBuf> = entries.flatten().map(|e| e.path()).collect();
    files.sort();
    for path in files {
        if path.extension().is_none_or(|e| e != "json") {
            continue;
        }
        let Ok(text) = fs::read_to_string(&path) else {
            continue;
        };
        for line in text.lines() {
            if let Ok(v) = serde_json::from_str::<Value>(line)
                && let Some(s) = v.pointer("/add/stats").and_then(Value::as_str)
            {
                out.push(format!(
                    "{}: {s}",
                    path.file_name().unwrap().to_string_lossy()
                ));
            }
        }
    }
    out
}

#[test]
fn tmp_nan_stats_read_external_tables() {
    let Ok(base) = std::env::var("NAN_STATS_TABLES_DIR") else {
        println!("NAN_STATS_TABLES_DIR not set; skipping external tables");
        return;
    };
    println!("== external tables under {base}");
    let mut found = 0;
    {
        let kind = Path::new(&base);
        let Ok(entries) = fs::read_dir(kind) else {
            println!("directory not present");
            return;
        };
        let mut tables: Vec<PathBuf> = entries
            .flatten()
            .map(|e| e.path())
            .filter(|p| p.is_dir())
            .collect();
        tables.sort();
        for table in tables {
            found += 1;
            println!("\n## {}", table.file_name().unwrap().to_string_lossy());
            for s in stats_strings(&table) {
                println!("raw stats {s}");
            }
            let url = Url::from_directory_path(&table).unwrap();
            let engine = match create_default_engine(&url) {
                Ok(e) => e,
                Err(e) => {
                    println!("engine error: {e}");
                    continue;
                }
            };
            let snapshot = match Snapshot::builder_for(url.clone()).build(engine.as_ref()) {
                Ok(s) => s,
                Err(e) => {
                    println!("snapshot error: {e}");
                    continue;
                }
            };
            for column in ["d", "f"] {
                if snapshot.schema().field(column).is_none() {
                    println!("column {column} absent");
                    continue;
                }
                println!(
                    "baseline (no predicate) on {column}: {}",
                    fmt_result(run_scan(&url, None, column))
                );
                for (label, op, v) in MATRIX {
                    let label = label.replace('d', column);
                    let pred = build_pred(*op, column, *v, column == "f");
                    println!(
                        "  {label:<18} {}",
                        fmt_result(run_scan(&url, Some(pred), column))
                    );
                }
            }
        }
    }
    if found == 0 {
        println!("no external tables found; rerun when the tables arrive");
    }
}
