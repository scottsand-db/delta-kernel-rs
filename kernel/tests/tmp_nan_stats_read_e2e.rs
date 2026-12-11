//! TEMPORARY end-to-end probe: checkpoint sidecar row-group pruning with float max stats.
//! Not for merge.

use std::fs;
use std::sync::Arc;

use delta_kernel::Snapshot;
use delta_kernel::arrow::array::{
    Array, ArrayRef, Float32Array, Float64Array, RecordBatch, StringArray,
};
use delta_kernel::checkpoint::{CheckpointSpec, V2CheckpointConfig};
use delta_kernel::expressions::{Expression, Predicate as Pred, Scalar};
use delta_kernel::scan::StatsOptions;
use serde_json::json;
use test_utils::{create_default_engine_mt_executor, into_record_batch, record_batch_to_bytes};
use url::Url;

fn add_line(path: &str, size: usize, max: &str) -> String {
    let stats = format!(
        r#"{{"numRecords":3,"minValues":{{"d":1.0,"f":1.0}},"maxValues":{{"d":{max},"f":{max}}},"nullCount":{{"d":0,"f":0}}}}"#
    );
    json!({"add": {"path": path, "partitionValues": {}, "size": size,
        "modificationTime": 0, "dataChange": true, "stats": stats}})
    .to_string()
}

fn build_table(dir: &std::path::Path) -> Url {
    fs::create_dir_all(dir.join("_delta_log")).unwrap();
    let write = |name: &str, d: Vec<f64>| -> usize {
        let f: Vec<f32> = d.iter().map(|v| *v as f32).collect();
        let batch = RecordBatch::try_from_iter(vec![
            ("d", Arc::new(Float64Array::from(d)) as ArrayRef),
            ("f", Arc::new(Float32Array::from(f)) as ArrayRef),
        ])
        .unwrap();
        let bytes = record_batch_to_bytes(&batch);
        let n = bytes.len();
        fs::write(dir.join(name), bytes).unwrap();
        n
    };
    let size_a = write("a.parquet", vec![1.0, 5.0, f64::NAN]);
    let size_b = write("b.parquet", vec![1.0, 5.0]);
    let schema = json!({"type": "struct", "fields": [
        {"name": "d", "type": "double", "nullable": true, "metadata": {}},
        {"name": "f", "type": "float", "nullable": true, "metadata": {}},
    ]})
    .to_string();
    let proto = json!({"protocol": {"minReaderVersion": 3, "minWriterVersion": 7,
        "readerFeatures": ["v2Checkpoint"], "writerFeatures": ["v2Checkpoint"]}})
    .to_string();
    let meta = json!({"metaData": {
        "id": "e2e", "format": {"provider": "parquet", "options": {}},
        "schemaString": schema, "partitionColumns": [],
        "configuration": {"delta.checkpoint.writeStatsAsStruct": "true"}, "createdTime": 0
    }})
    .to_string();
    let commit = format!(
        "{proto}\n{meta}\n{}\n{}\n",
        add_line("a.parquet", size_a, r#""NaN""#),
        add_line("b.parquet", size_b, "5.0")
    );
    fs::write(dir.join("_delta_log/00000000000000000000.json"), commit).unwrap();
    Url::from_directory_path(dir).unwrap()
}

fn scan_paths(url: &Url, pred: Option<Pred>) -> Vec<String> {
    let engine = create_default_engine_mt_executor(url).unwrap();
    let snapshot = Snapshot::builder_for(url.clone())
        .build(engine.as_ref())
        .unwrap();
    let scan = snapshot
        .scan_builder()
        .with_stats(StatsOptions::all())
        .with_predicate(pred.map(Arc::new))
        .build()
        .unwrap();
    let mut out = Vec::new();
    for sm in scan.scan_metadata(engine.as_ref()).unwrap() {
        let (data, sel) = sm.unwrap().scan_files.into_parts();
        let batch = into_record_batch(data);
        let paths = batch
            .column_by_name("path")
            .unwrap()
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .clone();
        for (i, keep) in sel.iter().enumerate() {
            if *keep {
                out.push(paths.value(i).to_string());
            }
        }
    }
    out
}

#[tokio::test(flavor = "multi_thread")]
async fn tmp_nan_stats_read_e2e_sidecar_row_group() {
    let tmp = tempfile::tempdir().unwrap();
    let url = build_table(&tmp.path().join("t"));
    let d6 = || {
        Pred::gt(
            Expression::column(["d"]),
            Expression::literal(Scalar::Double(6.0)),
        )
    };
    println!("JSON only, no predicate: {:?}", scan_paths(&url, None));
    println!("JSON only, d > 6: {:?}", scan_paths(&url, Some(d6())));

    let engine = create_default_engine_mt_executor(&url).unwrap();
    let snapshot = Snapshot::builder_for(url.clone())
        .build(engine.as_ref())
        .unwrap();
    let spec = CheckpointSpec::V2(V2CheckpointConfig::WithSidecar {
        file_actions_per_sidecar_hint: Some(100),
    });
    snapshot.checkpoint(engine.as_ref(), Some(&spec)).unwrap();
    let sidecars: Vec<String> = fs::read_dir(tmp.path().join("t/_delta_log/_sidecars"))
        .map(|rd| {
            rd.flatten()
                .map(|e| e.file_name().to_string_lossy().into())
                .collect()
        })
        .unwrap_or_default();
    println!("sidecars: {sidecars:?}");
    println!(
        "with sidecar checkpoint, no predicate: {:?}",
        scan_paths(&url, None)
    );
    println!(
        "with sidecar checkpoint, d > 6: {:?}",
        scan_paths(&url, Some(d6()))
    );
    let _ = Expression::literal(Scalar::Double(0.0));
    let _: Option<Box<dyn Array>> = None;
}
