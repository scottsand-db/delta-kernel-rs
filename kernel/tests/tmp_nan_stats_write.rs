//! TEMPORARY probe: writes float special values through the public write path and
//! prints the raw `add.stats` string. Not for merge.

use std::error::Error;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use delta_kernel::Snapshot;
use delta_kernel::arrow::array::{Array, AsArray, Float32Array, Float64Array, RecordBatch};
use delta_kernel::arrow::util::display::array_value_to_string;
use delta_kernel::committer::FileSystemCommitter;
use delta_kernel::engine::arrow_conversion::TryIntoArrow as _;
use delta_kernel::engine::arrow_data::ArrowEngineData;
use delta_kernel::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use delta_kernel::schema::{DataType, SchemaRef, StructField, StructType};
use delta_kernel::transaction::UpdateTableOperation;
use delta_kernel::transaction::create_table::create_table;
use test_utils::{begin_transaction_with, create_default_engine_mt_executor};
use url::Url;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

const POS_NAN: f64 = f64::from_bits(0x7FF8_0000_0000_0000);
const NEG_NAN: f64 = f64::from_bits(0xFFF8_0000_0000_0000);

fn to_f32(v: f64) -> f32 {
    if v.is_nan() {
        let sign = if v.is_sign_negative() { 0x8000_0000 } else { 0 };
        f32::from_bits(sign | 0x7FC0_0000)
    } else {
        v as f32
    }
}

fn cases() -> Vec<(&'static str, Vec<Option<f64>>)> {
    vec![
        ("neg_nan_mix", vec![Some(1.0), Some(5.0), Some(NEG_NAN)]),
        ("pos_nan_mix", vec![Some(1.0), Some(5.0), Some(POS_NAN)]),
        (
            "both_nan_mix",
            vec![Some(NEG_NAN), Some(1.0), Some(5.0), Some(POS_NAN)],
        ),
        ("only_pos_nan", vec![Some(POS_NAN)]),
        ("only_neg_nan", vec![Some(NEG_NAN)]),
        ("zeros_both", vec![Some(-0.0), Some(0.0)]),
        ("zeros_both_rev", vec![Some(0.0), Some(-0.0)]),
        ("zero_neg_only", vec![Some(-0.0)]),
        ("zero_pos_only", vec![Some(0.0)]),
        (
            "inf_mix",
            vec![Some(f64::NEG_INFINITY), Some(1.0), Some(f64::INFINITY)],
        ),
        ("only_pos_inf", vec![Some(f64::INFINITY)]),
        ("only_neg_inf", vec![Some(f64::NEG_INFINITY)]),
        (
            "nan_and_inf",
            vec![
                Some(POS_NAN),
                Some(f64::INFINITY),
                Some(f64::NEG_INFINITY),
                Some(NEG_NAN),
            ],
        ),
        ("null_and_nan", vec![None, Some(POS_NAN)]),
    ]
}

fn probe_schema() -> TestResult<SchemaRef> {
    Ok(Arc::new(StructType::try_new([
        StructField::nullable("d", DataType::DOUBLE),
        StructField::nullable("f", DataType::FLOAT),
    ])?))
}

fn probe_batch(schema: &SchemaRef, values: &[Option<f64>]) -> TestResult<RecordBatch> {
    let doubles: Float64Array = values.iter().copied().collect();
    let floats: Float32Array = values.iter().map(|v| v.map(to_f32)).collect();
    Ok(RecordBatch::try_new(
        Arc::new(schema.as_ref().try_into_arrow()?),
        vec![Arc::new(doubles), Arc::new(floats)],
    )?)
}

/// Creates a table, writes `values` as one data file, and commits it as version 1.
async fn write_probe_table(
    table_dir: &Path,
    values: &[Option<f64>],
    properties: Vec<(&'static str, &'static str)>,
) -> TestResult<Url> {
    fs::create_dir_all(table_dir)?;
    let table_url = Url::from_directory_path(table_dir).map_err(|_| "invalid table dir")?;
    let engine = create_default_engine_mt_executor(&table_url)?;
    let schema = probe_schema()?;
    let _ = create_table(table_url.as_str(), schema.clone(), "nan-stats-probe", true)
        .with_table_properties(properties)
        .build(engine.as_ref(), Box::new(FileSystemCommitter::new()))?
        .commit(engine.as_ref())?
        .unwrap_committed();

    let snapshot = Snapshot::builder_for(table_url.clone()).build(engine.as_ref())?;
    let mut txn = begin_transaction_with(
        snapshot,
        engine.as_ref(),
        UpdateTableOperation::Write,
        "nan-stats-probe",
        true,
        |builder| builder,
    )?;
    let write_context = txn.write_state()?.write_context_builder().build()?;
    let batch = probe_batch(&schema, values)?;
    let add = engine
        .write_parquet(&ArrowEngineData::new(batch), &write_context)
        .await?;
    txn.add_files(add);
    txn.commit(engine.as_ref())?.unwrap_committed();
    Ok(table_url)
}

/// Returns the raw `add.stats` string of the first Add action in the version 1 commit.
fn add_stats(table_dir: &Path) -> TestResult<String> {
    let commit = fs::read_to_string(table_dir.join("_delta_log/00000000000000000001.json"))?;
    for line in commit.lines() {
        let action: serde_json::Value = serde_json::from_str(line)?;
        if let Some(add) = action.get("add") {
            let stats = add["stats"].as_str().ok_or("add.stats is not a string")?;
            let valid = serde_json::from_str::<serde_json::Value>(stats).is_ok();
            return Ok(format!("{stats} [valid_json={valid}]"));
        }
    }
    Err("no add action in version 1 commit".into())
}

/// Checkpoints version 1 and prints `add.stats` and `add.stats_parsed` for each Add row.
fn checkpoint_and_dump(engine_url: &Url, table_dir: &Path) -> TestResult<()> {
    let engine = create_default_engine_mt_executor(engine_url)?;
    let snapshot = Snapshot::builder_for(engine_url.clone()).build(engine.as_ref())?;
    snapshot.checkpoint(engine.as_ref(), None)?;

    let checkpoint = fs::read_dir(table_dir.join("_delta_log"))?
        .filter_map(|e| e.ok().map(|e| e.path()))
        .find(|p| p.to_string_lossy().ends_with(".checkpoint.parquet"))
        .ok_or("no checkpoint parquet")?;
    println!("NAN_STATS_PROBE checkpoint_file={}", checkpoint.display());
    let reader = ParquetRecordBatchReaderBuilder::try_new(fs::File::open(&checkpoint)?)?.build()?;
    for batch in reader {
        let batch = batch?;
        let add = batch
            .column_by_name("add")
            .ok_or("no add column")?
            .as_struct();
        let stats = add
            .column_by_name("stats")
            .ok_or("no add.stats")?
            .as_string::<i32>();
        let parsed = add
            .column_by_name("stats_parsed")
            .ok_or("no add.stats_parsed")?;
        for row in 0..add.len() {
            if add.is_null(row) {
                continue;
            }
            println!("NAN_STATS_PROBE checkpoint add.stats={}", stats.value(row));
            println!(
                "NAN_STATS_PROBE checkpoint add.stats_parsed={}",
                array_value_to_string(parsed.as_ref(), row)?
            );
        }
    }
    Ok(())
}

#[tokio::test(flavor = "multi_thread")]
async fn tmp_nan_stats_write_probe() -> TestResult {
    let base = std::env::var_os("NAN_STATS_OUT_DIR")
        .map(PathBuf::from)
        .unwrap_or_else(|| std::env::temp_dir().join("tmp_nan_stats_write"));
    println!("NAN_STATS_PROBE out_dir={}", base.display());

    for (name, values) in cases() {
        let dir = base.join("kernel_written").join(name);
        let _ = fs::remove_dir_all(&dir);
        let bits: Vec<String> = values
            .iter()
            .map(|v| v.map_or("null".to_string(), |v| format!("{:016x}", v.to_bits())))
            .collect();
        println!(
            "NAN_STATS_PROBE case={name} input_f64_bits=[{}]",
            bits.join(",")
        );
        let result: TestResult<String> = async {
            write_probe_table(&dir, &values, vec![]).await?;
            add_stats(&dir)
        }
        .await;
        match result {
            Ok(stats) => println!("NAN_STATS_PROBE case={name} stats={stats}"),
            Err(e) => println!("NAN_STATS_PROBE case={name} error={e}"),
        }
    }

    for name in ["neg_nan_mix", "zeros_both"] {
        let values = cases()
            .into_iter()
            .find(|(n, _)| *n == name)
            .map(|(_, v)| v)
            .ok_or("missing case")?;
        let dir = base.join("checkpointed").join(name);
        let _ = fs::remove_dir_all(&dir);
        let url = write_probe_table(
            &dir,
            &values,
            vec![("delta.checkpoint.writeStatsAsStruct", "true")],
        )
        .await?;
        println!("NAN_STATS_PROBE checkpoint_case={name}");
        checkpoint_and_dump(&url, &dir)?;
    }
    Ok(())
}

/// TEMPORARY: checks the proposed stats rule at the arrow level. Every NaN is replaced by the
/// positive NaN, then the total-order `min`/`max` kernels run unchanged.
#[test]
fn tmp_nan_stats_write_canonicalized_min_max() {
    use delta_kernel::arrow::compute::kernels::aggregate::{max, min};

    fn show(v: Option<f64>) -> String {
        match v {
            None => "none".to_string(),
            Some(v) if v.is_nan() && v.is_sign_negative() => "-NaN".to_string(),
            Some(v) if v.is_nan() => "NaN".to_string(),
            Some(v) => format!("{v:?}"),
        }
    }

    println!("case | total-order min / max | canonicalized min / max");
    for (name, values) in cases() {
        let raw = Float64Array::from(values);
        let canonical: Float64Array = raw.unary(|v| if v.is_nan() { f64::NAN } else { v });
        println!(
            "FIX1|{name}|{} / {}|{} / {}",
            show(min(&raw)),
            show(max(&raw)),
            show(min(&canonical)),
            show(max(&canonical)),
        );
    }
}
