//! **Rows of the signals schema** ([`galata_datawatch::signals::schema`]),
//! built as `py/signals/varcov.py` builds them, and the batch that carries them.

use std::sync::Arc;

use arrow::array::{Array, ArrayRef, BooleanArray, Float64Array, Int64Array, StringArray};
use arrow::record_batch::RecordBatch;
use galata_datawatch::signals;

/// One row. `value` xor `absent`, as the schema requires.
#[derive(Debug, Clone, PartialEq)]
pub struct Row {
    pub signal: String,
    pub horizon: String,
    pub measure: String,
    pub ticker_i: String,
    pub ticker_j: Option<String>,
    pub h: i64,
    pub value: Option<f64>,
    pub absent: Option<String>,
    pub n_eff: Option<f64>,
    pub asof_micros: i64,
    pub target_micros: i64,
    pub computed_micros: i64,
    pub fitted_through_micros: Option<i64>,
    pub fit_from_micros: Option<i64>,
    pub model: String,
    pub params: String,
    pub fitted: bool,
    pub after_gap: bool,
    pub code: String,
    pub run_id: String,
}

/// A float as Python's `repr` writes it in JSON (`0.94`, `1.0`), so `params`
/// reads as `py/signals` wrote it.
pub fn py_float(v: f64) -> String {
    format!("{v:?}")
}

/// The rows as one batch of the signals schema.
pub fn batch(rows: &[Row]) -> Result<RecordBatch, String> {
    let s = |f: fn(&Row) -> String| -> ArrayRef {
        Arc::new(StringArray::from(rows.iter().map(f).collect::<Vec<_>>()))
    };
    let so = |f: fn(&Row) -> Option<String>| -> ArrayRef {
        Arc::new(StringArray::from(rows.iter().map(f).collect::<Vec<_>>()))
    };
    let i = |f: fn(&Row) -> i64| -> ArrayRef {
        Arc::new(Int64Array::from(rows.iter().map(f).collect::<Vec<_>>()))
    };
    let io = |f: fn(&Row) -> Option<i64>| -> ArrayRef {
        Arc::new(Int64Array::from(rows.iter().map(f).collect::<Vec<_>>()))
    };
    let fo = |f: fn(&Row) -> Option<f64>| -> ArrayRef {
        Arc::new(Float64Array::from(rows.iter().map(f).collect::<Vec<_>>()))
    };
    let b = |f: fn(&Row) -> bool| -> ArrayRef {
        Arc::new(BooleanArray::from(rows.iter().map(f).collect::<Vec<_>>()))
    };
    RecordBatch::try_new(
        signals::schema(),
        vec![
            s(|r| r.signal.clone()),
            s(|r| r.horizon.clone()),
            s(|r| r.measure.clone()),
            s(|r| r.ticker_i.clone()),
            so(|r| r.ticker_j.clone()),
            i(|r| r.h),
            fo(|r| r.value),
            so(|r| r.absent.clone()),
            fo(|r| r.n_eff),
            i(|r| r.asof_micros),
            i(|r| r.target_micros),
            i(|r| r.computed_micros),
            io(|r| r.fitted_through_micros),
            io(|r| r.fit_from_micros),
            s(|r| r.model.clone()),
            s(|r| r.params.clone()),
            b(|r| r.fitted),
            b(|r| r.after_gap),
            s(|r| r.code.clone()),
            s(|r| r.run_id.clone()),
        ],
    )
    .map_err(|e| format!("the rows do not make a signals batch: {e}"))
}

/// The rows of one batch of the signals schema.
pub fn from_batch(batch: &RecordBatch) -> Result<Vec<Row>, String> {
    fn col<'a, T: 'static>(b: &'a RecordBatch, name: &str) -> Result<&'a T, String> {
        b.column_by_name(name)
            .and_then(|c| c.as_any().downcast_ref::<T>())
            .ok_or_else(|| format!("not the signals schema: no {name} of the expected type"))
    }
    let s = |name: &str| col::<StringArray>(batch, name);
    let i = |name: &str| col::<Int64Array>(batch, name);
    let f = |name: &str| col::<Float64Array>(batch, name);
    let b = |name: &str| col::<BooleanArray>(batch, name);
    let (signal, horizon, measure) = (s("signal")?, s("horizon")?, s("measure")?);
    let (ticker_i, ticker_j, absent) = (s("ticker_i")?, s("ticker_j")?, s("absent")?);
    let (model, params, code, run_id) = (s("model")?, s("params")?, s("code")?, s("run_id")?);
    let (h, asof, target, computed) = (
        i("h")?,
        i("asof_micros")?,
        i("target_micros")?,
        i("computed_micros")?,
    );
    let (through, from) = (i("fitted_through_micros")?, i("fit_from_micros")?);
    let (value, n_eff) = (f("value")?, f("n_eff")?);
    let (fitted, after_gap) = (b("fitted")?, b("after_gap")?);
    let text = |a: &StringArray, k: usize| (!a.is_null(k)).then(|| a.value(k).to_string());
    let int = |a: &Int64Array, k: usize| (!a.is_null(k)).then(|| a.value(k));
    let float = |a: &Float64Array, k: usize| (!a.is_null(k)).then(|| a.value(k));
    Ok((0..batch.num_rows())
        .map(|k| Row {
            signal: signal.value(k).to_string(),
            horizon: horizon.value(k).to_string(),
            measure: measure.value(k).to_string(),
            ticker_i: ticker_i.value(k).to_string(),
            ticker_j: text(ticker_j, k),
            h: h.value(k),
            value: float(value, k),
            absent: text(absent, k),
            n_eff: float(n_eff, k),
            asof_micros: asof.value(k),
            target_micros: target.value(k),
            computed_micros: computed.value(k),
            fitted_through_micros: int(through, k),
            fit_from_micros: int(from, k),
            model: model.value(k).to_string(),
            params: params.value(k).to_string(),
            fitted: fitted.value(k),
            after_gap: after_gap.value(k),
            code: code.value(k).to_string(),
            run_id: run_id.value(k).to_string(),
        })
        .collect())
}

/// Write one run's rows as the Arrow IPC hand-off `galata-signals-commit`
/// reads, through a temporary and a rename, as `py/signals` writes its own.
pub fn hand_off(rows: &[Row], path: &std::path::Path) -> Result<(), String> {
    let at = |e: &dyn std::fmt::Display| format!("{}: {e}", path.display());
    let batch = batch(rows)?;
    if let Some(parent) = path.parent().filter(|p| !p.as_os_str().is_empty()) {
        std::fs::create_dir_all(parent).map_err(|e| at(&e))?;
    }
    let name = path.file_name().ok_or_else(|| at(&"not a file name"))?;
    let temp = path.with_file_name(format!(".{}.writing", name.to_string_lossy()));
    let file = std::fs::File::create(&temp).map_err(|e| at(&e))?;
    let mut writer =
        arrow::ipc::writer::FileWriter::try_new(file, &signals::schema()).map_err(|e| at(&e))?;
    writer.write(&batch).map_err(|e| at(&e))?;
    writer.finish().map_err(|e| at(&e))?;
    std::fs::rename(&temp, path).map_err(|e| at(&e))
}

/// The rows of a hand-off, whichever calculator wrote it.
pub fn read_hand_off(path: &std::path::Path) -> Result<Vec<Row>, String> {
    let at = |e: &dyn std::fmt::Display| format!("{}: {e}", path.display());
    let file = std::fs::File::open(path).map_err(|e| at(&e))?;
    let reader = arrow::ipc::reader::FileReader::try_new(file, None).map_err(|e| at(&e))?;
    let mut out = Vec::new();
    for batch in reader {
        out.extend(from_batch(&batch.map_err(|e| at(&e))?).map_err(|e| at(&e))?);
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    #[test]
    fn floats_read_as_python_writes_them() {
        assert_eq!(super::py_float(0.94), "0.94");
        assert_eq!(super::py_float(1.0), "1.0");
    }
}
