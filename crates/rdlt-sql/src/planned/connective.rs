//! `AND` and `OR` evaluated on every row: DataFusion evaluates the second operand only on the rows
//! the first leaves undecided, on a copy of those rows of every column, so whether a batch fails
//! would depend on its other rows.

use std::fmt;
use std::sync::Arc;

use arrow_array::cast::AsArray as _;
use arrow_array::{BooleanArray, RecordBatch};
use arrow_schema::{DataType, Schema};
use datafusion_common::arrow::compute::kernels::boolean::{and_kleene, or_kleene};
use datafusion_common::{DataFusionError, Result};
use datafusion_expr::{ColumnarValue, Operator};
use datafusion_physical_expr::PhysicalExpr;
use datafusion_physical_expr::expressions::BinaryExpr;

/// An `AND` or an `OR` that evaluates both its operands on every row and combines them as SQL's
/// three-valued logic does.
#[derive(Clone, Debug, Hash, PartialEq, Eq)]
pub(super) struct Connective(BinaryExpr);

impl Connective {
    /// `op`, an `AND` or an `OR`, over `left` and `right`.
    pub(super) fn new(
        left: Arc<dyn PhysicalExpr>,
        op: Operator,
        right: Arc<dyn PhysicalExpr>,
    ) -> Self {
        Self(BinaryExpr::new(left, op, right))
    }
}

impl PhysicalExpr for Connective {
    fn data_type(&self, _input_schema: &Schema) -> Result<DataType> {
        Ok(DataType::Boolean)
    }

    fn nullable(&self, input_schema: &Schema) -> Result<bool> {
        self.0.nullable(input_schema)
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        let left = truths(self.0.left(), batch)?;
        let right = truths(self.0.right(), batch)?;
        let combined = match self.0.op() {
            Operator::And => and_kleene(&left, &right)?,
            _ => or_kleene(&left, &right)?,
        };
        Ok(ColumnarValue::Array(Arc::new(combined)))
    }

    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        self.0.children()
    }

    fn with_new_children(
        self: Arc<Self>,
        children: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        let [left, right] = <[_; 2]>::try_from(children).map_err(|_| {
            DataFusionError::Internal("an AND or an OR has two operands".to_owned())
        })?;
        Ok(Arc::new(Self(BinaryExpr::new(left, *self.0.op(), right))))
    }

    fn fmt_sql(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt_sql(f)
    }
}

impl fmt::Display for Connective {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

/// The truths `operand` gives each of `batch`'s rows.
fn truths(operand: &Arc<dyn PhysicalExpr>, batch: &RecordBatch) -> Result<BooleanArray> {
    let values = operand.evaluate(batch)?.into_array(batch.num_rows())?;
    let truths = values.as_boolean_opt().ok_or_else(|| {
        DataFusionError::Internal("an operand of AND or OR gives no truth".to_owned())
    })?;
    Ok(truths.clone())
}

#[cfg(test)]
mod tests;
