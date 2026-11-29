use std::fmt;
use std::sync::Arc;

use arrow_array::cast::AsArray as _;
use arrow_array::{ArrayRef, BooleanArray, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use datafusion_expr::Operator;
use datafusion_physical_expr::PhysicalExpr;
use datafusion_physical_expr::expressions::{BinaryExpr, Column};

use super::Connective;

/// The truths `a` and `b` of every pair of three values, and whether `b` may be null.
fn pairs(nullable: bool) -> RecordBatch {
    let values = [Some(true), Some(false), None];
    let (mut a, mut b) = (Vec::new(), Vec::new());
    for left in values {
        for right in values {
            a.push(left);
            b.push(if nullable {
                right
            } else {
                right.or(Some(false))
            });
        }
    }
    let schema = Schema::new(vec![
        Field::new("a", DataType::Boolean, true),
        Field::new("b", DataType::Boolean, nullable),
    ]);
    let (a, b) = (BooleanArray::from(a), BooleanArray::from(b));
    let columns: Vec<ArrayRef> = vec![Arc::new(a), Arc::new(b)];
    RecordBatch::try_new(Arc::new(schema), columns).unwrap()
}

fn column(name: &str, index: usize) -> Arc<dyn PhysicalExpr> {
    Arc::new(Column::new(name, index))
}

/// An expression as SQL shows it.
struct Shown<'a>(&'a dyn PhysicalExpr);

impl fmt::Display for Shown<'_> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.fmt_sql(f)
    }
}

#[test]
fn an_and_and_an_or_combine_every_row_as_three_valued_logic_does() {
    let batch = pairs(true);
    let (t, f) = (Some(true), Some(false));
    for (op, expected) in [
        (Operator::And, [t, f, None, f, f, f, None, f, None]),
        (Operator::Or, [t, t, t, t, f, None, t, None, None]),
    ] {
        let connective = Connective::new(column("a", 0), op, column("b", 1));
        let truths = connective.evaluate(&batch).unwrap().into_array(9).unwrap();
        let truths: Vec<Option<bool>> = truths.as_boolean().iter().collect();
        assert_eq!(truths, expected, "{op}");
    }
}

#[test]
fn a_connective_is_typed_shown_and_rebuilt_as_the_operator_it_stands_for() {
    for nullable in [false, true] {
        let schema = pairs(nullable).schema();
        let both = || Connective::new(column("b", 1), Operator::And, column("b", 1));
        let binary = BinaryExpr::new(column("b", 1), Operator::And, column("b", 1));
        assert_eq!(both().data_type(&schema).unwrap(), DataType::Boolean);
        assert_eq!(both().nullable(&schema).unwrap(), nullable);
        assert_eq!(both().to_string(), binary.to_string());
        assert_eq!(Shown(&both()).to_string(), Shown(&binary).to_string());
        let rebuilt = Arc::new(both())
            .with_new_children(vec![column("a", 0), column("b", 1)])
            .unwrap();
        let expected: Arc<dyn PhysicalExpr> = Arc::new(Connective::new(
            column("a", 0),
            Operator::And,
            column("b", 1),
        ));
        assert!(rebuilt.as_ref().eq(expected.as_ref()), "{rebuilt}");
        assert_eq!(both().children().len(), 2);
        assert!(
            Arc::new(both())
                .with_new_children(vec![column("a", 0)])
                .is_err()
        );
    }
}
