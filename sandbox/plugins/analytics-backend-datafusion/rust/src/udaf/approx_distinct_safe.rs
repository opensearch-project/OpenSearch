/*
 * SPDX-License-Identifier: Apache-2.0
 *
 * The OpenSearch Contributors require contributions made to
 * this file be licensed under the Apache-2.0 license or a
 * compatible open source license.
 */

//! Safe `approx_distinct` override — fixes https://github.com/apache/datafusion/pull/21064
//! by routing Utf8View through consistent &str hashing.
//!
//! TODO: Remove once fixed upstream (likely DataFusion v55/v56).
//! TODO: Evaluate if DF's UDAF extension points (e.g. AccumulatorArgs overrides or
//!       custom PhysicalOptimizerRule to inject CastExec) can avoid same-name overrides.

use datafusion::arrow::array::{
    Array, ArrayRef, LargeStringArray, ListArray, StringArray, StringBuilder, StringViewArray,
};
use datafusion::arrow::datatypes::{DataType, Field, FieldRef};
use datafusion::common::{downcast_value, exec_err, Result};
use datafusion::execution::context::SessionContext;
use datafusion::functions_aggregate::approx_distinct::approx_distinct_udaf;
use datafusion::logical_expr::function::{AccumulatorArgs, StateFieldsArgs};
use datafusion::logical_expr::{Accumulator, AggregateUDFImpl, Signature, Volatility};
use datafusion::scalar::ScalarValue;
use std::sync::Arc;

pub fn register_all(ctx: &SessionContext) {
    ctx.register_udaf(datafusion::logical_expr::AggregateUDF::from(
        SafeApproxDistinct::new(),
    ));
}

#[derive(Debug, PartialEq, Eq, Hash)]
struct SafeApproxDistinct {
    signature: Signature,
}

impl SafeApproxDistinct {
    fn new() -> Self {
        Self {
            signature: Signature::any(1, Volatility::Immutable),
        }
    }
}

impl AggregateUDFImpl for SafeApproxDistinct {
    fn name(&self) -> &str {
        "approx_distinct"
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, args: &[DataType]) -> Result<DataType> {
        approx_distinct_udaf().inner().return_type(args)
    }

    fn state_fields(&self, args: StateFieldsArgs) -> Result<Vec<FieldRef>> {
        approx_distinct_udaf().inner().state_fields(args)
    }

    fn accumulator(&self, acc_args: AccumulatorArgs) -> Result<Box<dyn Accumulator>> {
        let data_type = acc_args.expr_fields[0].data_type();
        if is_string_list(data_type) {
            // Wrap DF's Utf8 accumulator and feed it the list's flattened elements. Keeping the
            // element values inside one HLL makes the partial state identical to scalar-input
            // state, so distributed merge and reduce_eval need no list-specific contract.
            let utf8_args = AccumulatorArgs {
                return_field: acc_args.return_field,
                schema: acc_args.schema,
                ignore_nulls: acc_args.ignore_nulls,
                order_bys: acc_args.order_bys,
                name: acc_args.name,
                is_distinct: acc_args.is_distinct,
                exprs: acc_args.exprs,
                expr_fields: &[Arc::new(Field::new("x", DataType::Utf8, true))],
                is_reversed: acc_args.is_reversed,
            };
            let inner = approx_distinct_udaf().inner().accumulator(utf8_args)?;
            Ok(Box::new(ListStringAccumulator { inner }))
        } else if matches!(data_type, DataType::Utf8View) {
            // Wrap DF's Utf8 accumulator, feed it materialized &str from StringViewArray
            let utf8_args = AccumulatorArgs {
                return_field: acc_args.return_field,
                schema: acc_args.schema,
                ignore_nulls: acc_args.ignore_nulls,
                order_bys: acc_args.order_bys,
                name: acc_args.name,
                is_distinct: acc_args.is_distinct,
                exprs: acc_args.exprs,
                expr_fields: &[Arc::new(Field::new("x", DataType::Utf8, true))],
                is_reversed: acc_args.is_reversed,
            };
            let inner = approx_distinct_udaf().inner().accumulator(utf8_args)?;
            Ok(Box::new(Utf8ViewToUtf8Accumulator { inner }))
        } else {
            approx_distinct_udaf().inner().accumulator(acc_args)
        }
    }

    fn documentation(&self) -> Option<&datafusion::logical_expr::Documentation> {
        None
    }
}

fn is_string_list(data_type: &DataType) -> bool {
    match data_type {
        DataType::List(element) => matches!(
            element.data_type(),
            DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
        ),
        _ => false,
    }
}

fn append_string_elements(values: &ArrayRef, builder: &mut StringBuilder) -> Result<()> {
    match values.data_type() {
        DataType::Utf8 => {
            let array: &StringArray = downcast_value!(values, StringArray);
            for i in 0..array.len() {
                if array.is_valid(i) {
                    builder.append_value(array.value(i));
                }
            }
        }
        DataType::LargeUtf8 => {
            let array: &LargeStringArray = downcast_value!(values, LargeStringArray);
            for i in 0..array.len() {
                if array.is_valid(i) {
                    builder.append_value(array.value(i));
                }
            }
        }
        DataType::Utf8View => {
            let array: &StringViewArray = downcast_value!(values, StringViewArray);
            for i in 0..array.len() {
                if array.is_valid(i) {
                    builder.append_value(array.value(i));
                }
            }
        }
        other => return exec_err!("approx_distinct does not support LIST element type {other}"),
    }
    Ok(())
}

/// Flattens each LIST row's string elements into DF's Utf8 HLL accumulator.
#[derive(Debug)]
struct ListStringAccumulator {
    inner: Box<dyn Accumulator>,
}

impl Accumulator for ListStringAccumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let lists: &ListArray = downcast_value!(values[0], ListArray);
        let mut builder = StringBuilder::new();
        for row in 0..lists.len() {
            if lists.is_valid(row) {
                append_string_elements(&lists.value(row), &mut builder)?;
            }
        }
        self.inner
            .update_batch(&[Arc::new(builder.finish()) as ArrayRef])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.inner.merge_batch(states)
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        self.inner.state()
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        self.inner.evaluate()
    }

    fn size(&self) -> usize {
        self.inner.size()
    }
}

/// Wraps DF's Utf8 HLL accumulator, converting Utf8View batches to StringArray on the fly.
#[derive(Debug)]
struct Utf8ViewToUtf8Accumulator {
    inner: Box<dyn Accumulator>,
}

impl Accumulator for Utf8ViewToUtf8Accumulator {
    fn update_batch(&mut self, values: &[ArrayRef]) -> Result<()> {
        let view_array: &StringViewArray = downcast_value!(values[0], StringViewArray);
        // Materialize as StringArray — consistent hashing via StringHLLAccumulator
        let string_array: StringArray = view_array.iter().collect();
        self.inner
            .update_batch(&[Arc::new(string_array) as ArrayRef])
    }

    fn merge_batch(&mut self, states: &[ArrayRef]) -> Result<()> {
        self.inner.merge_batch(states)
    }

    fn state(&mut self) -> Result<Vec<ScalarValue>> {
        self.inner.state()
    }

    fn evaluate(&mut self) -> Result<ScalarValue> {
        self.inner.evaluate()
    }

    fn size(&self) -> usize {
        self.inner.size()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::arrow::array::{BinaryArray, ListBuilder, StringViewBuilder};
    use datafusion::arrow::datatypes::Schema;
    use datafusion::physical_expr::expressions::Column;

    const UNICODE_A: &str = "\u{00fc}n\u{00ef}-c\u{00f8}d\u{00e9}";
    const UNICODE_B: &str = "\u{65e5}\u{672c}\u{8a9e}";

    fn utf8_view_list(rows: &[&[Option<&str>]]) -> ArrayRef {
        let mut builder = ListBuilder::new(StringViewBuilder::new());
        for row in rows {
            for value in *row {
                match value {
                    Some(value) => builder.values().append_value(*value),
                    None => builder.values().append_null(),
                }
            }
            builder.append(true);
        }
        Arc::new(builder.finish()) as ArrayRef
    }

    fn list_accumulator() -> Box<dyn Accumulator> {
        let list_type = DataType::List(Arc::new(Field::new("element", DataType::Utf8View, true)));
        let field: FieldRef = Arc::new(Field::new("tags", list_type, true));
        let schema = Arc::new(Schema::new(vec![field.as_ref().clone()]));
        let expr: Arc<dyn datafusion::physical_plan::PhysicalExpr> =
            Arc::new(Column::new("tags", 0));
        let return_field: FieldRef = Arc::new(Field::new("distinct_tags", DataType::UInt64, true));
        SafeApproxDistinct::new()
            .accumulator(AccumulatorArgs {
                return_field,
                schema: &schema,
                ignore_nulls: false,
                order_bys: &[],
                name: "distinct_tags",
                is_distinct: false,
                exprs: &[expr],
                expr_fields: &[field],
                is_reversed: false,
            })
            .unwrap()
    }

    fn evaluate(acc: &mut Box<dyn Accumulator>) -> u64 {
        match acc.evaluate().unwrap() {
            ScalarValue::UInt64(Some(value)) => value,
            other => panic!("expected UInt64, got {other:?}"),
        }
    }

    #[test]
    fn list_utf8view_input_counts_flattened_elements() {
        let mut acc = list_accumulator();
        acc.update_batch(&[utf8_view_list(&[
            &[Some("blue"), Some("blue"), Some("red")],
            &[Some("red"), Some("green")],
            &[Some(UNICODE_A), Some(UNICODE_B)],
        ])])
        .unwrap();

        assert_eq!(5, evaluate(&mut acc));
    }

    #[test]
    fn list_input_skips_null_rows_and_null_elements() {
        let mut acc = list_accumulator();
        let mut builder = ListBuilder::new(StringViewBuilder::new());
        builder.values().append_value("blue");
        builder.values().append_null();
        builder.append(true);
        builder.append(false);
        acc.update_batch(&[Arc::new(builder.finish()) as ArrayRef])
            .unwrap();

        assert_eq!(1, evaluate(&mut acc));
    }

    #[test]
    fn list_partial_states_merge_through_the_regular_hll_state() {
        let mut first = list_accumulator();
        first
            .update_batch(&[utf8_view_list(&[&[Some("blue"), Some("red")]])])
            .unwrap();
        let mut second = list_accumulator();
        second
            .update_batch(&[utf8_view_list(&[&[Some("red"), Some("green")]])])
            .unwrap();

        let first_state = first.state().unwrap();
        let second_state = second.state().unwrap();
        let states: Vec<Option<&[u8]>> = [&first_state, &second_state]
            .iter()
            .map(|state| match &state[0] {
                ScalarValue::Binary(Some(bytes)) => Some(bytes.as_slice()),
                other => panic!("expected Binary HLL state, got {other:?}"),
            })
            .collect();
        let states: ArrayRef = Arc::new(BinaryArray::from(states));

        let mut merged = list_accumulator();
        merged.merge_batch(&[states]).unwrap();
        assert_eq!(3, evaluate(&mut merged));
    }
}
