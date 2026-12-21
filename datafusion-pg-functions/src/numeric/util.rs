//! Shared building blocks for the numeric UDFs.

use std::sync::Arc;

use datafusion::arrow::array::{ArrayRef, AsArray};
use datafusion::arrow::compute::binary;
use datafusion::arrow::compute::kernels::numeric::{div, rem};
use datafusion::arrow::datatypes::{DataType, Float32Type, Float64Type};
use datafusion::common::utils::take_function_args;
use datafusion::common::{Result, exec_err, internal_err, plan_err};
use datafusion::logical_expr::type_coercion::binary::BinaryTypeCoercer;
use datafusion::logical_expr::{
    ColumnarValue, Operator, ScalarFunctionArgs, ScalarUDFImpl, Signature, Volatility,
};
use datafusion::physical_expr_common::datum::apply;

/// Define a public UDF struct `$udf` named `$name`, plus its `$create`
/// constructor, that applies a float op elementwise and returns the same
/// float type as its input.
///
/// - `op = $op` applies `$op` to both `f64` and `f32` input.
/// - `f64_op = $op` applies `$op` to `f64` input and to `f32` input widened to
///   `f64`.
macro_rules! float_unary_udf {
    ($(#[$meta:meta])* $udf:ident, $create:ident, $name:literal, op = $op:expr) => {
        $crate::numeric::util::float_unary_udf!(@impl $(#[$meta])* $udf, $create, $name, $op, $op);
    };
    ($(#[$meta:meta])* $udf:ident, $create:ident, $name:literal, f64_op = $op:expr) => {
        $crate::numeric::util::float_unary_udf!(
            @impl $(#[$meta])* $udf, $create, $name, $op, |x: f32| ($op)(x as f64) as f32
        );
    };
    (@impl $(#[$meta:meta])* $udf:ident, $create:ident, $name:literal, $f64_op:expr, $f32_op:expr) => {
        $(#[$meta])*
        #[derive(Debug, PartialEq, Eq, Hash)]
        pub struct $udf {
            signature: datafusion::logical_expr::Signature,
        }

        impl Default for $udf {
            fn default() -> Self {
                Self::new()
            }
        }

        impl $udf {
            pub fn new() -> Self {
                Self {
                    signature: datafusion::logical_expr::Signature::uniform(
                        1,
                        vec![
                            datafusion::arrow::datatypes::DataType::Float64,
                            datafusion::arrow::datatypes::DataType::Float32,
                        ],
                        datafusion::logical_expr::Volatility::Immutable,
                    ),
                }
            }
        }

        impl datafusion::logical_expr::ScalarUDFImpl for $udf {
            fn name(&self) -> &str {
                $name
            }

            fn signature(&self) -> &datafusion::logical_expr::Signature {
                &self.signature
            }

            fn return_type(
                &self,
                arg_types: &[datafusion::arrow::datatypes::DataType],
            ) -> datafusion::common::Result<datafusion::arrow::datatypes::DataType> {
                Ok($crate::numeric::util::float_return_type(arg_types))
            }

            fn invoke_with_args(
                &self,
                args: datafusion::logical_expr::ScalarFunctionArgs,
            ) -> datafusion::common::Result<datafusion::logical_expr::ColumnarValue> {
                let args = datafusion::logical_expr::ColumnarValue::values_to_arrays(&args.args)?;
                let [arg] = args.as_slice() else {
                    return datafusion::common::exec_err!(
                        "{} expects exactly 1 argument, got {}",
                        $name,
                        args.len()
                    );
                };
                Ok(datafusion::logical_expr::ColumnarValue::Array(
                    $crate::numeric::util::float_unary($name, arg, $f64_op, $f32_op)?,
                ))
            }
        }

        pub fn $create() -> datafusion::logical_expr::ScalarUDF {
            datafusion::logical_expr::ScalarUDF::new_from_impl($udf::default())
        }
    };
}
pub(crate) use float_unary_udf;

/// `Float32` for `Float32` input, `Float64` otherwise.
pub(crate) fn float_return_type(arg_types: &[DataType]) -> DataType {
    match arg_types.first() {
        Some(DataType::Float32) => DataType::Float32,
        _ => DataType::Float64,
    }
}

/// Apply `f64_op` or `f32_op` to every element of a float array.
pub(crate) fn float_unary(
    name: &str,
    arg: &ArrayRef,
    f64_op: fn(f64) -> f64,
    f32_op: fn(f32) -> f32,
) -> Result<ArrayRef> {
    Ok(match arg.data_type() {
        DataType::Float64 => Arc::new(
            arg.as_primitive::<Float64Type>()
                .unary::<_, Float64Type>(f64_op),
        ),
        DataType::Float32 => Arc::new(
            arg.as_primitive::<Float32Type>()
                .unary::<_, Float32Type>(f32_op),
        ),
        other => return exec_err!("{name} requires float input, got {other:?}"),
    })
}

/// Apply `op` to every pair of elements of two same-length float arrays of
/// the same type. NULL in either operand gives NULL.
pub(crate) fn float_binary(
    name: &str,
    y: &ArrayRef,
    x: &ArrayRef,
    f64_op: fn(f64, f64) -> f64,
    f32_op: fn(f32, f32) -> f32,
) -> Result<ArrayRef> {
    Ok(match y.data_type() {
        DataType::Float64 => Arc::new(binary::<_, _, _, Float64Type>(
            y.as_primitive::<Float64Type>(),
            x.as_primitive::<Float64Type>(),
            f64_op,
        )?),
        DataType::Float32 => Arc::new(binary::<_, _, _, Float32Type>(
            y.as_primitive::<Float32Type>(),
            x.as_primitive::<Float32Type>(),
            f32_op,
        )?),
        other => return exec_err!("{name} requires float operands, got {other:?}"),
    })
}

/// A two-argument UDF evaluated exactly like the DataFusion binary operator
/// `op`: same type coercion, same arrow kernel, same errors (e.g. on a zero
/// integer divisor, as in Postgres). Like Postgres `div`, `Operator::Divide`
/// only accepts integers, so that it always truncates toward zero.
#[derive(Debug, PartialEq, Eq, Hash)]
pub(crate) struct BinaryOperatorUDF {
    name: &'static str,
    op: Operator,
    signature: Signature,
}

impl BinaryOperatorUDF {
    /// `op` must be `Operator::Modulo` or `Operator::Divide`.
    pub(crate) fn new(name: &'static str, op: Operator) -> Self {
        Self {
            name,
            op,
            signature: Signature::user_defined(Volatility::Immutable),
        }
    }
}

impl ScalarUDFImpl for BinaryOperatorUDF {
    fn name(&self) -> &str {
        self.name
    }

    fn signature(&self) -> &Signature {
        &self.signature
    }

    fn return_type(&self, arg_types: &[DataType]) -> Result<DataType> {
        let [y, x] = take_function_args(self.name, arg_types)?;
        BinaryTypeCoercer::new(y, &self.op, x).get_result_type()
    }

    fn invoke_with_args(&self, args: ScalarFunctionArgs) -> Result<ColumnarValue> {
        let [y, x] = take_function_args(self.name, &args.args)?;
        match self.op {
            Operator::Modulo => apply(y, x, rem),
            Operator::Divide => apply(y, x, div),
            op => internal_err!("{}: unsupported operator {op}", self.name),
        }
    }

    fn coerce_types(&self, arg_types: &[DataType]) -> Result<Vec<DataType>> {
        let [y, x] = take_function_args(self.name, arg_types)?;
        if self.op == Operator::Divide && [y, x].iter().any(|t| !t.is_integer() && !t.is_null()) {
            return plan_err!("{} expects integer arguments, got {y} and {x}", self.name);
        }
        let (y, x) = BinaryTypeCoercer::new(y, &self.op, x).get_input_types()?;
        Ok(vec![y, x])
    }
}
