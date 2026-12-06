//! `ScanFilter`: pushed predicates compiled to DataFusion physical expressions and
//! evaluated on the arrays the scan emits, one decode group at a time.

use super::round::StagedDecoder;
use datafusion::arrow::array::{Array, ArrayRef, BooleanArray, RecordBatch};
use datafusion::arrow::compute::{and, cast, prep_null_mask_filter};
use datafusion::arrow::datatypes::{Schema, SchemaRef};
use datafusion::catalog::Session;
use datafusion::common::cast::as_boolean_array;
use datafusion::common::{DFSchema, Result, ScalarValue};
use datafusion::logical_expr::execution_props::ExecutionProps;
use datafusion::logical_expr::expr_rewriter::unnormalize_col;
use datafusion::logical_expr::physical_planning_context::PhysicalPlanningContext;
use datafusion::logical_expr::simplify::SimplifyContext;
use datafusion::logical_expr::utils::split_conjunction;
use datafusion::logical_expr::{Expr, Operator, ScalarUDF, TableProviderFilterPushDown};
use datafusion::optimizer::simplify_expressions::ExprSimplifier;
use datafusion::physical_expr::{PhysicalExpr, create_physical_expr};
use std::collections::BTreeSet;
use std::sync::{Arc, LazyLock};

/// The table columns a predicate reads, or `None` when it cannot be evaluated by a scan:
/// it is volatile, reads no column, or reads one the table does not have.
fn scan_columns(predicate: &Expr, schema: &Schema) -> Option<BTreeSet<usize>> {
    if predicate.is_volatile() {
        return None;
    }
    let mut columns = BTreeSet::new();
    for column in predicate.column_refs() {
        columns.insert(schema.index_of(&column.name).ok()?);
    }
    (!columns.is_empty()).then_some(columns)
}

/// Compiles a predicate without a session, as a check that DataFusion can evaluate it.
///
/// A function that exists only in a session (a UDF) does not compile here, so a filter
/// that calls one is `Unsupported` and stays above the scan. The scan compiles the same
/// predicates again with the session; planning a query pays for both.
fn compiles(predicate: &Expr, schema: &SchemaRef) -> bool {
    let Ok(df_schema) = DFSchema::try_from(Arc::clone(schema)) else {
        return false;
    };
    let context = SimplifyContext::builder()
        .with_schema(Arc::new(df_schema.clone()))
        .build();
    let Ok(coerced) = ExprSimplifier::new(context).coerce(predicate.clone(), &df_schema) else {
        return false;
    };
    create_physical_expr(
        &coerced,
        &df_schema,
        &ExecutionProps::new(),
        &PhysicalPlanningContext::default(),
    )
    .is_ok()
}

/// Whether `function` is one of DataFusion's own functions that are pushed like a
/// comparison: `upper`, `lower`, `character_length` (`length`, `char_length`),
/// `octet_length`, `starts_with`, `ends_with`, `contains`, `btrim` (`trim`), `ltrim`
/// and `rtrim`. They accept every value of their argument types, never fail, are not
/// volatile and read nothing but their arguments.
///
/// The implementation is compared, not the name: a session can register its own
/// function under the name of a built-in one, and nothing is known about that one.
fn is_safe_function(function: &ScalarUDF) -> bool {
    use datafusion::functions::{string, unicode};
    static SAFE: LazyLock<Vec<Arc<ScalarUDF>>> = LazyLock::new(|| {
        vec![
            string::upper(),
            string::lower(),
            string::octet_length(),
            string::starts_with(),
            string::ends_with(),
            string::contains(),
            string::btrim(),
            string::ltrim(),
            string::rtrim(),
            unicode::character_length(),
        ]
    });
    SAFE.iter().any(|safe| safe.as_ref() == function)
}

/// Whether evaluating the expression can neither fail nor depend on anything but the
/// values of the columns: comparisons, `IN`, `BETWEEN`, `LIKE`, null and truth tests,
/// their `AND`/`OR`/`NOT` combinations, casts that every value passes, and the
/// functions [`is_safe_function`] accepts.
///
/// Any other function, arithmetic or a cast from text is none of these. A cast can fail on a
/// row another conjunct rejects, and DataFusion decides by its own evaluation order
/// whether the query fails; a function can read the schema (`arrow_field`), which the
/// scan does not reproduce while it filters.
fn is_plain_predicate(expr: &Expr, schema: &DFSchema) -> bool {
    use datafusion::arrow::datatypes::DataType;
    use datafusion::logical_expr::{Between, BinaryExpr, Cast, ExprSchemable, Like};
    let plain = |expr: &Expr| is_plain_predicate(expr, schema);
    match expr {
        Expr::Column(_) | Expr::Literal(..) => true,
        Expr::BinaryExpr(BinaryExpr { left, op, right }) => {
            matches!(
                op,
                Operator::Eq
                    | Operator::NotEq
                    | Operator::Lt
                    | Operator::LtEq
                    | Operator::Gt
                    | Operator::GtEq
                    | Operator::And
                    | Operator::Or
                    | Operator::IsDistinctFrom
                    | Operator::IsNotDistinctFrom
            ) && plain(left)
                && plain(right)
        }
        Expr::Not(inner)
        | Expr::IsNull(inner)
        | Expr::IsNotNull(inner)
        | Expr::IsTrue(inner)
        | Expr::IsFalse(inner)
        | Expr::IsUnknown(inner)
        | Expr::IsNotTrue(inner)
        | Expr::IsNotFalse(inner)
        | Expr::IsNotUnknown(inner) => plain(inner),
        Expr::Between(Between {
            expr, low, high, ..
        }) => plain(expr) && plain(low) && plain(high),
        Expr::InList(in_list) => plain(&in_list.expr) && in_list.list.iter().all(plain),
        Expr::Like(Like { expr, pattern, .. }) => {
            plain(expr) && matches!(pattern.as_ref(), Expr::Literal(..))
        }
        Expr::Cast(Cast { expr, field }) => {
            let Ok(from) = expr.get_type(schema) else {
                return false;
            };
            let to = field.data_type();
            let small_integer = matches!(
                from,
                DataType::Int8
                    | DataType::Int16
                    | DataType::Int32
                    | DataType::UInt8
                    | DataType::UInt16
                    | DataType::UInt32
            );
            let widens = from == *to
                || matches!(
                    to,
                    DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View
                )
                || (small_integer
                    && matches!(to, DataType::Int64 | DataType::Float32 | DataType::Float64))
                || (from == DataType::Float32 && *to == DataType::Float64);
            widens && plain(expr)
        }
        Expr::ScalarFunction(function) => {
            is_safe_function(&function.func) && function.args.iter().all(plain)
        }
        _ => false,
    }
}

/// The one implementation of `TableProvider::supports_filters_pushdown`.
///
/// A filter is `Inexact` when the scan can evaluate it: it reads only columns of
/// `schema`, DataFusion can compile it, and it is a plain predicate: one that cannot
/// fail and reads only the values of its columns (comparisons, `IN`, `BETWEEN`, `LIKE`,
/// null tests, a list of string functions, widening casts and their combinations).
/// Everything else is `Unsupported`.
///
/// If one filter of the query is not a plain predicate, the scan removes no row with
/// any of them: it would otherwise remove rows on which that filter fails, and hide an
/// error DataFusion reports on the full table. The filters are then all reported
/// `Inexact` all the same, provided one of them is plain. The scan has to see that one
/// of them is not plain, and it still needs the plain ones for a record it cannot emit
/// (a coordinate its column cannot hold): such a record fails the query unless a plain
/// filter shows the query does not return it. See [`ScanFilter::removes_rows`].
///
/// All of this holds for the filters DataFusion shows the table. It keeps a volatile
/// filter (one that calls `random()`, for example) to itself and does not pass it to
/// `supports_filters_pushdown`, so `filters` may not be every filter of the query, and
/// the scan can remove a row on which such a filter would have failed.
///
/// `Exact` is never declared: DataFusion keeps its own filter above the scan, which is
/// what allows the scan to skip a predicate it could not compile or that an index
/// already answers.
pub fn classify_filters(filters: &[&Expr], schema: &SchemaRef) -> Vec<TableProviderFilterPushDown> {
    let filters: Vec<Expr> = filters
        .iter()
        .map(|filter| unnormalize_col((*filter).clone()))
        .collect();
    let df_schema = DFSchema::try_from(Arc::clone(schema)).ok();
    // The filters the scan can evaluate.
    let usable: Vec<bool> = filters
        .iter()
        .map(|filter| {
            df_schema
                .as_ref()
                .is_some_and(|df_schema| is_plain_predicate(filter, df_schema))
                && scan_columns(filter, schema).is_some()
                && compiles(filter, schema)
        })
        .collect();
    let all_plain = df_schema.as_ref().is_some_and(|df_schema| {
        filters
            .iter()
            .all(|filter| is_plain_predicate(filter, df_schema))
    });
    let any_usable = usable.contains(&true);
    usable
        .iter()
        .map(|&usable| {
            if usable || (!all_plain && any_usable) {
                TableProviderFilterPushDown::Inexact
            } else {
                TableProviderFilterPushDown::Unsupported
            }
        })
        .collect()
}

/// The filters an index may select regions with: all of them when the scan removes
/// rows with its filters, none otherwise (see [`ScanFilter::removes_rows`]).
pub fn region_filters<'a>(filters: &'a [Expr], schema: &SchemaRef) -> &'a [Expr] {
    let all_plain = DFSchema::try_from(Arc::clone(schema)).is_ok_and(|df_schema| {
        filters
            .iter()
            .all(|filter| is_plain_predicate(&unnormalize_col(filter.clone()), &df_schema))
    });
    if all_plain { filters } else { &[] }
}

/// The predicates evaluated once the columns of one decode group are available.
pub struct FilterStage {
    /// Table columns of the batch the predicates are evaluated on, ascending.
    pub columns: Vec<usize>,
    /// Schema of that batch.
    pub schema: SchemaRef,
    predicates: Vec<Arc<dyn PhysicalExpr>>,
    /// The same predicates over the wide types of the columns, when one has a wide type.
    wide: Option<(SchemaRef, Vec<Arc<dyn PhysicalExpr>>)>,
}

/// Pushed predicates, split into conjuncts and ordered by decode group.
pub struct ScanFilter {
    stages: Vec<FilterStage>,
    raw_equalities: Vec<(usize, Vec<u8>)>,
    predicates: usize,
    removes_rows: bool,
}

impl std::fmt::Debug for ScanFilter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ScanFilter")
            .field("stages", &self.stages.len())
            .field("predicates", &self.predicates)
            .field("raw_equalities", &self.raw_equalities.len())
            .finish()
    }
}

impl ScanFilter {
    /// Compiles the pushed filters against the table schema. Returns `None` when there
    /// is nothing to evaluate.
    ///
    /// `answered` lists the filters (by position) an indexed scan already guarantees;
    /// they are not evaluated. Each remaining filter is split into its conjuncts, and a
    /// conjunct that is volatile or cannot be compiled is skipped, which is safe because
    /// the pushdown is `Inexact`. A conjunct belongs to the highest decode group among
    /// the columns it reads.
    ///
    /// When one of the filters is not a plain predicate, only the plain ones are
    /// compiled and the scan does not remove rows with them
    /// (see [`Self::removes_rows`]).
    pub fn try_new<D: StagedDecoder>(
        session: &dyn Session,
        filters: &[Expr],
        scan_schema: &SchemaRef,
        answered: &[usize],
        decoder: &D,
    ) -> Result<Option<Self>> {
        // Conjuncts by group, with the table columns each one reads.
        let table_schema = DFSchema::try_from(Arc::clone(scan_schema))?;
        let plain: Vec<bool> = filters
            .iter()
            .map(|filter| is_plain_predicate(&unnormalize_col(filter.clone()), &table_schema))
            .collect();
        let removes_rows = !plain.contains(&false);
        let mut by_group: Vec<Vec<(Expr, BTreeSet<usize>)>> = Vec::new();
        for (position, filter) in filters.iter().enumerate() {
            if answered.contains(&position) || !plain[position] {
                continue;
            }
            for conjunct in split_conjunction(filter) {
                let conjunct = unnormalize_col(conjunct.clone());
                let Some(columns) = scan_columns(&conjunct, scan_schema) else {
                    continue;
                };
                if !compiles(&conjunct, scan_schema) {
                    continue;
                }
                let group = columns
                    .iter()
                    .map(|&column| decoder.group(column))
                    .max()
                    .unwrap_or(0) as usize;
                if by_group.len() <= group {
                    by_group.resize_with(group + 1, Vec::new);
                }
                by_group[group].push((conjunct, columns));
            }
        }

        let mut stages = Vec::new();
        let mut raw_equalities = Vec::new();
        let mut predicate_count = 0;
        for conjuncts in by_group {
            if conjuncts.is_empty() {
                continue;
            }
            let columns: Vec<usize> = conjuncts
                .iter()
                .flat_map(|(_, columns)| columns.iter().copied())
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect();
            // A column with a wide type can carry NULL in place of a value it cannot
            // hold, so it is nullable in the batch the predicates see.
            let has_wide = columns
                .iter()
                .any(|&column| decoder.wide_type(column).is_some());
            let schema = Arc::new(Schema::new(
                columns
                    .iter()
                    .map(|&column| {
                        let field = scan_schema.field(column).clone();
                        match decoder.wide_type(column) {
                            Some(_) => field.with_nullable(true),
                            None => field,
                        }
                    })
                    .collect::<Vec<_>>(),
            ));
            let wide_schema = has_wide.then(|| {
                Arc::new(Schema::new(
                    columns
                        .iter()
                        .map(|&column| {
                            let field = scan_schema.field(column).clone();
                            match decoder.wide_type(column) {
                                Some(wide) => field.with_data_type(wide).with_nullable(true),
                                None => field,
                            }
                        })
                        .collect::<Vec<_>>(),
                ))
            });
            let df_schema = DFSchema::try_from(Arc::clone(&schema))?;
            let wide_df_schema = match &wide_schema {
                Some(schema) => Some(DFSchema::try_from(Arc::clone(schema))?),
                None => None,
            };

            let mut predicates = Vec::new();
            let mut wide_predicates = Some(Vec::new());
            for (conjunct, _) in conjuncts {
                // DataFusion's own planner: coercion, then `create_physical_expr`.
                let Ok(predicate) = session.create_physical_expr(conjunct.clone(), &df_schema)
                else {
                    continue;
                };
                predicates.push(predicate);
                if let Some((column, literal)) = raw_equality(&conjunct, scan_schema, decoder) {
                    raw_equalities.push((column, literal));
                }
                if let Some(wide_df_schema) = &wide_df_schema {
                    match session.create_physical_expr(conjunct, wide_df_schema) {
                        Ok(predicate) => {
                            if let Some(wide_predicates) = &mut wide_predicates {
                                wide_predicates.push(predicate);
                            }
                        }
                        // Without the wide form a wide value cannot be decided: the row
                        // is kept and fails if its column is emitted.
                        Err(_) => wide_predicates = None,
                    }
                }
            }
            if predicates.is_empty() {
                continue;
            }
            predicate_count += predicates.len();
            stages.push(FilterStage {
                columns,
                schema,
                predicates,
                wide: wide_schema.zip(wide_predicates),
            });
        }
        if !removes_rows {
            raw_equalities.clear();
        }
        Ok((!stages.is_empty()).then_some(Self {
            stages,
            raw_equalities,
            predicates: predicate_count,
            removes_rows,
        }))
    }

    /// Whether the scan removes the rows its predicates reject.
    ///
    /// It does when every filter of the query is a plain predicate. Otherwise a filter
    /// may fail on a row, and DataFusion has to see every row to report that as it
    /// would on the full table. The predicates then decide one thing only: whether a
    /// record the scan cannot emit, because a coordinate does not fit its column, is one
    /// the query does not return anyway. Such a record is dropped; one that passes the
    /// predicates fails the scan, also when a filter that is not plain would have
    /// rejected it.
    pub fn removes_rows(&self) -> bool {
        self.removes_rows
    }

    /// The stages, in the order they are evaluated.
    pub fn stages(&self) -> &[FilterStage] {
        &self.stages
    }

    /// Number of compiled predicates (conjuncts).
    pub fn predicate_count(&self) -> usize {
        self.predicates
    }

    /// Every table column a predicate reads.
    pub fn columns(&self) -> BTreeSet<usize> {
        self.stages
            .iter()
            .flat_map(|stage| stage.columns.iter().copied())
            .collect()
    }

    /// Columns the scan must decode: the projection plus every column a predicate reads.
    pub fn decode_set(&self, projection: &[usize]) -> Vec<usize> {
        let mut columns = self.columns();
        columns.extend(projection.iter().copied());
        columns.into_iter().collect()
    }

    /// `(table column, bytes)` for every conjunct of the form `column = 'literal'` on a
    /// column the format declares raw-identical: a record whose raw field differs is
    /// certainly rejected. The same conjuncts are still evaluated by [`Self::keep`].
    pub fn raw_equalities(&self) -> &[(usize, Vec<u8>)] {
        &self.raw_equalities
    }

    /// Rows that survive the predicates of one stage, given a batch of the stage's
    /// columns. The mask has no nulls: a predicate that evaluates to NULL rejects the
    /// row, as a `WHERE` clause does.
    ///
    /// A predicate that fails on the batch decides nothing here. The scan evaluates the
    /// conjuncts of a filter one by one and in its own order, so it may reach a
    /// conjunct on rows another conjunct guards it from, as the cast in
    /// `x <> 'NA' AND CAST(x AS INT) > 0`. The pushdown is `Inexact`: DataFusion
    /// evaluates the whole filter again on the rows the scan returns, with its own
    /// evaluation order, and reports the error if it still applies.
    pub fn keep(&self, stage: usize, decoded: &RecordBatch) -> Result<BooleanArray> {
        let mut mask: Option<BooleanArray> = None;
        for predicate in &self.stages[stage].predicates {
            let Ok(value) = predicate
                .evaluate(decoded)
                .and_then(|value| value.into_array(decoded.num_rows()))
            else {
                continue;
            };
            let value = as_boolean_array(&value)?;
            let value = if value.null_count() > 0 {
                prep_null_mask_filter(value)
            } else {
                value.clone()
            };
            mask = Some(match mask {
                None => value,
                Some(mask) => and(&mask, &value)?,
            });
        }
        Ok(mask.unwrap_or_else(|| BooleanArray::from(vec![true; decoded.num_rows()])))
    }

    /// Whether one row survives the predicates of a stage when the listed columns hold
    /// values their own type cannot represent.
    ///
    /// `decoded` is the batch [`Self::keep`] saw (with NULL in place of those values) and
    /// `wide` gives `(table column, value)` for the row. The predicates are evaluated
    /// over the wide types, so the answer is the one the real values give. When that is
    /// not possible the row is kept: the caller fails the scan if the row is emitted.
    pub fn keep_wide(
        &self,
        stage: usize,
        decoded: &RecordBatch,
        row: usize,
        wide: &[(usize, ScalarValue)],
    ) -> Result<bool> {
        let stage = &self.stages[stage];
        let Some((schema, predicates)) = &stage.wide else {
            // A predicate of the stage has no wide form, so the real value cannot be
            // tested here. Keeping the row is safe: DataFusion evaluates the predicate
            // again above the scan, and a row that reaches the output with a value its
            // column cannot hold fails the scan.
            return Ok(true);
        };
        let mut columns: Vec<ArrayRef> = Vec::with_capacity(stage.columns.len());
        for (position, column) in stage.columns.iter().enumerate() {
            let data_type = schema.field(position).data_type();
            let array = match wide.iter().find(|(wide_column, _)| wide_column == column) {
                Some((_, value)) => value.cast_to(data_type)?.to_array()?,
                None => cast(&decoded.column(position).slice(row, 1), data_type)?,
            };
            columns.push(array);
        }
        let batch = RecordBatch::try_new(Arc::clone(schema), columns)?;
        for predicate in predicates {
            // As in `keep`: a predicate that fails decides nothing.
            let Ok(value) = predicate
                .evaluate(&batch)
                .and_then(|value| value.into_array(1))
            else {
                continue;
            };
            let value = as_boolean_array(&value)?;
            if value.is_null(0) || !value.value(0) {
                return Ok(false);
            }
        }
        Ok(true)
    }
}

/// `column = 'literal'` (either order) on a raw-identical column, as `(column, bytes)`.
fn raw_equality<D: StagedDecoder>(
    conjunct: &Expr,
    schema: &Schema,
    decoder: &D,
) -> Option<(usize, Vec<u8>)> {
    let Expr::BinaryExpr(binary) = conjunct else {
        return None;
    };
    if binary.op != Operator::Eq {
        return None;
    }
    let (column, literal) = match (binary.left.as_ref(), binary.right.as_ref()) {
        (Expr::Column(column), Expr::Literal(literal, _))
        | (Expr::Literal(literal, _), Expr::Column(column)) => (column, literal),
        _ => return None,
    };
    let index = schema.index_of(&column.name).ok()?;
    if !decoder.raw_identical(index) {
        return None;
    }
    match literal {
        ScalarValue::Utf8(Some(text))
        | ScalarValue::LargeUtf8(Some(text))
        | ScalarValue::Utf8View(Some(text)) => Some((index, text.as_bytes().to_vec())),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::pushdown::round::FieldDecoder;
    use datafusion::arrow::array::{Float32Array, StringArray, UInt32Array};
    use datafusion::arrow::datatypes::{DataType, Field};
    use datafusion::logical_expr::{col, lit};
    use datafusion::prelude::{SessionContext, random};
    use std::ops::Range;

    /// `name` and `kind` are raw-identical fixed fields, `pos` a UInt32 with a wide type,
    /// `score` a float, `tag` a column of a second decode group.
    struct TestDecoder;

    struct NoFields;

    impl FieldDecoder for NoFields {
        fn append(&mut self, _raw: &[u8]) -> Result<()> {
            Ok(())
        }
        fn finish(&mut self) -> Result<Vec<ArrayRef>> {
            Ok(Vec::new())
        }
    }

    impl StagedDecoder for TestDecoder {
        type Fields = NoFields;
        fn raw_field_count(&self) -> usize {
            5
        }
        fn raw_field(&self, column: usize) -> usize {
            column
        }
        fn group(&self, column: usize) -> u8 {
            u8::from(column == 4)
        }
        fn raw_identical(&self, column: usize) -> bool {
            column < 2
        }
        fn wide_type(&self, column: usize) -> Option<DataType> {
            (column == 2).then_some(DataType::UInt64)
        }
        fn tokenize(&self, _record: &[u8], _fields: &mut [Range<usize>]) -> Result<bool> {
            Ok(true)
        }
        fn field_decoder(&self, _raw_field: usize, _columns: &[usize], _lenient: bool) -> NoFields {
            NoFields
        }
    }

    fn schema() -> SchemaRef {
        Arc::new(Schema::new(vec![
            Field::new("name", DataType::Utf8, false),
            Field::new("kind", DataType::Utf8, false),
            Field::new("pos", DataType::UInt32, false),
            Field::new("score", DataType::Float32, true),
            Field::new("tag", DataType::Utf8, true),
        ]))
    }

    fn compile(filters: &[Expr], answered: &[usize]) -> Option<ScanFilter> {
        let ctx = SessionContext::new();
        ScanFilter::try_new(&ctx.state(), filters, &schema(), answered, &TestDecoder).unwrap()
    }

    #[test]
    fn classifies_what_datafusion_can_compile() {
        let schema = schema();
        let classify = |filter: Expr| classify_filters(&[&filter], &schema)[0].clone();
        let inexact = TableProviderFilterPushDown::Inexact;
        let unsupported = TableProviderFilterPushDown::Unsupported;

        assert_eq!(classify(col("name").eq(lit("a"))), inexact);
        assert_eq!(classify(col("pos").gt(lit(5i64))), inexact);
        assert_eq!(classify(col("score").is_null()), inexact);
        assert_eq!(classify(col("tag").like(lit("a%"))), inexact);
        assert_eq!(
            classify(col("name").eq(lit("a")).or(col("pos").lt(lit(3u32)))),
            inexact
        );
        // A qualified column is the table's own column.
        assert_eq!(
            classify(Expr::Column(datafusion::common::Column::new(Some("t"), "name")).eq(lit("a"))),
            inexact
        );
        // Unknown column, no column, volatile, never `Exact`.
        assert_eq!(classify(col("absent").eq(lit("a"))), unsupported);
        assert_eq!(classify(lit(true)), unsupported);
        assert_eq!(
            classify(col("score").gt(random())),
            unsupported,
            "volatile predicates stay with DataFusion"
        );
    }

    #[test]
    fn splits_conjuncts_by_decode_group_and_skips_answered_filters() {
        let filters = vec![
            col("name").eq(lit("a")).and(col("tag").eq(lit("x"))),
            col("pos").gt(lit(5u32)),
            col("kind").eq(lit("gene")).or(col("tag").is_null()),
        ];
        let filter = compile(&filters, &[]).unwrap();
        assert_eq!(filter.stages().len(), 2);
        assert_eq!(filter.stages()[0].columns, vec![0, 2]);
        // The OR reads a column of each group, so it waits for the later group.
        assert_eq!(filter.stages()[1].columns, vec![1, 4]);
        assert_eq!(filter.predicate_count(), 4);
        assert_eq!(
            filter.columns().into_iter().collect::<Vec<_>>(),
            [0, 1, 2, 4]
        );
        assert_eq!(filter.decode_set(&[3, 0]), vec![0, 1, 2, 3, 4]);

        let filter = compile(&filters, &[0, 2]).unwrap();
        assert_eq!(filter.stages().len(), 1);
        assert_eq!(filter.stages()[0].columns, vec![2]);
        assert!(compile(&filters, &[0, 1, 2]).is_none());
        assert!(compile(&[col("score").gt(random())], &[]).is_none());
    }

    #[test]
    fn the_scan_removes_rows_only_when_every_filter_is_plain() {
        use datafusion::common::exec_err;
        use datafusion::logical_expr::{ColumnarValue, Volatility, create_udf};
        use datafusion::prelude::{abs, upper};
        let schema = schema();
        let inexact = TableProviderFilterPushDown::Inexact;
        let unsupported = TableProviderFilterPushDown::Unsupported;
        let plain = col("name").eq(lit("a"));
        let built_in = upper(col("kind")).eq(lit("A"));
        let arithmetic = abs(col("pos")).gt(lit(0u32));
        // A function a session registered under the name of a built-in one.
        let own_upper = create_udf(
            "upper",
            vec![DataType::Utf8],
            DataType::Utf8,
            Volatility::Immutable,
            Arc::new(|_: &[ColumnarValue]| exec_err!("no value is accepted")),
        );
        let overridden = own_upper.call(vec![col("kind")]).eq(lit("A"));

        for (other, removes_rows) in [(built_in, true), (arithmetic, false), (overridden, false)] {
            // Alone, a filter the scan does not evaluate stays with DataFusion.
            let alone = classify_filters(&[&other], &schema);
            assert_eq!(
                alone[0],
                if removes_rows {
                    inexact.clone()
                } else {
                    unsupported.clone()
                },
                "{other}"
            );
            // Next to a plain filter both reach the scan, which then removes rows only
            // if both are plain.
            let filters = vec![plain.clone(), other.clone()];
            assert_eq!(
                classify_filters(&[&filters[0], &filters[1]], &schema),
                vec![inexact.clone(), inexact.clone()],
                "{other}"
            );
            let filter = compile(&filters, &[]).unwrap();
            assert_eq!(filter.removes_rows(), removes_rows, "{other}");
            assert_eq!(
                region_filters(&filters, &schema).len(),
                if removes_rows { 2 } else { 0 }
            );
            if !removes_rows {
                // Only the plain filter is compiled, and nothing is rejected on raw bytes.
                assert_eq!(filter.predicate_count(), 1, "{other}");
                assert!(filter.raw_equalities().is_empty(), "{other}");
            }
        }
    }

    #[test]
    fn raw_equalities_are_only_string_equalities_on_declared_columns() {
        let filter = compile(
            &[
                col("name").eq(lit("a")),
                lit("gene").eq(col("kind")),
                col("kind").not_eq(lit("exon")),
                col("tag").eq(lit("x")),
                col("pos").eq(lit(5u32)),
                col("name").eq(lit("b")).or(col("name").eq(lit("c"))),
            ],
            &[],
        )
        .unwrap();
        assert_eq!(
            filter.raw_equalities(),
            &[(0, b"a".to_vec()), (1, b"gene".to_vec())]
        );
    }

    #[test]
    fn keep_uses_datafusion_semantics() {
        let filter = compile(
            &[
                col("score").gt(lit(1.0f32)),
                col("name").in_list(vec![lit("a"), lit("b"), lit("c"), lit("d")], false),
            ],
            &[],
        )
        .unwrap();
        let stage = &filter.stages()[0];
        assert_eq!(stage.columns, vec![0, 3]);
        let batch = RecordBatch::try_new(
            Arc::clone(&stage.schema),
            vec![
                Arc::new(StringArray::from(vec!["a", "b", "z", "c", "d"])),
                Arc::new(Float32Array::from(vec![
                    Some(2.0),
                    None,
                    Some(5.0),
                    Some(f32::NAN),
                    Some(0.5),
                ])),
            ],
        )
        .unwrap();
        let mask = filter.keep(0, &batch).unwrap();
        // NULL rejects; NaN is the largest float in DataFusion's total order.
        assert_eq!(
            mask,
            BooleanArray::from(vec![true, false, false, true, false])
        );
    }

    #[test]
    fn keep_wide_decides_on_the_real_value() {
        let filter = compile(
            &[col("pos").lt_eq(lit(2000u32)), col("name").eq(lit("a"))],
            &[],
        )
        .unwrap();
        let stage = &filter.stages()[0];
        // The value of row 1 does not fit UInt32: the batch holds NULL for it.
        let batch = RecordBatch::try_new(
            Arc::clone(&stage.schema),
            vec![
                Arc::new(StringArray::from(vec!["a", "a"])),
                Arc::new(UInt32Array::from(vec![Some(7), None])),
            ],
        )
        .unwrap();
        assert_eq!(
            filter.keep(0, &batch).unwrap(),
            BooleanArray::from(vec![true, false])
        );
        let wide = [(2, ScalarValue::UInt64(Some(5_000_000_000)))];
        assert!(!filter.keep_wide(0, &batch, 1, &wide).unwrap());

        // `pos >= 2000` keeps the row although the NULL stand-in evaluates to NULL.
        let filter = compile(&[col("pos").gt_eq(lit(2000u32))], &[]).unwrap();
        let stage = &filter.stages()[0];
        let batch = RecordBatch::try_new(
            Arc::clone(&stage.schema),
            vec![Arc::new(UInt32Array::from(vec![Some(7), None]))],
        )
        .unwrap();
        assert_eq!(
            filter.keep(0, &batch).unwrap(),
            BooleanArray::from(vec![false, false])
        );
        assert!(filter.keep_wide(0, &batch, 1, &wide).unwrap());
        // A row whose value fits is decided the same way through the wide form.
        assert!(!filter.keep_wide(0, &batch, 0, &[]).unwrap());
    }
}
