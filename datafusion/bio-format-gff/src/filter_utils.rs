use crate::storage::GffRecordTrait;
use datafusion::arrow::datatypes::Schema;
use datafusion::common::ScalarValue;
use datafusion::logical_expr::{Between, Expr, Operator, expr::InList};
use datafusion_bio_format_core::record_filter::can_push_down_record_filter;
use std::sync::Arc;

/// Check if a filter expression can be pushed down for GFF records.
///
/// Delegates to the shared `can_push_down_record_filter()` for standard schema fields
/// (chrom, start, end, type, source, score, strand, phase), and additionally supports
/// GFF-specific attribute column filtering.
pub fn can_push_down_filter(expr: &Expr, schema: &Arc<Schema>) -> bool {
    // First try the shared record filter logic (handles standard schema fields)
    if can_push_down_record_filter(expr, schema) {
        return true;
    }

    // GFF-specific: check attribute columns not in the standard schema
    // Attribute columns (index >= 8) are dynamically added and always Utf8/nullable
    match expr {
        Expr::BinaryExpr(binary_expr) if matches!(binary_expr.op, Operator::And) => {
            can_push_down_filter(&binary_expr.left, schema)
                && can_push_down_filter(&binary_expr.right, schema)
        }
        Expr::BinaryExpr(binary_expr) => can_push_down_gff_attribute_expr(binary_expr),
        Expr::InList(in_list_expr) => can_push_down_gff_attribute_in_list(in_list_expr),
        _ => false,
    }
}

/// Check if a binary expression references a GFF attribute column (not a standard field).
fn can_push_down_gff_attribute_expr(binary_expr: &datafusion::logical_expr::BinaryExpr) -> bool {
    if let Expr::Column(column) = &*binary_expr.left {
        let field_name = &column.name;
        // Standard GFF fields are handled by can_push_down_record_filter
        // This handles attribute columns (any column not in the 8 standard fields)
        let is_standard = matches!(
            field_name.as_str(),
            "chrom" | "start" | "end" | "type" | "source" | "score" | "strand" | "phase"
        );
        if !is_standard && matches!(&*binary_expr.right, Expr::Literal(_, _)) {
            return matches!(binary_expr.op, Operator::Eq | Operator::NotEq);
        }
    }
    false
}

/// Check if an IN LIST expression references a GFF attribute column.
fn can_push_down_gff_attribute_in_list(in_list_expr: &InList) -> bool {
    if let Expr::Column(column) = &*in_list_expr.expr {
        let field_name = &column.name;
        let is_standard = matches!(
            field_name.as_str(),
            "chrom" | "start" | "end" | "type" | "source" | "score" | "strand" | "phase"
        );
        if !is_standard {
            return in_list_expr
                .list
                .iter()
                .all(|expr| matches!(expr, Expr::Literal(_, _)));
        }
    }
    false
}

/// Convert a 1-based GFF start to the coordinate system exposed to the query.
pub(crate) fn start_in_output_coordinates(start: u32, zero_based: bool) -> u32 {
    start.saturating_sub(u32::from(zero_based))
}

/// Evaluates filter expressions against a GFF record in the output coordinate system.
/// Returns true if the record passes all filters, false otherwise.
pub fn evaluate_filters_against_record<T: GffRecordTrait>(
    record: &T,
    filters: &[Expr],
    attributes_str: &str,
    coordinate_system_zero_based: bool,
) -> bool {
    if filters.is_empty() {
        return true;
    }

    filters.iter().all(|filter| {
        evaluate_single_filter(record, filter, attributes_str, coordinate_system_zero_based)
    })
}

fn evaluate_single_filter<T: GffRecordTrait>(
    record: &T,
    filter: &Expr,
    attributes_str: &str,
    coordinate_system_zero_based: bool,
) -> bool {
    match filter {
        // AND expressions
        Expr::BinaryExpr(binary_expr) if matches!(binary_expr.op, Operator::And) => {
            evaluate_single_filter(
                record,
                &binary_expr.left,
                attributes_str,
                coordinate_system_zero_based,
            ) && evaluate_single_filter(
                record,
                &binary_expr.right,
                attributes_str,
                coordinate_system_zero_based,
            )
        }
        // Other binary expressions: column op literal
        Expr::BinaryExpr(binary_expr) => evaluate_binary_filter(
            record,
            binary_expr,
            attributes_str,
            coordinate_system_zero_based,
        ),
        Expr::Between(between_expr) => {
            evaluate_between_filter(record, between_expr, coordinate_system_zero_based)
        }
        Expr::InList(in_list_expr) => evaluate_in_list_filter(
            record,
            in_list_expr,
            attributes_str,
            coordinate_system_zero_based,
        ),
        _ => true, // Unsupported expressions are treated as pass-through
    }
}

fn evaluate_binary_filter<T: GffRecordTrait>(
    record: &T,
    binary_expr: &datafusion::logical_expr::BinaryExpr,
    attributes_str: &str,
    coordinate_system_zero_based: bool,
) -> bool {
    if let Expr::Column(column) = &*binary_expr.left
        && let Expr::Literal(literal, _) = &*binary_expr.right
    {
        let field_name = &column.name;

        return match field_name.as_str() {
            "chrom" => {
                let record_value = record.reference_sequence_name();
                evaluate_string_comparison(&record_value, literal, &binary_expr.op)
            }
            "start" => {
                let record_value =
                    start_in_output_coordinates(record.start(), coordinate_system_zero_based);
                evaluate_numeric_comparison(record_value as f64, literal, &binary_expr.op)
            }
            "end" => {
                let record_value = record.end();
                evaluate_numeric_comparison(record_value as f64, literal, &binary_expr.op)
            }
            "type" => {
                let record_value = record.ty();
                evaluate_string_comparison(&record_value, literal, &binary_expr.op)
            }
            "source" => {
                let record_value = record.source();
                evaluate_string_comparison(&record_value, literal, &binary_expr.op)
            }
            "score" => {
                // NaN and signed zero compare differently under DataFusion's total order than
                // under plain float comparison, so leave those records to DataFusion.
                match record.score() {
                    Some(score) if score.is_nan() || score == 0.0 => true,
                    Some(score) => {
                        evaluate_numeric_comparison(score as f64, literal, &binary_expr.op)
                    }
                    None => false, // no score means it doesn't match numeric filters
                }
            }
            "strand" => {
                let record_value = record.strand();
                evaluate_string_comparison(&record_value, literal, &binary_expr.op)
            }
            "phase" => {
                if let Some(phase) = record.phase() {
                    evaluate_numeric_comparison(phase as f64, literal, &binary_expr.op)
                } else {
                    false // '.' is read as null, which matches no comparison
                }
            }
            _ => {
                // Attribute-based filter
                evaluate_attribute_filter(field_name, attributes_str, literal, &binary_expr.op)
            }
        };
    }
    true
}

fn evaluate_between_filter<T: GffRecordTrait>(
    record: &T,
    between_expr: &Between,
    coordinate_system_zero_based: bool,
) -> bool {
    if let Expr::Column(column) = &*between_expr.expr
        && let (Expr::Literal(low_literal, _), Expr::Literal(high_literal, _)) =
            (&*between_expr.low, &*between_expr.high)
    {
        let field_name = &column.name;
        let negated = between_expr.negated;

        return match field_name.as_str() {
            "start" => evaluate_between_comparison(
                start_in_output_coordinates(record.start(), coordinate_system_zero_based) as f64,
                low_literal,
                high_literal,
                negated,
            ),
            "end" => {
                evaluate_between_comparison(record.end() as f64, low_literal, high_literal, negated)
            }
            _ => true,
        };
    }
    true
}

fn evaluate_in_list_filter<T: GffRecordTrait>(
    record: &T,
    in_list_expr: &InList,
    attributes_str: &str,
    coordinate_system_zero_based: bool,
) -> bool {
    if let Expr::Column(column) = &*in_list_expr.expr {
        let field_name = &column.name;
        let values: Vec<String> = in_list_expr
            .list
            .iter()
            .filter_map(|e| match e {
                Expr::Literal(ScalarValue::Utf8(Some(s)), _) => Some(s.clone()),
                Expr::Literal(ScalarValue::LargeUtf8(Some(s)), _) => Some(s.clone()),
                Expr::Literal(ScalarValue::UInt32(Some(v)), _) => Some(v.to_string()),
                Expr::Literal(ScalarValue::Int32(Some(v)), _) => Some(v.to_string()),
                Expr::Literal(ScalarValue::Int64(Some(v)), _) => Some(v.to_string()),
                Expr::Literal(ScalarValue::Float32(Some(v)), _) => Some(v.to_string()),
                Expr::Literal(ScalarValue::Float64(Some(v)), _) => Some(v.to_string()),
                _ => None,
            })
            .collect();

        let contains = match field_name.as_str() {
            "chrom" => values.contains(&record.reference_sequence_name()),
            "start" => values.contains(
                &start_in_output_coordinates(record.start(), coordinate_system_zero_based)
                    .to_string(),
            ),
            "end" => values.contains(&record.end().to_string()),
            "type" => values.contains(&record.ty()),
            "source" => values.contains(&record.source()),
            "score" => match record.score() {
                Some(score) if score.is_nan() || score == 0.0 => return true,
                Some(score) => values.contains(&score.to_string()),
                None => return false, // null matches neither IN nor NOT IN
            },
            "strand" => values.contains(&record.strand()),
            "phase" => match record.phase() {
                Some(phase) => values.contains(&phase.to_string()),
                None => return false, // null matches neither IN nor NOT IN
            },
            // Attribute fields
            other => extract_attribute_value(other, attributes_str)
                .map(|v| values.contains(&v))
                .unwrap_or(false),
        };

        return if in_list_expr.negated {
            !contains
        } else {
            contains
        };
    }
    true
}

fn evaluate_string_comparison(
    record_value: &str,
    literal: &ScalarValue,
    op: &datafusion::logical_expr::Operator,
) -> bool {
    let literal_value = match literal {
        ScalarValue::Utf8(Some(s)) => s.as_str(),
        ScalarValue::LargeUtf8(Some(s)) => s.as_str(),
        _ => return true,
    };

    match op {
        datafusion::logical_expr::Operator::Eq => record_value == literal_value,
        datafusion::logical_expr::Operator::NotEq => record_value != literal_value,
        _ => true,
    }
}

/// Returns true when a pushed comparison on `column` rejects the raw file value `value`.
///
/// For a coordinate that does not fit its UInt32 column: the record evaluator never sees
/// such a value, yet a record the pushed filters reject must be skipped instead of
/// failing the query. Only comparisons with an integer literal are understood; anything
/// else does not reject.
pub fn raw_coordinate_rejected(
    filters: &[datafusion::logical_expr::Expr],
    column: &str,
    value: u64,
) -> bool {
    use datafusion::common::ScalarValue;
    use datafusion::logical_expr::{Expr, Operator};

    fn rejects(filter: &Expr, column: &str, value: u64) -> bool {
        let Expr::BinaryExpr(binary) = filter else {
            return false;
        };
        if binary.op == Operator::And {
            return rejects(&binary.left, column, value) || rejects(&binary.right, column, value);
        }
        let (Expr::Column(name), Expr::Literal(literal, _)) =
            (binary.left.as_ref(), binary.right.as_ref())
        else {
            return false;
        };
        if name.name != column {
            return false;
        }
        let bound = match literal {
            ScalarValue::UInt32(Some(bound)) => u64::from(*bound),
            ScalarValue::UInt64(Some(bound)) => *bound,
            ScalarValue::Int32(Some(bound)) if *bound >= 0 => *bound as u64,
            ScalarValue::Int64(Some(bound)) if *bound >= 0 => *bound as u64,
            _ => return false,
        };
        match binary.op {
            Operator::Eq => value != bound,
            Operator::Lt => value >= bound,
            Operator::LtEq => value > bound,
            Operator::Gt => value <= bound,
            Operator::GtEq => value < bound,
            _ => false,
        }
    }

    filters.iter().any(|filter| rejects(filter, column, value))
}

fn evaluate_numeric_comparison(
    record_value: f64,
    literal: &ScalarValue,
    op: &datafusion::logical_expr::Operator,
) -> bool {
    let literal_value = match literal {
        ScalarValue::UInt32(Some(val)) => *val as f64,
        ScalarValue::Float32(Some(val)) => *val as f64,
        ScalarValue::Float64(Some(val)) => *val,
        ScalarValue::Int32(Some(val)) => *val as f64,
        ScalarValue::Int64(Some(val)) => *val as f64,
        _ => return true,
    };

    // A NaN float literal orders differently under DataFusion's total order than under
    // plain float comparison, so leave those predicates to DataFusion. A zero literal needs
    // no such care: NaN and zero scores never reach here, and every other score compares
    // the same with either sign of zero.
    if matches!(literal, ScalarValue::Float32(_) | ScalarValue::Float64(_))
        && literal_value.is_nan()
    {
        return true;
    }

    match op {
        datafusion::logical_expr::Operator::Eq => record_value == literal_value,
        datafusion::logical_expr::Operator::NotEq => record_value != literal_value,
        datafusion::logical_expr::Operator::Lt => record_value < literal_value,
        datafusion::logical_expr::Operator::LtEq => record_value <= literal_value,
        datafusion::logical_expr::Operator::Gt => record_value > literal_value,
        datafusion::logical_expr::Operator::GtEq => record_value >= literal_value,
        _ => true,
    }
}

fn evaluate_between_comparison(
    record_value: f64,
    low_literal: &ScalarValue,
    high_literal: &ScalarValue,
    negated: bool,
) -> bool {
    let low_value = match low_literal {
        ScalarValue::UInt32(Some(val)) => *val as f64,
        ScalarValue::Float32(Some(val)) => *val as f64,
        ScalarValue::Float64(Some(val)) => *val,
        ScalarValue::Int32(Some(val)) => *val as f64,
        ScalarValue::Int64(Some(val)) => *val as f64,
        _ => return true,
    };

    let high_value = match high_literal {
        ScalarValue::UInt32(Some(val)) => *val as f64,
        ScalarValue::Float32(Some(val)) => *val as f64,
        ScalarValue::Float64(Some(val)) => *val,
        ScalarValue::Int32(Some(val)) => *val as f64,
        ScalarValue::Int64(Some(val)) => *val as f64,
        _ => return true,
    };

    let between = record_value >= low_value && record_value <= high_value;
    if negated { !between } else { between }
}

fn evaluate_attribute_filter(
    field_name: &str,
    attributes_str: &str,
    literal: &ScalarValue,
    op: &datafusion::logical_expr::Operator,
) -> bool {
    if let Some(attr_value) = extract_attribute_value(field_name, attributes_str) {
        return evaluate_string_comparison(&attr_value, literal, op);
    }
    false
}

fn extract_attribute_value(field_name: &str, attributes_str: &str) -> Option<String> {
    if attributes_str.is_empty() || attributes_str == "." {
        return None;
    }

    // A repeated key is emitted with its last value, so the filter reads the last one too.
    for pair in attributes_str.rsplit(';') {
        if pair.is_empty() {
            continue;
        }
        if let Some(eq_pos) = pair.find('=') {
            let key = &pair[..eq_pos];
            if key == field_name {
                let value = &pair[eq_pos + 1..];
                return Some(crate::storage::decode_attribute_value(value));
            }
        }
    }
    None
}
