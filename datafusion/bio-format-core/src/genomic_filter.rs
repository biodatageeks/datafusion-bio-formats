//! Genomic filter extraction from DataFusion SQL expressions.
//!
//! Parses SQL `WHERE` clauses to extract genomic region constraints (chromosome, start, end)
//! that can be used for index-based random access in BAM/CRAM/VCF files.

use datafusion::common::ScalarValue;
use datafusion::logical_expr::{Expr, Operator};

/// A genomic region extracted from SQL filters, in noodles-compatible 1-based coordinates.
#[derive(Debug, Clone)]
pub struct GenomicRegion {
    /// Chromosome/reference sequence name
    pub chrom: String,
    /// 1-based inclusive start position (None = from beginning of chromosome)
    pub start: Option<u64>,
    /// 1-based inclusive end position (None = to end of chromosome)
    pub end: Option<u64>,
    /// If true, this region represents only the unmapped reads for this chromosome
    /// (reads with a reference_sequence_id but no alignment position).
    /// These reads are not covered by BAI bin queries and must be read via direct seek.
    pub unmapped_tail: bool,
}

impl GenomicRegion {
    /// Turns the region into one an index query accepts, or `None` when it holds no record.
    ///
    /// `max_position` is the largest bound the index accepts in a query. The result covers
    /// every record of the original region and may cover more: a lower bound of 0 is read
    /// as 1, an upper bound at or past `max_position` is dropped, and a lower bound one
    /// past `max_position` (the last base of the last bin, which a file can still hold) is
    /// moved back onto it. Callers keep the original bounds for filtering and for deciding
    /// which sub-region owns a record.
    pub fn clamp_to_index(&self, max_position: u64) -> Option<GenomicRegion> {
        let start = self.start.map(|start| start.max(1));
        if self.end == Some(0) || start.is_some_and(|start| start > max_position.saturating_add(1))
        {
            return None;
        }
        if let (Some(start), Some(end)) = (start, self.end)
            && start > end
        {
            return None;
        }
        let start = start.map(|start| start.min(max_position));
        let end = self.end.filter(|&end| end < max_position);
        Some(GenomicRegion {
            chrom: self.chrom.clone(),
            start,
            end,
            unmapped_tail: self.unmapped_tail,
        })
    }
}

/// Result of analyzing DataFusion filter expressions for genomic region information.
#[derive(Debug, Clone)]
pub struct GenomicFilterAnalysis {
    /// Regions that can be queried via index (e.g., BAI, CRAI, TBI)
    pub regions: Vec<GenomicRegion>,
    /// True when genomic coordinate predicates are mutually contradictory.
    pub unsatisfiable: bool,
    /// Filters that are NOT genomic coordinate filters and should be applied post-read
    pub residual_filters: Vec<Expr>,
    /// All original filters — since index queries are inexact, DataFusion must re-evaluate
    pub all_filters: Vec<Expr>,
}

/// Analyze filter expressions and extract genomic regions for index queries.
///
/// Supports SQL patterns:
/// - `chrom = 'chr1'`
/// - `chrom = 'chr1' AND start = 1000`
/// - `chrom = 'chr1' AND start >= 1000 AND end <= 2000`
/// - `chrom = 'chr1' AND start >= 1000 AND start <= 2000`
/// - `chrom IN ('chr1', 'chr2')`
/// - `chrom = 'chr1' AND start BETWEEN 1000 AND 2000`
///
/// # Arguments
/// * `filters` - DataFusion filter expressions from `scan()`
/// * `coordinate_system_zero_based` - If true, input coordinates are 0-based half-open;
///   they will be converted to 1-based closed for noodles region queries
pub fn extract_genomic_regions(
    filters: &[Expr],
    coordinate_system_zero_based: bool,
) -> GenomicFilterAnalysis {
    let mut chroms: Vec<String> = Vec::new();
    let mut start_lower: Option<u64> = None;
    let mut end_upper: Option<u64> = None;
    let mut residual_filters: Vec<Expr> = Vec::new();

    for filter in filters {
        collect_genomic_constraints(
            filter,
            &mut chroms,
            &mut start_lower,
            &mut end_upper,
            &mut residual_filters,
            coordinate_system_zero_based,
        );
    }

    // Deduplicate chromosomes
    chroms.sort();
    chroms.dedup();

    let unsatisfiable = match (start_lower, end_upper) {
        (Some(start), Some(end)) => start > end,
        _ => false,
    };

    let regions = if chroms.is_empty() || unsatisfiable {
        Vec::new()
    } else {
        chroms
            .into_iter()
            .map(|chrom| GenomicRegion {
                chrom,
                start: start_lower,
                end: end_upper,
                unmapped_tail: false,
            })
            .collect()
    };

    GenomicFilterAnalysis {
        regions,
        unsatisfiable,
        residual_filters,
        all_filters: filters.to_vec(),
    }
}

/// Build regions for a full-scan when an index is available but no genomic filters are present.
/// Creates one region per reference sequence (chromosome) for parallel partitioning.
///
/// # Arguments
/// * `reference_names` - List of chromosome/contig names from the file header
pub fn build_full_scan_regions(reference_names: &[String]) -> Vec<GenomicRegion> {
    reference_names
        .iter()
        .map(|name| GenomicRegion {
            chrom: name.clone(),
            start: None,
            end: None,
            unmapped_tail: false,
        })
        .collect()
}

/// Check if a filter expression involves genomic coordinate columns (chrom, start, end).
pub fn is_genomic_coordinate_filter(expr: &Expr) -> bool {
    match expr {
        Expr::BinaryExpr(binary_expr) => {
            if matches!(binary_expr.op, Operator::And) {
                is_genomic_coordinate_filter(&binary_expr.left)
                    || is_genomic_coordinate_filter(&binary_expr.right)
            } else if let Expr::Column(col) = &*binary_expr.left {
                matches!(col.name.as_str(), "chrom" | "start" | "end")
            } else {
                false
            }
        }
        Expr::Between(between) => {
            if let Expr::Column(col) = &*between.expr {
                matches!(col.name.as_str(), "start" | "end")
            } else {
                false
            }
        }
        Expr::InList(in_list) => {
            if let Expr::Column(col) = &*in_list.expr {
                matches!(col.name.as_str(), "chrom")
            } else {
                false
            }
        }
        _ => false,
    }
}

/// Recursively collect genomic constraints from a filter expression tree.
fn collect_genomic_constraints(
    expr: &Expr,
    chroms: &mut Vec<String>,
    start_lower: &mut Option<u64>,
    end_upper: &mut Option<u64>,
    residual_filters: &mut Vec<Expr>,
    coordinate_system_zero_based: bool,
) {
    match expr {
        Expr::BinaryExpr(binary_expr) if matches!(binary_expr.op, Operator::And) => {
            // Recurse into AND
            collect_genomic_constraints(
                &binary_expr.left,
                chroms,
                start_lower,
                end_upper,
                residual_filters,
                coordinate_system_zero_based,
            );
            collect_genomic_constraints(
                &binary_expr.right,
                chroms,
                start_lower,
                end_upper,
                residual_filters,
                coordinate_system_zero_based,
            );
        }
        Expr::BinaryExpr(binary_expr) => {
            if let Expr::Column(col) = &*binary_expr.left {
                if let Expr::Literal(scalar, _) = &*binary_expr.right {
                    match col.name.as_str() {
                        "chrom" => {
                            if binary_expr.op == Operator::Eq
                                && let Some(s) = scalar_to_string(scalar)
                            {
                                chroms.push(s);
                                return;
                            }
                            // chrom with non-eq operators goes to residual
                            residual_filters.push(expr.clone());
                        }
                        "start" => {
                            if let Some(val) = scalar_to_u64(scalar) {
                                let val_1based = if coordinate_system_zero_based {
                                    val + 1
                                } else {
                                    val
                                };
                                match binary_expr.op {
                                    Operator::Eq => {
                                        *start_lower = Some(
                                            start_lower.map_or(val_1based, |v| v.max(val_1based)),
                                        );
                                        *end_upper = Some(
                                            end_upper.map_or(val_1based, |v| v.min(val_1based)),
                                        );
                                    }
                                    Operator::Gt => {
                                        *start_lower = Some(
                                            start_lower
                                                .map_or(val_1based + 1, |v| v.max(val_1based + 1)),
                                        );
                                    }
                                    Operator::GtEq => {
                                        *start_lower = Some(
                                            start_lower.map_or(val_1based, |v| v.max(val_1based)),
                                        );
                                    }
                                    Operator::Lt => {
                                        let upper = val_1based.saturating_sub(1);
                                        *end_upper =
                                            Some(end_upper.map_or(upper, |v| v.min(upper)));
                                    }
                                    Operator::LtEq => {
                                        *end_upper = Some(
                                            end_upper.map_or(val_1based, |v| v.min(val_1based)),
                                        );
                                    }
                                    _ => {
                                        residual_filters.push(expr.clone());
                                    }
                                }
                                return;
                            }
                            residual_filters.push(expr.clone());
                        }
                        "end" => {
                            if let Some(val) = scalar_to_u64(scalar) {
                                // End is always stored as 1-based inclusive (even in 0-based mode)
                                // because noodles alignment_end() returns 1-based inclusive
                                let val_1based = val;
                                match binary_expr.op {
                                    Operator::Eq => {
                                        *end_upper = Some(
                                            end_upper.map_or(val_1based, |v| v.min(val_1based)),
                                        );
                                    }
                                    Operator::Lt => {
                                        let upper = val_1based.saturating_sub(1);
                                        *end_upper =
                                            Some(end_upper.map_or(upper, |v| v.min(upper)));
                                    }
                                    Operator::LtEq => {
                                        *end_upper = Some(
                                            end_upper.map_or(val_1based, |v| v.min(val_1based)),
                                        );
                                    }
                                    _ => {
                                        residual_filters.push(expr.clone());
                                    }
                                }
                                return;
                            }
                            residual_filters.push(expr.clone());
                        }
                        _ => {
                            residual_filters.push(expr.clone());
                        }
                    }
                } else {
                    residual_filters.push(expr.clone());
                }
            } else {
                residual_filters.push(expr.clone());
            }
        }
        Expr::Between(between) => {
            if let Expr::Column(col) = &*between.expr
                && col.name == "start"
                && !between.negated
                && let (Expr::Literal(low, _), Expr::Literal(high, _)) =
                    (&*between.low, &*between.high)
                && let (Some(low_val), Some(high_val)) = (scalar_to_u64(low), scalar_to_u64(high))
            {
                let low_1based = if coordinate_system_zero_based {
                    low_val + 1
                } else {
                    low_val
                };
                let high_1based = if coordinate_system_zero_based {
                    high_val + 1
                } else {
                    high_val
                };
                *start_lower = Some(start_lower.map_or(low_1based, |v| v.max(low_1based)));
                *end_upper = Some(end_upper.map_or(high_1based, |v| v.min(high_1based)));
                return;
            }
            residual_filters.push(expr.clone());
        }
        Expr::InList(in_list) => {
            if let Expr::Column(col) = &*in_list.expr
                && col.name == "chrom"
                && !in_list.negated
            {
                let extracted_chroms = in_list
                    .list
                    .iter()
                    .map(|e| {
                        if let Expr::Literal(scalar, _) = e {
                            scalar_to_string(scalar)
                        } else {
                            None
                        }
                    })
                    .collect::<Option<Vec<_>>>();
                if let Some(mut extracted_chroms) = extracted_chroms
                    && !extracted_chroms.is_empty()
                {
                    chroms.append(&mut extracted_chroms);
                    return;
                }
            }
            residual_filters.push(expr.clone());
        }
        _ => {
            residual_filters.push(expr.clone());
        }
    }
}

/// Extract a string value from a ScalarValue.
fn scalar_to_string(scalar: &ScalarValue) -> Option<String> {
    match scalar {
        ScalarValue::Utf8(Some(s)) | ScalarValue::LargeUtf8(Some(s)) => Some(s.clone()),
        _ => None,
    }
}

/// Extract a u64 value from a numeric ScalarValue.
fn scalar_to_u64(scalar: &ScalarValue) -> Option<u64> {
    match scalar {
        ScalarValue::UInt32(Some(v)) => Some(*v as u64),
        ScalarValue::UInt64(Some(v)) => Some(*v),
        ScalarValue::Int32(Some(v)) if *v >= 0 => Some(*v as u64),
        ScalarValue::Int64(Some(v)) if *v >= 0 => Some(*v as u64),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::logical_expr::{Between, col, lit};

    #[test]
    fn clamp_to_index_keeps_addressable_bounds_and_rejects_empty_ones() {
        let region = |start, end| GenomicRegion {
            chrom: "chr1".to_string(),
            start,
            end,
            unmapped_tail: false,
        };
        let max = (1u64 << 29) - 1;
        let bounds = |start, end| {
            region(start, end)
                .clamp_to_index(max)
                .map(|clamped| (clamped.start, clamped.end))
        };

        assert_eq!(bounds(None, None), Some((None, None)));
        assert_eq!(bounds(Some(10), Some(20)), Some((Some(10), Some(20))));
        // `start >= 0` covers the whole chromosome.
        assert_eq!(bounds(Some(0), None), Some((Some(1), None)));
        // An upper bound the index cannot address is no bound at all.
        assert_eq!(bounds(Some(5), Some(max)), Some((Some(5), None)));
        assert_eq!(bounds(None, Some(4_000_000_000)), Some((None, None)));
        // No position satisfies these.
        assert_eq!(bounds(None, Some(0)), None);
        assert_eq!(bounds(Some(0), Some(0)), None);
        // The base after `max_position` is still in the last bin: query from the bin's
        // last accepted bound instead of skipping it.
        assert_eq!(bounds(Some(max + 1), None), Some((Some(max), None)));
        assert_eq!(
            bounds(Some(max + 1), Some(max + 1)),
            Some((Some(max), None))
        );
        assert_eq!(bounds(Some(max + 2), None), None);
        assert_eq!(bounds(Some(20), Some(10)), None);
    }

    #[test]
    fn test_extract_chrom_eq() {
        let filters = vec![col("chrom").eq(lit("chr1"))];
        let analysis = extract_genomic_regions(&filters, true);
        assert_eq!(analysis.regions.len(), 1);
        assert_eq!(analysis.regions[0].chrom, "chr1");
        assert!(analysis.regions[0].start.is_none());
        assert!(analysis.regions[0].end.is_none());
        assert!(analysis.residual_filters.is_empty());
    }

    #[test]
    fn test_extract_chrom_in_list() {
        let filters = vec![col("chrom").in_list(vec![lit("chr1"), lit("chr2")], false)];
        let analysis = extract_genomic_regions(&filters, true);
        assert_eq!(analysis.regions.len(), 2);
        assert_eq!(analysis.regions[0].chrom, "chr1");
        assert_eq!(analysis.regions[1].chrom, "chr2");
    }

    #[test]
    fn test_mixed_chrom_in_list_is_not_partially_extracted() {
        let filter = col("chrom").in_list(vec![lit("missing"), col("chrom")], false);
        let analysis = extract_genomic_regions(std::slice::from_ref(&filter), true);

        assert!(analysis.regions.is_empty());
        assert_eq!(analysis.residual_filters, vec![filter]);
    }

    #[test]
    fn test_extract_chrom_with_range_zero_based() {
        // chrom = 'chr1' AND start >= 999 AND end <= 2000
        // In 0-based mode, start 999 becomes 1000 in 1-based
        let filters = vec![
            col("chrom").eq(lit("chr1")),
            col("start").gt_eq(lit(999u32)),
            col("end").lt_eq(lit(2000u32)),
        ];
        let analysis = extract_genomic_regions(&filters, true);
        assert_eq!(analysis.regions.len(), 1);
        assert_eq!(analysis.regions[0].chrom, "chr1");
        assert_eq!(analysis.regions[0].start, Some(1000)); // 999 + 1
        assert_eq!(analysis.regions[0].end, Some(2000));
        assert!(analysis.residual_filters.is_empty());
    }

    #[test]
    fn test_extract_chrom_with_range_one_based() {
        let filters = vec![
            col("chrom").eq(lit("chr1")),
            col("start").gt_eq(lit(1000u32)),
            col("end").lt_eq(lit(2000u32)),
        ];
        let analysis = extract_genomic_regions(&filters, false);
        assert_eq!(analysis.regions.len(), 1);
        assert_eq!(analysis.regions[0].start, Some(1000));
        assert_eq!(analysis.regions[0].end, Some(2000));
    }

    #[test]
    fn test_extract_chrom_with_exact_start_bounds_region_zero_based() {
        let filters = vec![col("chrom").eq(lit("chr1")), col("start").eq(lit(999u32))];
        let analysis = extract_genomic_regions(&filters, true);
        assert_eq!(analysis.regions.len(), 1);
        assert_eq!(analysis.regions[0].chrom, "chr1");
        assert_eq!(analysis.regions[0].start, Some(1000));
        assert_eq!(analysis.regions[0].end, Some(1000));
        assert!(analysis.residual_filters.is_empty());
    }

    #[test]
    fn test_extract_chrom_with_exact_start_bounds_region_one_based() {
        let filters = vec![col("chrom").eq(lit("chr1")), col("start").eq(lit(1000u32))];
        let analysis = extract_genomic_regions(&filters, false);
        assert_eq!(analysis.regions.len(), 1);
        assert_eq!(analysis.regions[0].chrom, "chr1");
        assert_eq!(analysis.regions[0].start, Some(1000));
        assert_eq!(analysis.regions[0].end, Some(1000));
        assert!(analysis.residual_filters.is_empty());
    }

    #[test]
    fn test_extract_chrom_with_contradictory_start_bounds_skips_invalid_region() {
        let filters = vec![
            col("chrom").eq(lit("chr1")),
            col("start").eq(lit(1000u32)),
            col("start").gt(lit(1000u32)),
        ];
        let analysis = extract_genomic_regions(&filters, false);

        assert!(analysis.unsatisfiable);
        assert!(analysis.regions.is_empty());
        assert!(analysis.residual_filters.is_empty());
    }

    #[test]
    fn test_extract_chrom_with_start_upper_bound_one_based() {
        let filters = vec![
            col("chrom").eq(lit("chr1")),
            col("start").gt_eq(lit(1000u32)),
            col("start").lt_eq(lit(2000u32)),
        ];
        let analysis = extract_genomic_regions(&filters, false);
        assert_eq!(analysis.regions.len(), 1);
        assert_eq!(analysis.regions[0].chrom, "chr1");
        assert_eq!(analysis.regions[0].start, Some(1000));
        assert_eq!(analysis.regions[0].end, Some(2000));
        assert!(analysis.residual_filters.is_empty());
    }

    #[test]
    fn test_extract_chrom_with_start_upper_bound_zero_based() {
        let filters = vec![
            col("chrom").eq(lit("chr1")),
            col("start").gt_eq(lit(999u32)),
            col("start").lt_eq(lit(1999u32)),
        ];
        let analysis = extract_genomic_regions(&filters, true);
        assert_eq!(analysis.regions.len(), 1);
        assert_eq!(analysis.regions[0].chrom, "chr1");
        assert_eq!(analysis.regions[0].start, Some(1000));
        assert_eq!(analysis.regions[0].end, Some(2000));
        assert!(analysis.residual_filters.is_empty());
    }

    #[test]
    fn test_extract_chrom_with_start_exclusive_upper_bound_one_based() {
        let filters = vec![
            col("chrom").eq(lit("chr1")),
            col("start").gt_eq(lit(1000u32)),
            col("start").lt(lit(2000u32)),
        ];
        let analysis = extract_genomic_regions(&filters, false);
        assert_eq!(analysis.regions.len(), 1);
        assert_eq!(analysis.regions[0].chrom, "chr1");
        assert_eq!(analysis.regions[0].start, Some(1000));
        assert_eq!(analysis.regions[0].end, Some(1999));
        assert!(analysis.residual_filters.is_empty());
    }

    #[test]
    fn test_non_genomic_filter_becomes_residual() {
        let filters = vec![
            col("chrom").eq(lit("chr1")),
            col("mapping_quality").gt_eq(lit(30u32)),
        ];
        let analysis = extract_genomic_regions(&filters, true);
        assert_eq!(analysis.regions.len(), 1);
        assert_eq!(analysis.residual_filters.len(), 1);
    }

    #[test]
    fn test_no_genomic_filters() {
        let filters = vec![col("mapping_quality").gt_eq(lit(30u32))];
        let analysis = extract_genomic_regions(&filters, true);
        assert!(analysis.regions.is_empty());
        assert!(!analysis.unsatisfiable);
        assert_eq!(analysis.residual_filters.len(), 1);
    }

    #[test]
    fn test_build_full_scan_regions() {
        let names = vec!["chr1".to_string(), "chr2".to_string(), "chr3".to_string()];
        let regions = build_full_scan_regions(&names);
        assert_eq!(regions.len(), 3);
        assert_eq!(regions[0].chrom, "chr1");
        assert!(regions[0].start.is_none());
    }

    #[test]
    fn test_is_genomic_coordinate_filter() {
        assert!(is_genomic_coordinate_filter(&col("chrom").eq(lit("chr1"))));
        assert!(is_genomic_coordinate_filter(
            &col("start").gt_eq(lit(1000u32))
        ));
        assert!(!is_genomic_coordinate_filter(
            &col("mapping_quality").gt_eq(lit(30u32))
        ));
    }

    #[test]
    fn test_between_start() {
        let between_expr = Expr::Between(Between {
            expr: Box::new(col("start")),
            negated: false,
            low: Box::new(lit(999u32)),
            high: Box::new(lit(1999u32)),
        });
        let analysis = extract_genomic_regions(&[between_expr], true);
        // No chrom specified, so no regions
        assert!(analysis.regions.is_empty());
        // But the start/end constraints would be set if chrom were present
    }

    #[test]
    fn test_between_with_chrom() {
        let filters = vec![
            col("chrom").eq(lit("chr1")),
            Expr::Between(Between {
                expr: Box::new(col("start")),
                negated: false,
                low: Box::new(lit(999u32)),
                high: Box::new(lit(1999u32)),
            }),
        ];
        let analysis = extract_genomic_regions(&filters, true);
        assert_eq!(analysis.regions.len(), 1);
        assert_eq!(analysis.regions[0].chrom, "chr1");
        assert_eq!(analysis.regions[0].start, Some(1000)); // 999 + 1
        assert_eq!(analysis.regions[0].end, Some(2000)); // 1999 + 1
    }
}
