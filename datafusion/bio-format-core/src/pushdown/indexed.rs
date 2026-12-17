//! `IndexedScan`: the one planner of region queries on TBI and CSI indexes.
//!
//! It owns every rule an indexed reader needs: loading the index by its file suffix,
//! deriving regions from the pushed filters, dropping chromosomes the index does not
//! list, clamping bounds to what the index accepts without losing its last base,
//! dropping empty ranges, splitting regions across partitions without leaving the bounds
//! of the query, deciding which sub-region owns a record, and reporting which filters
//! the regions already answer. Positions stay `u64` throughout.

use crate::genomic_filter::{GenomicRegion, extract_genomic_regions};
use crate::partition_balancer::{RegionSizeEstimate, balance_partitions};
use datafusion::logical_expr::Expr;
use datafusion::logical_expr::expr_rewriter::unnormalize_col;
use datafusion::logical_expr::utils::split_conjunction;
use noodles_core::Position;
use noodles_core::region::Interval;
use noodles_csi::BinningIndex;
use noodles_csi::binning_index::index::reference_sequence::bin::Chunk;
use std::collections::HashMap;
use std::io;

/// Records of one reference sequence whose start lies in a range.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueryRegion {
    /// Reference sequence name.
    pub chrom: String,
    /// Smallest record start, 1-based inclusive (`None`: from the first base).
    pub start: Option<u64>,
    /// Largest record start, 1-based inclusive (`None`: to the last base).
    pub end: Option<u64>,
}

/// One index query of an indexed scan, and the records it emits.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScanRegion {
    /// Reference sequence name.
    pub chrom: String,
    /// Position of the reference sequence in the index.
    pub reference_id: usize,
    /// The 1-based inclusive range the index is asked for. It is clamped to what the
    /// index accepts and may be wider than the owned range.
    pub query: (Option<u64>, Option<u64>),
    /// The record starts this region emits, 1-based inclusive, in file coordinates. An
    /// index returns every record that overlaps the query; a record is emitted by the
    /// one region that owns its start.
    pub owned: (u64, Option<u64>),
}

impl ScanRegion {
    /// Whether this region emits a record that starts at `start` (1-based, as the file
    /// gives it).
    #[inline]
    pub fn owns(&self, start: u64) -> bool {
        start >= self.owned.0 && self.owned.1.is_none_or(|end| start <= end)
    }
}

/// The plan of an indexed scan.
#[derive(Debug, Clone, Default)]
pub struct IndexedScanPlan {
    /// The regions of each partition, read in order. No list is empty; no partition at
    /// all means the scan returns no row.
    pub partitions: Vec<Vec<ScanRegion>>,
    /// The filters (by position) the regions and the ownership check guarantee, so the
    /// scan does not evaluate them again.
    pub answered: Vec<usize>,
}

enum Index {
    Tabix(noodles_tabix::Index),
    Csi(noodles_csi::Index),
}

/// A loaded TBI or CSI index and the planner of scans through it.
///
/// BAI shares the binning layout of tabix and CRAI needs its own adapter; both can
/// produce [`ScanRegion`]s and are added with the formats that use them.
pub struct IndexedScan {
    index: Index,
    contigs: Vec<String>,
    contig_ids: HashMap<String, usize>,
    max_position: u64,
}

impl std::fmt::Debug for IndexedScan {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("IndexedScan")
            .field("contigs", &self.contigs.len())
            .field("max_position", &self.max_position)
            .finish()
    }
}

impl IndexedScan {
    /// Loads an index: a `.csi` file as CSI, anything else as tabix.
    ///
    /// An index without reference sequence names (a CSI may omit them) cannot resolve a
    /// chromosome, so it is reported as unusable and the caller reads sequentially. So
    /// is an index with a name that is not UTF-8: a filter cannot name that chromosome,
    /// and a lossy copy of the name would not match the bytes of its records.
    pub fn open(index_path: &str) -> io::Result<Self> {
        let index = if index_path.ends_with(".csi") {
            Index::Csi(noodles_csi::fs::read(index_path)?)
        } else {
            Index::Tabix(noodles_tabix::fs::read(index_path)?)
        };
        let (header, min_shift, depth) = match &index {
            Index::Tabix(index) => (index.header(), index.min_shift(), index.depth()),
            Index::Csi(index) => (index.header(), index.min_shift(), index.depth()),
        };
        let mut contigs: Vec<String> = Vec::new();
        if let Some(header) = header {
            for name in header.reference_sequence_names() {
                let bytes: &[u8] = name.as_ref();
                match std::str::from_utf8(bytes) {
                    Ok(name) => contigs.push(name.to_string()),
                    Err(_) => {
                        return Err(io::Error::new(
                            io::ErrorKind::InvalidData,
                            "index has a reference sequence name that is not UTF-8",
                        ));
                    }
                }
            }
        }
        if contigs.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "index has no reference sequence names",
            ));
        }
        let max_position = (1u64 << (u32::from(min_shift) + 3 * u32::from(depth))) - 1;
        Ok(Self {
            index,
            contig_ids: contigs
                .iter()
                .enumerate()
                .map(|(id, name)| (name.clone(), id))
                .collect(),
            contigs,
            max_position,
        })
    }

    /// The reference sequence names of the index, in index order.
    pub fn contig_names(&self) -> &[String] {
        &self.contigs
    }

    /// The largest position the index accepts as a query bound.
    pub fn max_position(&self) -> u64 {
        self.max_position
    }

    /// Plans a scan under the pushed `filters`.
    ///
    /// With a `chrom` equality or `IN` list the scan reads those chromosomes, narrowed
    /// by the bounds on `start` and the upper bounds on `end`; otherwise it reads every
    /// chromosome of the index. `zero_based` says how the table exposes `start`. The
    /// regions are balanced over at most `target_partitions` partitions.
    pub fn plan(
        &self,
        filters: &[Expr],
        zero_based: bool,
        target_partitions: usize,
    ) -> IndexedScanPlan {
        let filters: Vec<Expr> = filters
            .iter()
            .map(|filter| unnormalize_col(filter.clone()))
            .collect();
        let analysis = extract_genomic_regions(&filters, zero_based);
        if analysis.unsatisfiable {
            return IndexedScanPlan::default();
        }
        let from_filters = !analysis.regions.is_empty();
        let queries: Vec<QueryRegion> = if from_filters {
            analysis
                .regions
                .into_iter()
                .map(|region| QueryRegion {
                    chrom: region.chrom,
                    start: region.start,
                    end: region.end,
                })
                .collect()
        } else {
            self.contigs
                .iter()
                .map(|chrom| QueryRegion {
                    chrom: chrom.clone(),
                    start: None,
                    end: None,
                })
                .collect()
        };
        IndexedScanPlan {
            partitions: self.plan_regions(queries, target_partitions),
            answered: if from_filters {
                answered_filters(&filters, zero_based)
            } else {
                Vec::new()
            },
        }
    }

    /// Balances the given query regions over at most `target_partitions` partitions.
    ///
    /// A chromosome the index does not list and a range that can hold no record yield no
    /// region. Overlapping ranges of one chromosome are merged, so no record is emitted
    /// twice. A region may be split into sub-regions; each stays inside the query range
    /// it was cut from, also when one chromosome has several ranges.
    pub fn plan_regions(
        &self,
        queries: Vec<QueryRegion>,
        target_partitions: usize,
    ) -> Vec<Vec<ScanRegion>> {
        let queries = self.normalize(queries);
        if queries.is_empty() {
            return Vec::new();
        }
        // The balancer splits a chromosome over its whole length and identifies a
        // region by its name only. Each query is passed under its position as the name,
        // so that every sub-region can be narrowed back to the query it came from.
        let keyed: Vec<GenomicRegion> = queries
            .iter()
            .enumerate()
            .map(|(key, query)| GenomicRegion {
                chrom: key.to_string(),
                start: query.start,
                end: query.end,
                unmapped_tail: false,
            })
            .collect();
        let estimates = match &self.index {
            Index::Tabix(index) => estimate_sizes(index, &queries, keyed, &self.contig_ids),
            Index::Csi(index) => estimate_sizes(index, &queries, keyed, &self.contig_ids),
        };
        balance_partitions(estimates, target_partitions)
            .into_iter()
            .map(|assignment| {
                assignment
                    .regions
                    .into_iter()
                    .filter_map(|sub_region| {
                        let query = &queries[sub_region.chrom.parse::<usize>().ok()?];
                        self.scan_region(query, sub_region.start, sub_region.end)
                    })
                    .collect::<Vec<_>>()
            })
            .filter(|regions| !regions.is_empty())
            .collect()
    }

    /// Drops what the index cannot hold and merges overlapping ranges of a chromosome.
    fn normalize(&self, queries: Vec<QueryRegion>) -> Vec<QueryRegion> {
        type Ranges = Vec<(u64, Option<u64>)>;
        let mut by_chrom: Vec<(String, Ranges)> = Vec::new();
        // Position in `by_chrom` of each reference sequence seen, so that an unfiltered
        // scan of an assembly with many contigs groups its queries in linear time.
        let mut group_of: HashMap<usize, usize> = HashMap::new();
        for query in queries {
            let Some(&contig) = self.contig_ids.get(&query.chrom) else {
                continue; // unknown chromosome: zero rows, not an error
            };
            let range = (query.start.unwrap_or(0), query.end);
            if range.1.is_some_and(|end| end < range.0.max(1)) {
                continue; // no position satisfies the range
            }
            match group_of.get(&contig) {
                Some(&group) => by_chrom[group].1.push(range),
                None => {
                    group_of.insert(contig, by_chrom.len());
                    by_chrom.push((query.chrom, vec![range]));
                }
            }
        }
        let mut normalized = Vec::new();
        for (chrom, mut ranges) in by_chrom {
            ranges.sort_by_key(|&(start, end)| (start, end.unwrap_or(u64::MAX)));
            let mut merged: Ranges = Vec::new();
            for (start, end) in ranges {
                match merged.last_mut() {
                    // Overlapping or adjacent: one range.
                    Some((_, last_end))
                        if last_end.is_none_or(|last_end| start <= last_end.saturating_add(1)) =>
                    {
                        *last_end = match (*last_end, end) {
                            (Some(a), Some(b)) => Some(a.max(b)),
                            _ => None,
                        };
                    }
                    _ => merged.push((start, end)),
                }
            }
            normalized.extend(merged.into_iter().map(|(start, end)| QueryRegion {
                chrom: chrom.clone(),
                start: (start > 0).then_some(start),
                end,
            }));
        }
        normalized
    }

    /// The scan region of a sub-region `[start, end]` cut from `query`, or `None` when
    /// nothing of it lies inside the query or the index.
    fn scan_region(
        &self,
        query: &QueryRegion,
        start: Option<u64>,
        end: Option<u64>,
    ) -> Option<ScanRegion> {
        // Narrow the sub-region to the query range it was cut from. The balancer starts
        // the first sub-region of a chromosome at base 1; without a lower bound in the
        // query it owns everything before its end.
        let start = match (start, query.start) {
            (Some(a), Some(b)) => Some(a.max(b)),
            (Some(1), None) => None,
            (a, b) => a.or(b),
        };
        let end = match (end, query.end) {
            (Some(a), Some(b)) => Some(a.min(b)),
            (a, b) => a.or(b),
        };
        if let (Some(start), Some(end)) = (start, end)
            && start > end
        {
            return None;
        }
        // The index query may cover more than the owned range (a bound the index cannot
        // address is widened or dropped); ownership keeps the original bounds.
        let clamped = GenomicRegion {
            chrom: query.chrom.clone(),
            start,
            end,
            unmapped_tail: false,
        }
        .clamp_to_index(self.max_position)?;
        Some(ScanRegion {
            reference_id: *self.contig_ids.get(&query.chrom)?,
            chrom: clamped.chrom,
            query: (clamped.start, clamped.end),
            owned: (start.unwrap_or(0), end),
        })
    }

    /// The chunks of the file that hold the records overlapping a region's query.
    pub fn chunks(&self, region: &ScanRegion) -> io::Result<Vec<Chunk>> {
        let position = |value: u64| {
            usize::try_from(value)
                .ok()
                .and_then(|value| Position::try_from(value).ok())
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        format!("invalid position {value} in region for '{}'", region.chrom),
                    )
                })
        };
        let interval: Interval = match region.query {
            (Some(start), Some(end)) => (position(start)?..=position(end)?).into(),
            (Some(start), None) => (position(start)?..).into(),
            (None, Some(end)) => (..=position(end)?).into(),
            (None, None) => (..).into(),
        };
        match &self.index {
            Index::Tabix(index) => index.query(region.reference_id, interval),
            Index::Csi(index) => index.query(region.reference_id, interval),
        }
    }
}

/// The filters (by position) that the regions and the ownership check guarantee.
///
/// Every conjunct of an answered filter is one the region planner consumed completely,
/// and either reads only `start` (the scan checks the combined `start` bounds on the raw
/// position of every record) or is the only `chrom` equality or `IN` list of the query
/// (an index query returns records of the requested chromosomes only). A bound on `end`
/// narrows the query but is not implied by it: the index returns records that overlap a
/// region. It is never answered.
///
/// Nothing is answered without a chromosome filter: no region is queried then, the
/// file is read whole, and the scan has to evaluate the `start` bounds itself.
fn answered_filters(filters: &[Expr], zero_based: bool) -> Vec<usize> {
    let reads_only = |conjunct: &Expr, name: &str| {
        let columns = conjunct.column_refs();
        columns.len() == 1 && columns.iter().all(|column| column.name == name)
    };
    let chrom_conjuncts = filters
        .iter()
        .flat_map(split_conjunction)
        .filter(|conjunct| {
            conjunct
                .column_refs()
                .iter()
                .any(|column| column.name == "chrom")
        })
        .count();
    filters
        .iter()
        .enumerate()
        .filter(|(_, filter)| {
            split_conjunction(filter).into_iter().all(|conjunct| {
                let analysis = extract_genomic_regions(std::slice::from_ref(conjunct), zero_based);
                analysis.residual_filters.is_empty()
                    && !analysis.unsatisfiable
                    && (reads_only(conjunct, "start")
                        || (reads_only(conjunct, "chrom") && chrom_conjuncts == 1))
            })
        })
        .map(|(position, _)| position)
        .collect()
}

/// Size estimates for the balancer, from the bins of a binning index.
///
/// `keyed[i]` is `queries[i]` under the name the balancer sees.
fn estimate_sizes<I>(
    index: &noodles_csi::binning_index::Index<I>,
    queries: &[QueryRegion],
    keyed: Vec<GenomicRegion>,
    contig_ids: &HashMap<String, usize>,
) -> Vec<RegionSizeEstimate>
where
    I: noodles_csi::binning_index::index::reference_sequence::index::Index,
{
    let min_shift = index.min_shift();
    let depth = index.depth();
    let leaf_bin_first = ((1usize << (depth * 3)) - 1) / 7;
    let leaf_bin_last = leaf_bin_first + (1usize << (depth * 3)) - 1;
    let leaf_bin_span = 1u64 << min_shift;

    queries
        .iter()
        .zip(keyed)
        .map(|(query, region)| {
            let reference = contig_ids
                .get(&query.chrom)
                .and_then(|&id| index.reference_sequences().get(id));

            // Compressed bytes between the first and the last chunk of the chromosome.
            let estimated_bytes = reference
                .map(|reference| {
                    let mut min_offset = u64::MAX;
                    let mut max_offset = 0u64;
                    for bin in reference.bins().values() {
                        for chunk in bin.chunks() {
                            min_offset = min_offset.min(chunk.start().compressed());
                            max_offset = max_offset.max(chunk.end().compressed());
                        }
                    }
                    max_offset.saturating_sub(min_offset)
                })
                .unwrap_or(1);

            // Start positions of the non-empty leaf bins: splits follow the data.
            let mut nonempty_bin_positions: Vec<u64> = reference
                .map(|reference| {
                    reference
                        .bins()
                        .keys()
                        .copied()
                        .filter(|bin| (leaf_bin_first..=leaf_bin_last).contains(bin))
                        .map(|bin| ((bin - leaf_bin_first) as u64) * leaf_bin_span + 1)
                        .collect()
                })
                .unwrap_or_default();
            nonempty_bin_positions.sort_unstable();

            // The index carries no contig lengths: infer one from the last leaf bin, or
            // from the end of any bin when only higher levels are populated.
            let contig_length = nonempty_bin_positions
                .last()
                .map(|&position| position + leaf_bin_span - 1)
                .or_else(|| {
                    reference.and_then(|reference| {
                        reference
                            .bins()
                            .keys()
                            .copied()
                            .filter_map(|bin| bin_end_position(bin, min_shift, depth))
                            .max()
                    })
                });

            RegionSizeEstimate {
                region,
                estimated_bytes,
                contig_length,
                unmapped_count: 0,
                nonempty_bin_positions,
                leaf_bin_span,
            }
        })
        .collect()
}

/// The last position a bin covers.
fn bin_end_position(bin: usize, min_shift: u8, depth: u8) -> Option<u64> {
    (0..=depth).find_map(|level| {
        let level_bin_count = 1usize << (level * 3);
        let level_first_bin = (level_bin_count - 1) / 7;
        let level_end_bin = level_first_bin + level_bin_count;
        (level_first_bin..level_end_bin).contains(&bin).then(|| {
            let bins_from_start = (bin - level_first_bin + 1) as u64;
            let bin_span = 1u64 << (min_shift + (depth - level) * 3);
            bins_from_start * bin_span
        })
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use datafusion::logical_expr::{col, lit};

    const GFF: &str = "../bio-format-gff/tests";

    fn open(name: &str) -> IndexedScan {
        IndexedScan::open(&format!("{GFF}/{name}")).unwrap()
    }

    fn regions(plan: &[Vec<ScanRegion>]) -> Vec<&ScanRegion> {
        plan.iter().flatten().collect()
    }

    #[test]
    fn loads_tbi_and_csi_by_suffix_and_rejects_an_index_without_names() {
        let tbi = open("multi_chrom.gff3.gz.tbi");
        assert_eq!(tbi.max_position(), (1 << 29) - 1);
        assert!(tbi.contig_names().len() > 1);
        let csi = open("fixtures/multi_chrom_csi.gff3.gz.csi");
        assert!(csi.contig_names().len() > 1);
        let error =
            IndexedScan::open("../bio-format-gtf/tests/multi_chrom_no_dictionary.gtf.gz.csi")
                .unwrap_err();
        assert!(error.to_string().contains("no reference sequence names"));
    }

    #[test]
    fn a_full_scan_reads_every_chromosome_and_answers_nothing() {
        let index = open("multi_chrom.gff3.gz.tbi");
        for filters in [
            vec![],
            vec![col("start").gt(lit(5u32))],
            vec![col("type").eq(lit("gene"))],
        ] {
            let plan = index.plan(&filters, false, 1);
            assert_eq!(plan.partitions.len(), 1);
            assert_eq!(plan.partitions[0].len(), index.contig_names().len());
            assert!(plan.answered.is_empty());
            assert!(
                regions(&plan.partitions)
                    .iter()
                    .all(|region| region.owned == (0, None))
            );
        }
        let several = index.plan(&[], false, 64);
        assert!(several.partitions.len() > 1);
        assert!(several.partitions.iter().all(|regions| !regions.is_empty()));
    }

    #[test]
    fn unknown_chromosomes_and_empty_ranges_yield_no_rows() {
        let index = open("multi_chrom.gff3.gz.tbi");
        let chrom = index.contig_names()[0].clone();
        let on = |filter: Expr| col("chrom").eq(lit(chrom.clone())).and(filter);
        for filters in [
            vec![col("chrom").eq(lit("__absent__"))],
            vec![on(col("start")
                .gt(lit(10u32))
                .and(col("start").lt(lit(5u32))))],
            vec![on(col("end").lt(lit(1u32)))],
            vec![on(col("start").lt_eq(lit(0u32)))],
            vec![on(col("start").gt_eq(lit(5_000_000_000u64)))],
        ] {
            assert!(
                index.plan(&filters, false, 4).partitions.is_empty(),
                "{filters:?}"
            );
        }
        // One of two chromosomes is unknown: the other is still read.
        let plan = index.plan(
            &[col("chrom").in_list(vec![lit(chrom.clone()), lit("__absent__")], false)],
            false,
            4,
        );
        assert_eq!(regions(&plan.partitions).len(), 1);
    }

    #[test]
    fn bounds_are_clamped_without_losing_the_last_base() {
        // 2^29 is one past the largest bound a tabix query accepts, yet a file holds it.
        let index = open("fixtures/last_base.gff3.gz.tbi");
        let chrom = index.contig_names()[0].clone();
        let last = 1u64 << 29;
        let plan = index.plan(
            &[col("chrom")
                .eq(lit(chrom.clone()))
                .and(col("start").gt_eq(lit(last as u32)))],
            false,
            1,
        );
        let region = regions(&plan.partitions)[0].clone();
        assert_eq!(region.owned, (last, None), "ownership keeps the real bound");
        assert!(
            region.query.0.is_none_or(|start| start < last),
            "the query is addressable"
        );
        assert!(region.owns(last) && !region.owns(last - 1));
        assert!(index.chunks(&region).is_ok());
        // An upper bound past the index is dropped from the query, not from ownership.
        let plan = index.plan(
            &[col("chrom")
                .eq(lit(chrom))
                .and(col("start").lt_eq(lit(last as u32 + 5)))],
            false,
            1,
        );
        let region = regions(&plan.partitions)[0];
        assert_eq!(region.owned, (0, Some(last + 5)));
        assert!(index.chunks(region).is_ok());
    }

    #[test]
    fn a_split_region_keeps_the_query_bounds_and_owns_each_start_once() {
        let index = open("fixtures/single_contig_csi.gff3.gz.csi");
        let chrom = index.contig_names()[0].clone();
        let full = index.plan(&[col("chrom").eq(lit(chrom.clone()))], true, 4);
        assert_eq!(full.partitions.len(), 4);
        let full = regions(&full.partitions);
        // Consecutive sub-regions: every start is owned exactly once.
        assert_eq!(full[0].owned.0, 0);
        assert_eq!(full[full.len() - 1].owned.1, None);
        for pair in full.windows(2) {
            assert_eq!(pair[0].owned.1.unwrap() + 1, pair[1].owned.0);
        }
        let middle = full[1].owned.0;

        // A one-sided range is split over the chromosome and narrowed back.
        let plan = index.plan(
            &[
                col("chrom").eq(lit(chrom.clone())),
                col("start").gt_eq(lit(middle as u32)),
            ],
            false,
            4,
        );
        for region in regions(&plan.partitions) {
            assert!(region.owned.0 >= middle, "{region:?}");
        }
        assert!(
            regions(&plan.partitions)
                .iter()
                .any(|region| region.owned.1.is_none())
        );
    }

    #[test]
    fn several_ranges_of_one_chromosome_are_each_narrowed_when_split() {
        let index = open("fixtures/single_contig_csi.gff3.gz.csi");
        let chrom = index.contig_names()[0].clone();
        let query = |start, end| QueryRegion {
            chrom: chrom.clone(),
            start,
            end,
        };
        let ranges = [(Some(1_000u64), Some(200_000u64)), (Some(400_000), None)];
        for target_partitions in [1, 2, 4, 16] {
            let plan = index.plan_regions(
                ranges
                    .iter()
                    .map(|&(start, end)| query(start, end))
                    .collect(),
                target_partitions,
            );
            assert!(!plan.is_empty() && plan.len() <= target_partitions);
            let regions = regions(&plan);
            for region in &regions {
                let inside = ranges.iter().any(|&(start, end)| {
                    region.owned.0 >= start.unwrap()
                        && match (region.owned.1, end) {
                            (Some(owned), Some(end)) => owned <= end,
                            (None, Some(_)) => false,
                            _ => true,
                        }
                });
                assert!(
                    inside,
                    "{region:?} leaves the query at {target_partitions} partitions"
                );
            }
            // Every queried start is owned once, and nothing between the ranges is.
            for start in [
                1_000u64,
                1_001,
                150_000,
                200_000,
                400_000,
                400_001,
                900_000_000,
            ] {
                let owners = regions.iter().filter(|region| region.owns(start)).count();
                assert_eq!(owners, 1, "start {start} at {target_partitions} partitions");
            }
            for start in [1u64, 999, 200_001, 399_999] {
                assert!(
                    !regions.iter().any(|region| region.owns(start)),
                    "start {start}"
                );
            }
        }
        // Overlapping and adjacent ranges are merged: no start is owned twice.
        let plan = index.plan_regions(
            vec![
                query(Some(10), Some(500)),
                query(Some(300), Some(900)),
                query(Some(901), None),
            ],
            1,
        );
        assert_eq!(regions(&plan).len(), 1);
        assert_eq!(regions(&plan)[0].owned, (10, None));
    }

    #[test]
    fn only_chromosome_and_start_filters_are_answered() {
        let index = open("multi_chrom.gff3.gz.tbi");
        let chrom = index.contig_names()[0].clone();
        let chrom_eq = || col("chrom").eq(lit(chrom.clone()));
        let answered = |filters: &[Expr]| index.plan(filters, true, 2).answered;

        assert_eq!(answered(&[chrom_eq()]), vec![0]);
        assert_eq!(
            answered(&[
                chrom_eq(),
                col("start").gt_eq(lit(10u32)),
                col("start").lt(lit(900u32))
            ]),
            vec![0, 1, 2]
        );
        assert_eq!(
            answered(&[chrom_eq().and(col("start").between(lit(1u32), lit(9u32)))]),
            vec![0]
        );
        assert_eq!(
            answered(&[col("chrom").in_list(vec![lit(chrom.clone()), lit("x")], false)]),
            vec![0]
        );
        // An upper bound on `end` narrows the query but is never answered by it.
        assert_eq!(
            answered(&[chrom_eq(), col("end").lt_eq(lit(900u32))]),
            vec![0]
        );
        assert_eq!(
            answered(&[chrom_eq().and(col("end").lt_eq(lit(900u32)))]),
            Vec::<usize>::new()
        );
        // Anything else, and a second chromosome predicate, is evaluated by the scan.
        assert_eq!(
            answered(&[chrom_eq(), col("type").eq(lit("gene"))]),
            vec![0]
        );
        assert_eq!(
            answered(&[chrom_eq(), col("start").not_eq(lit(5u32))]),
            vec![0]
        );
        assert_eq!(
            answered(&[chrom_eq(), col("chrom").not_eq(lit("x"))]),
            Vec::<usize>::new()
        );
        assert_eq!(
            answered(&[chrom_eq(), col("end").gt_eq(lit(5u32))]),
            vec![0]
        );
        // Without a chromosome nothing selects a region, so nothing is answered.
        assert_eq!(
            answered(&[col("start").gt_eq(lit(10u32))]),
            Vec::<usize>::new()
        );
    }
}
