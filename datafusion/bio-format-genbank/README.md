# GenBank table provider

`GenBankTableProvider` reads nucleotide (`bp`) and protein (`aa`) LOCUS records into selectable records and features tables. Protein records report their length in residues and their molecule type as `protein`. A custom streaming parser assembles sequence, qualifiers and location parts on demand. Local and remote files can be plain text, gzip or BGZF. BGZF support uses the workspace noodles fork with libdeflate. Building requires Git access to the pinned workspace dependencies.

A location such as `10^11` lies between two residues. In zero-based half-open coordinates its bounds are `[10, 10)`. One-based closed coordinates cannot represent an empty interval, so the feature and its part have null bounds. The `location` column preserves `10^11` in both modes.

On a circular record, a descending local range crosses the origin. The `parts` column contains the two intervals in traversal order, and the scalar `start` and `end` are null. Gaps in an ORIGIN sequence occupy one position, so feature coordinates can be used to slice the returned sequence.

NCBI TSA and TLS master records use `rc` for the number of component records. Both views reject this LOCUS unit because it does not specify a sequence length.

For parallel scans of remote BGZF files, place the matching GZI index beside the data file (for example, `records.gb.bgz.gzi`). When the index is unavailable, the provider streams the data in one partition.
