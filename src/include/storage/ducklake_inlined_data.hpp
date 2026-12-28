//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/ducklake_inlined_data.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/types/column/column_data_collection.hpp"
#include "storage/ducklake_stats.hpp"
#include "common/index.hpp"

namespace duckdb {
class DuckLakeTableEntry;

struct DuckLakeInlinedData {
	unique_ptr<ColumnDataCollection> data;
	//! Explicit row count used when `data` is null.
	idx_t external_row_count = 0;
	map<FieldIndex, DuckLakeColumnStats> column_stats;
	//! Row Ids for update inlining
	vector<int64_t> row_ids;
	//! Set when rows were deleted, the table to recompute column_stats with before the commit
	optional_ptr<DuckLakeTableEntry> outdated_stats_table;

	//! A collection for rows that a transaction keeps, they outlive the connection that writes them
	static unique_ptr<ColumnDataCollection> CreateCollection(ClientContext &context, vector<LogicalType> types);
	//! Row count of the inlined collection.
	idx_t Count() const;
	bool HasPreservedRowIds() const;
	//! Get the output row_id for a surviving (non-deleted) row
	int64_t GetOutputRowId(idx_t position) const;
	//! Merge preserved row_ids from update inlining
	void MergeRowIds(const DuckLakeInlinedData &new_data, idx_t new_data_count);
};

//! The committed rows of an inlined table, read before the file list of a scan
struct DuckLakeCommittedInlinedRows {
	//! The column each inlined data reader selects, in the order of the columns of the rows
	vector<string> columns;
	shared_ptr<DuckLakeInlinedData> rows;
};

//! Begin snapshots of which an inlined table held no live row
struct DuckLakeInlinedGap {
	//! The newest begin snapshot below the gap, unset when no live row began below it
	optional_idx last_begin;
	//! The first snapshot above the gap
	idx_t next_begin = 0;
};

//! What a read of the live rows of an inlined table measures, so that later reads leave out what had ended
struct DuckLakeInlinedMeasure {
	//! The begin snapshots of the live rows
	vector<idx_t> begin_snapshots;
	//! The versions that had ended, counted up to MAX_ENDED_VERSIONS
	idx_t ended_versions = 0;

	//! Below this number the ended versions cost less than what leaves them out
	static constexpr const idx_t MAX_ENDED_VERSIONS = 1000;

	//! The columns of a read that measures, behind those of its caller
	static constexpr const idx_t COLUMN_COUNT = 2;
	void Append(DataChunk &measured);
	//! The gaps between the begin snapshots up to the snapshot of the read that are worth a condition
	vector<DuckLakeInlinedGap> GetGaps(idx_t snapshot_id);
};

struct DuckLakeInlinedDataDeletes {
	set<idx_t> rows;
};

//! Stores inlined file deletions for a table
struct DuckLakeInlinedFileDeletes {
	map<idx_t, set<idx_t>> file_deletes;
};

} // namespace duckdb
