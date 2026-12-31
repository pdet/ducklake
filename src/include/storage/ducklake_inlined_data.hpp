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
	//! Drop the preserved row ids that repeat, the commit numbers these rows like inserted ones
	static void ReplaceRepeatedRowIds(vector<int64_t> &row_ids);
	//! Row count of the inlined collection.
	idx_t Count() const;
	bool HasPreservedRowIds() const;
	//! Get the output row_id for a surviving (non-deleted) row
	int64_t GetOutputRowId(idx_t position) const;
	//! Merge preserved row_ids from update inlining
	void MergeRowIds(const DuckLakeInlinedData &new_data, idx_t new_data_count);
};

//! The row id of an inlined row and the snapshot that wrote it, older versions can have given rows one row id
using DuckLakeInlinedRowVersion = pair<int64_t, int64_t>;

//! An inlined row and its row number in a scan, which is its row id unless other rows of the scan share that
struct DuckLakeNumberedInlinedRow {
	idx_t row_number;
	DuckLakeInlinedRowVersion version;
	//! A hash of all its values, set where rows of the scan share their version
	hash_t value_hash = 0;
};

//! The committed rows of an inlined table, read before the file list of a scan
struct DuckLakeCommittedInlinedRows {
	//! The column each inlined data reader selects, in the order of the columns of the rows
	vector<string> columns;
	shared_ptr<DuckLakeInlinedData> rows;
};

struct DuckLakeInlinedDataDeletes {
	set<DuckLakeInlinedRowVersion> rows;
};

//! Stores inlined file deletions for a table
struct DuckLakeInlinedFileDeletes {
	map<idx_t, set<idx_t>> file_deletes;
};

} // namespace duckdb
