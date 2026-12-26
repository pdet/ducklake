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
	//! The row id of each row that a transaction adds, an updated row of the table keeps its own
	vector<int64_t> row_ids;
	//! The file row number of each row that a transaction adds, in a shared transaction it stays when rows are deleted
	vector<idx_t> row_numbers;
	//! Set when rows were deleted, the table to recompute column_stats with before the commit
	optional_ptr<DuckLakeTableEntry> outdated_stats_table;

	//! A collection for rows that a transaction keeps, they outlive the connection that writes them
	static unique_ptr<ColumnDataCollection> CreateCollection(ClientContext &context, vector<LogicalType> types);
	//! Row count of the inlined collection.
	idx_t Count() const;
	//! Whether a row keeps a row id of the table, as an updated row does
	bool HasPreservedRowIds() const;
};

//! The committed rows of an inlined table, read before the file list of a scan
struct DuckLakeCommittedInlinedRows {
	//! The column each inlined data reader selects, in the order of the columns of the rows
	vector<string> columns;
	shared_ptr<DuckLakeInlinedData> rows;
};

struct DuckLakeInlinedDataDeletes {
	set<idx_t> rows;
};

//! Stores inlined file deletions for a table
struct DuckLakeInlinedFileDeletes {
	map<idx_t, set<idx_t>> file_deletes;
};

} // namespace duckdb
