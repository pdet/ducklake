//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/ducklake_altered_table.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "common/ducklake_row_helpers.hpp"
#include "duckdb/common/identifier.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "storage/ducklake_metadata_info.hpp"
#include "storage/ducklake_partition_data.hpp"

namespace duckdb {

//! How a snapshot of a branch wrote rows of a table
struct DuckLakeTableWrites {
	bool inserted = false;
	bool inserted_inlined = false;
	bool deleted = false;
	bool flushed = false;
	bool compacted = false;
};

//! What a key takes of one of its columns
struct DuckLakeKeyColumn {
	//! Of a partition key
	vector<DuckLakeTransform> transforms;
	//! Whether one of them is a bucket, which takes a nested column with all its fields
	bool in_bucket = false;
	//! Whether an expression of a sort key names it, not only the column by itself
	bool in_expression = false;
};

//! A version of a column, a comment or a key of a table
struct DuckLakePartVersion {
	idx_t branch_id = 0;
	idx_t begin_snapshot = 0;
	//! The id of a partition or sort key
	idx_t key_id = 0;
	//! The row of a column from its name on, the text of a comment, or what a key takes of which columns
	vector<Value> values;
	//! The fields of a key by their place, each with its column where it names one by id
	map<idx_t, pair<optional_idx, vector<string>>> fields;
	map<idx_t, DuckLakeKeyColumn> key_columns;
};

//! A column, a comment or a key of a table in the versions that the fork, main and the branch have of it
struct DuckLakeTablePart {
	//! The kind of its version rows
	string kind;
	//! The column it is or the one it comments on, and the column that holds that one
	optional_idx column_id;
	optional_idx parent;
	//! The key of a comment
	string key;
	//! Whether it is the key of a map or stands below one
	bool in_map_key = false;
	unique_ptr<DuckLakePartVersion> at_fork;
	unique_ptr<DuckLakePartVersion> on_main;
	map<idx_t, DuckLakePartVersion> own_versions;
	//! The version rows the branch ended by key, branch and snapshot, each with the snapshot that did
	map<vector<idx_t>, idx_t> own_ends;
	//! The snapshots of the branch that wrote or ended a version of it, each with whether it left one
	map<idx_t, bool> own_events;
	//! The first snapshot of the branch with another value than the fork for each attribute
	map<idx_t, idx_t> own_changes;

	bool IsColumn() const;
	bool IsKey() const;
	idx_t AttributeCount() const;
	//! The snapshot of the branch that ended its last version
	optional_idx DroppedAt() const;
	//! What the branch has of it at one of its snapshots
	optional_ptr<const DuckLakePartVersion> OwnAt(idx_t snapshot_id) const;
	//! Whether main wrote a version of it since the fork or ended the one of the fork
	bool WrittenByMain() const;
	//! Whether main has another value at its head than the fork
	bool ChangedByMain(idx_t attribute) const;
	//! Whether the branch had another value than the fork up to one of its snapshots, also one it turned back
	bool ChangedByBranch(idx_t attribute, idx_t snapshot_id = NumericLimits<idx_t>::Maximum()) const;
	//! Whether both sides changed a value and end with the same one
	bool ChangedAlike(idx_t attribute) const;
	//! A version of it, the one of the fork where there is one
	const DuckLakePartVersion &AnyVersion() const;
};

//! What an answer of a merge makes of the changes of both sides to a table
struct DuckLakeTableSettlement {
	struct Part {
		//! Whether nothing the branch did to it lands
		bool left_out = false;
		//! What of a column keeps the value of main
		set<idx_t> main_attributes;
		//! The snapshot of the branch from which on the version of main is gone
		optional_idx gone_at;
	};
	vector<Part> parts;
	//! The columns main has NOT NULL in which the branch can have a NULL, each with the last snapshot that forbids it
	map<idx_t, idx_t> not_null_until;
	//! The columns that get a type for which the files of main need other bounds
	set<FieldIndex> lost_bounds;
	//! Why the table cannot take the answer, empty where it can
	string obstacle;
};

//! What main and a branch each did to a table whose alterations an answer settles
class DuckLakeAlteredTable {
public:
	//! Takes in a row of BothAlteredRowsQuery, the source is the branch that is merged
	void AddRow(const QueryResultRow &row, idx_t source);
	//! Ends the reading. The drop of the table by the branch is no change of its columns
	void Finish(optional_idx dropped_at, map<idx_t, DuckLakeTableWrites> writes, map<idx_t, string> null_places);
	DuckLakeTableSettlement Settle(DuckLakeMergeAnswer answer, bool rebase) const;
	//! The columns the table lands with behind each change of the branch to them
	map<idx_t, DuckLakeMergedColumns> ChangedColumns(const DuckLakeTableSettlement &settlement) const;
	//! Hands the version rows that the answer changes to the merge, returns the snapshots of which none lands
	set<idx_t> Write(TableIndex table_id, const DuckLakeTableSettlement &settlement, DuckLakeBranchMerge &merge) const;

private:
	using Settlement = DuckLakeTableSettlement;
	using Version = optional_ptr<const DuckLakePartVersion>;

	//! The version that a replayed snapshot of the branch takes an attribute from
	Version ShownAt(idx_t index, idx_t attribute, idx_t snapshot_id, const Settlement &settlement) const;
	void ResolveKey(DuckLakePartVersion &version, const std::function<Version(const DuckLakeTablePart &)> &column_at);

	string SettleColumn(idx_t index, DuckLakeMergeAnswer answer, Settlement &result) const;
	string SettleWhole(idx_t index, DuckLakeMergeAnswer answer, Settlement &result) const;
	string SettleNames(DuckLakeMergeAnswer answer, Settlement &result, bool &settled) const;
	string SettleKeys(DuckLakeMergeAnswer answer, Settlement &result, bool &settled) const;
	string SettleNotNull(DuckLakeMergeAnswer answer, Settlement &result) const;
	string FindEmptyParent(const Settlement &result) const;
	string FindLostValues(const Settlement &result) const;
	string FindLostBounds(Settlement &result, bool rebase) const;

	//! The fields right below a column and the comments on it
	const vector<idx_t> &PartsBelow(idx_t index) const;
	//! Whether a side changed a column, a comment on it or a field below it
	bool Touched(idx_t index, bool by_main) const;
	void LeaveOut(idx_t index, Settlement &result) const;
	void EndAt(idx_t index, idx_t snapshot_id, Settlement &result) const;
	//! The column of a key, or a field below it, that a snapshot shows in a form the key was not made for
	optional_idx FindMoved(idx_t index, idx_t key_index, const DuckLakeKeyColumn &taken, idx_t snapshot_id,
	                       const Settlement &result) const;
	map<idx_t, idx_t> FindNotNull(const Settlement &result) const;
	//! A column with its fields as the replay of a snapshot of the branch shows it
	DuckLakeColumnInfo ColumnAt(idx_t index, idx_t snapshot_id, const Settlement &settlement) const;
	//! Whether a snapshot shows a column with the fields and types that the rows of the branch have there
	bool KeepsType(idx_t index, idx_t snapshot_id, const Settlement &settlement) const;
	//! The first snapshot of the branch from the given one on that can have written rows of before again
	optional_idx RewrittenSince(idx_t snapshot_id) const;
	string Describe(idx_t index) const;

private:
	vector<DuckLakeTablePart> parts;
	map<vector<string>, idx_t> part_places;
	map<idx_t, idx_t> columns;
	map<idx_t, vector<idx_t>> below;
	//! The names that several columns below one parent had, each with these columns
	map<pair<idx_t, Identifier>, set<idx_t>> shared_names;
	set<idx_t> own_snapshots;
	map<idx_t, DuckLakeTableWrites> own_writes;
	//! The types that commits of the branch gave a column which they dropped as well
	map<idx_t, vector<Value>> passing_types;
	//! Where rows main wrote since the fork can hold a NULL in a column that the branch set NOT NULL
	map<idx_t, string> null_places;
};

} // namespace duckdb
