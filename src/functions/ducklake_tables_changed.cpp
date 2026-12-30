#include "functions/ducklake_table_functions.hpp"
#include "rest/ducklake_rest_api.hpp"
#include "duckdb/parser/qualified_name.hpp"
#include "storage/ducklake_catalog.hpp"
#include "storage/ducklake_transaction.hpp"
#include "storage/ducklake_transaction_changes.hpp"

namespace duckdb {

namespace {

//! What a side did to one table, each count is of snapshots
struct SideTableChanges {
	//! The snapshots of the side that touched the table
	set<idx_t> snapshots;
	idx_t altered = 0;
	idx_t inserted_into = 0;
	idx_t deleted_from = 0;
	idx_t delete_attempted = 0;
	idx_t maintained = 0;
	//! Its version rows born on the side, and whether one is older than the side
	idx_t born = 0;
	bool older = false;
	//! The newest snapshot of the side that dropped it, a read beside an expiry can miss the ends of its rows
	optional_idx dropped_at;
	//! Its version row that lives at the head, the one at the shared snapshot and its newest one
	optional_ptr<const DuckLakeTableVersion> head;
	optional_ptr<const DuckLakeTableVersion> shared;
	optional_ptr<const DuckLakeTableVersion> last;
};

using SideTables = map<TableIndex, SideTableChanges>;

//! Counts a step once for every table one of the kinds lists
void CountStep(SideTables &tables, idx_t snapshot_id, std::initializer_list<const set<TableIndex> *> kinds,
               idx_t SideTableChanges::*counter) {
	set<TableIndex> listed;
	for (auto kind : kinds) {
		listed.insert(kind->begin(), kind->end());
	}
	for (auto &table_id : listed) {
		auto &table = tables[table_id];
		table.snapshots.insert(snapshot_id);
		if (counter) {
			table.*counter += 1;
		}
	}
}

void CountSteps(SideTables &tables, const vector<DuckLakeBranchStep> &steps) {
	for (auto &step : steps) {
		auto changes = SnapshotChangeInformation::ParseChangesMade(step.changes_made);
		auto id = step.snapshot_id;
		CountStep(tables, id, {&changes.dropped_tables}, nullptr);
		for (auto &table_id : changes.dropped_tables) {
			auto &dropped_at = tables[table_id].dropped_at;
			dropped_at = dropped_at.IsValid() ? MaxValue(dropped_at.GetIndex(), id) : id;
		}
		CountStep(tables, id, {&changes.altered_tables}, &SideTableChanges::altered);
		CountStep(tables, id, {&changes.inserted_tables, &changes.tables_inserted_inlined},
		          &SideTableChanges::inserted_into);
		CountStep(tables, id, {&changes.tables_deleted_from, &changes.tables_deleted_inlined},
		          &SideTableChanges::deleted_from);
		CountStep(tables, id, {&changes.tables_delete_attempted}, &SideTableChanges::delete_attempted);
		CountStep(tables, id,
		          {&changes.tables_flushed_inlined, &changes.tables_merge_adjacent, &changes.tables_rewrite_delete,
		           &changes.tables_compacted},
		          &SideTableChanges::maintained);
	}
}

void TakeNewer(optional_ptr<const DuckLakeTableVersion> &kept, const DuckLakeTableVersion &version) {
	if (!kept || version.begin_snapshot > kept->begin_snapshot) {
		kept = version;
	}
}

void AddVersions(SideTables &tables, const vector<DuckLakeTableVersion> &versions, idx_t after_snapshot) {
	for (auto &version : versions) {
		auto &table = tables[version.table_id];
		TakeNewer(table.last, version);
		if (version.at_head && (!table.dropped_at.IsValid() || version.begin_snapshot >= table.dropped_at.GetIndex())) {
			TakeNewer(table.head, version);
		}
		if (version.at_shared) {
			TakeNewer(table.shared, version);
		}
		if (version.begin_snapshot > after_snapshot) {
			// a creation or a rename, which the steps list by name alone
			table.born++;
			table.snapshots.insert(version.begin_snapshot);
		} else {
			table.older = true;
		}
	}
}

Value BigintValue(idx_t count) {
	return Value::BIGINT(NumericCast<int64_t>(count));
}

//! The schema path as the snapshot changes list it, NULL for a schema without a row
Value SchemaName(const map<SchemaIndex, string> &schema_keys, SchemaIndex schema_id) {
	auto entry = schema_keys.find(schema_id);
	if (entry == schema_keys.end()) {
		return Value(LogicalType::VARCHAR);
	}
	return Value(QualifiedName::Parse(entry->second).ToString());
}

DuckLakeChangedTable ChangedTable(TableIndex table_id, const SideTableChanges &table,
                                  const map<SchemaIndex, string> &schema_keys) {
	// a table the head no longer holds is named by its newest version row
	auto named = table.head ? table.head : table.last;
	// the previous names are set where the schema or the name is another at the shared snapshot
	bool moved = named && table.shared &&
	             (named->schema_id != table.shared->schema_id || named->table_name != table.shared->table_name);
	DuckLakeChangedTable result;
	result.table_id = table_id;
	// a creation and a rename are known by their version rows alone
	if (named) {
		result.schema_name = SchemaName(schema_keys, named->schema_id);
		result.table_name = Value(named->table_name);
		// the first version row of a table the side created is its creation
		result.renamed = table.born - (table.born > 0 && !table.older ? 1 : 0);
		result.snapshots = table.snapshots.size();
	}
	if (moved) {
		result.previous_schema_name = SchemaName(schema_keys, table.shared->schema_id);
		result.previous_table_name = Value(table.shared->table_name);
	}
	result.created = !table.shared;
	result.dropped = !table.head;
	result.altered = table.altered;
	result.inserted_into = table.inserted_into;
	result.deleted_from = table.deleted_from;
	result.delete_attempted = table.delete_attempted;
	result.maintained = table.maintained;
	return result;
}

vector<Value> TableRow(const DuckLakeChangedTable &table) {
	vector<Value> row;
	row.push_back(BigintValue(table.table_id.index));
	row.push_back(table.schema_name);
	row.push_back(table.table_name);
	row.push_back(table.previous_schema_name);
	row.push_back(table.previous_table_name);
	row.push_back(Value::BOOLEAN(table.created));
	row.push_back(Value::BOOLEAN(table.dropped));
	row.push_back(table.renamed.IsValid() ? BigintValue(table.renamed.GetIndex()) : Value());
	row.push_back(BigintValue(table.altered));
	row.push_back(BigintValue(table.inserted_into));
	row.push_back(BigintValue(table.deleted_from));
	row.push_back(BigintValue(table.delete_attempted));
	row.push_back(BigintValue(table.maintained));
	row.push_back(table.snapshots.IsValid() ? BigintValue(table.snapshots.GetIndex()) : Value());
	return row;
}

unique_ptr<FunctionData> DuckLakeTablesChangedSinceBind(ClientContext &context, TableFunctionBindInput &input,
                                                        vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto &catalog = DuckLakeTableFunctionUtil::GetComparedCatalog(context, input);
	auto &metadata_manager = DuckLakeTransaction::Get(context, catalog).GetMetadataManager();
	vector<DuckLakeChangedTable> tables;
	if (metadata_manager.IsRemote()) {
		tables = DuckLakeTableFunctionUtil::CompareRemoteBranches(context, catalog, input.inputs[1], input, false, true)
		             .tables;
	} else {
		auto side = DuckLakeTableFunctionUtil::BranchSideFromInput(context, catalog, input.inputs[1], input);
		auto steps = metadata_manager.LoadBranchSteps(side);
		tables = DuckLakeTablesChangedSinceFunction::GetChangedTables(context, catalog, side, steps);
	}
	auto result = make_uniq<MetadataBindData>();
	names.emplace_back("table_id");
	return_types.emplace_back(LogicalType::BIGINT);
	for (auto name : {"schema_name", "table_name", "previous_schema_name", "previous_table_name"}) {
		names.emplace_back(name);
		return_types.emplace_back(LogicalType::VARCHAR);
	}
	for (auto name : {"created", "dropped"}) {
		names.emplace_back(name);
		return_types.emplace_back(LogicalType::BOOLEAN);
	}
	for (auto name :
	     {"renamed", "altered", "inserted_into", "deleted_from", "delete_attempted", "maintained", "snapshots"}) {
		names.emplace_back(name);
		return_types.emplace_back(LogicalType::BIGINT);
	}
	for (auto &table : tables) {
		result->rows.push_back(TableRow(table));
	}
	return std::move(result);
}

} // namespace

vector<DuckLakeChangedTable>
DuckLakeTablesChangedSinceFunction::GetChangedTables(ClientContext &context, DuckLakeCatalog &catalog,
                                                     const DuckLakeBranchSide &side,
                                                     const vector<DuckLakeBranchStep> &steps) {
	vector<DuckLakeChangedTable> result;
	if (steps.empty()) {
		DuckLakeTableFunctionUtil::VerifyBranchSide(context, catalog, side);
		return result;
	}
	SideTables tables;
	CountSteps(tables, steps);
	auto &transaction = DuckLakeTransaction::Get(context, catalog);
	auto &metadata_manager = transaction.GetMetadataManager();
	// the schemas are read ahead of the tables, an expiry between the two then leaves no table without its schema
	auto schema_keys = metadata_manager.LoadSchemaKeys();
	auto versions = metadata_manager.LoadTableVersions(side);
	DuckLakeTableFunctionUtil::VerifyBranchSide(context, catalog, side);
	AddVersions(tables, versions, side.after_snapshot);
	try {
		// an expiry of either end takes the version rows of the tables that no other snapshot holds
		transaction.VerifySideEnds(side);
	} catch (InvalidInputException &) {
		// a drop or a reset of the described branch is told first
		DuckLakeTableFunctionUtil::VerifyBranchSide(context, catalog, side);
		throw;
	}
	for (auto &entry : tables) {
		auto &table = entry.second;
		// a table of the shared snapshot that the head no longer holds is listed without a step that names it
		if (table.snapshots.empty() && (!table.shared || table.head)) {
			continue;
		}
		result.push_back(ChangedTable(entry.first, table, schema_keys));
	}
	return result;
}

DuckLakeTablesChangedSinceFunction::DuckLakeTablesChangedSinceFunction()
    : DuckLakeBaseMetadataFunction("ducklake_tables_changed_since", DuckLakeTablesChangedSinceBind) {
	GetSignature().AddPositionalOnly("base_branch", LogicalType::VARCHAR);
	GetSignature().WithTypedKwargs("options",
	                               [&](TypedKwargs &options) { options.Add("branch", LogicalType::VARCHAR); });
}

} // namespace duckdb
