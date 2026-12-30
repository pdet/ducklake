#include "functions/ducklake_compaction_functions.hpp"
#include "functions/ducklake_table_functions.hpp"
#include "common/ducklake_types.hpp"
#include "common/index.hpp"
#include "storage/ducklake_catalog.hpp"
#include "storage/ducklake_insert.hpp"
#include "storage/ducklake_metadata_manager.hpp"
#include "storage/ducklake_multi_file_list.hpp"
#include "storage/ducklake_multi_file_reader.hpp"
#include "storage/ducklake_scan.hpp"
#include "storage/ducklake_schema_entry.hpp"
#include "storage/ducklake_table_entry.hpp"
#include "storage/ducklake_transaction.hpp"
#include "storage/ducklake_transaction_changes.hpp"
#include "storage/ducklake_transaction_state.hpp"
#include "storage/ducklake_view_entry.hpp"
#include "duckdb/common/algorithm.hpp"
#include "duckdb/common/multi_file/multi_file_function.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/function/function_binder.hpp"
#include "duckdb/parallel/meta_pipeline.hpp"
#include "duckdb/parser/expression/cast_expression.hpp"
#include "duckdb/parser/expression/columnref_expression.hpp"
#include "duckdb/parser/parsed_data/alter_table_info.hpp"
#include "duckdb/parser/parsed_data/comment_on_column_info.hpp"
#include "duckdb/parser/parsed_data/create_view_info.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/statement/create_statement.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression/bound_cast_expression.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression_binder.hpp"
#include "duckdb/planner/operator/logical_alter.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_create.hpp"
#include "duckdb/planner/operator/logical_delete.hpp"
#include "duckdb/planner/operator/logical_distinct.hpp"
#include "duckdb/planner/operator/logical_drop.hpp"
#include "duckdb/planner/operator/logical_dummy_scan.hpp"
#include "duckdb/planner/operator/logical_extension_operator.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_insert.hpp"
#include "duckdb/planner/operator/logical_order.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"
#include "duckdb/planner/operator/logical_window.hpp"

namespace duckdb {

//! The row a pick or a revert returns for a table, a view, a macro or a schema of the picked commit
static vector<LogicalType> CherryPickResultTypes() {
	return {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::BIGINT};
}

//! The columns of that row that count the rows a pick or a revert inserted, updated and deleted
static constexpr idx_t ROWS_INSERTED_COLUMN = 2;
static constexpr idx_t ROWS_UPDATED_COLUMN = 3;
static constexpr idx_t ROWS_DELETED_COLUMN = 4;
//! The column behind them in the row of a step, the count of the removed rows that the check of the table held
static constexpr idx_t ROWS_CHECKED_COLUMN = 5;

//! The row a step of a pick or a revert returns for its entry
static vector<LogicalType> CherryPickStepTypes() {
	auto types = CherryPickResultTypes();
	types.push_back(LogicalType::BIGINT);
	return types;
}

//! What a refusal calls the one commit or the range of a call
static string CommitText(const DuckLakePickedCommit &commit) {
	return commit.range.empty() ? "it"
	                            : StringUtil::Format("its range to snapshot %d", commit.Last().snapshot.snapshot_id);
}

//! Fails for a commit that holds no row to write, and for a range whose net change holds none
[[noreturn]] static void ThrowChangedNoRows(const DuckLakePickedCommit &commit) {
	DuckLakeTransaction::ThrowCannotCherryPick(commit, CommitText(commit) + " changed no rows");
}

class DuckLakeCherryPickGlobalState : public GlobalSinkState {
public:
	//! One row per table, view, macro or schema of the picked commit
	vector<vector<Value>> rows;
};

class DuckLakeCherryPickSourceState : public GlobalSourceState {
public:
	idx_t offset = 0;
};

//! Collects the rows of the answer to a pick or a revert, fails where a delete missed a checked row, then records it
class DuckLakeCherryPick : public PhysicalOperator {
public:
	DuckLakeCherryPick(PhysicalPlan &physical_plan, const vector<LogicalType> &types, DuckLakeCatalog &catalog,
	                   DuckLakePickedCommit commit_p, PhysicalOperator &child)
	    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXTENSION, types, child.estimated_cardinality),
	      plan(physical_plan), catalog(catalog), commit(std::move(commit_p)) {
		children.push_back(child);
	}

	//! The plan of the statement that holds the call
	PhysicalPlan &plan;
	DuckLakeCatalog &catalog;
	DuckLakePickedCommit commit;

public:
	SourceResultType GetDataInternal(ExecutionContext &context, DataChunk &chunk,
	                                 OperatorSourceInput &input) const override {
		auto &rows = sink_state->Cast<DuckLakeCherryPickGlobalState>().rows;
		auto &offset = input.global_state.Cast<DuckLakeCherryPickSourceState>().offset;
		DuckLakeBaseMetadataFunction::ScanRows(rows, offset, chunk);
		return offset < rows.size() ? SourceResultType::HAVE_MORE_OUTPUT : SourceResultType::FINISHED;
	}

	unique_ptr<GlobalSourceState> GetGlobalSourceState(ClientContext &context) const override {
		return make_uniq<DuckLakeCherryPickSourceState>();
	}

	bool IsSource() const override {
		return true;
	}

	SinkResultType Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const override {
		auto &rows = input.global_state.Cast<DuckLakeCherryPickGlobalState>().rows;
		for (idx_t row_idx = 0; row_idx < chunk.size(); row_idx++) {
			vector<Value> row;
			for (idx_t col_idx = 0; col_idx < chunk.ColumnCount(); col_idx++) {
				row.push_back(chunk.GetValue(col_idx, row_idx));
			}
			// the steps of an entry return a row each, the counts follow the names of the schema and the entry
			auto table_row = std::find_if(rows.begin(), rows.end(), [&](const vector<Value> &other) {
				return other[0] == row[0] && Value::NotDistinctFrom(other[1], row[1]);
			});
			if (table_row == rows.end()) {
				rows.push_back(std::move(row));
				continue;
			}
			for (idx_t col_idx = ROWS_INSERTED_COLUMN; col_idx < row.size(); col_idx++) {
				auto count = (*table_row)[col_idx].GetValue<idx_t>() + row[col_idx].GetValue<idx_t>();
				(*table_row)[col_idx] = Value::BIGINT(NumericCast<int64_t>(count));
			}
		}
		return SinkResultType::NEED_MORE_INPUT;
	}

	SinkFinalizeType Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
	                          OperatorSinkFinalizeInput &input) const override {
		auto &rows = input.global_state.Cast<DuckLakeCherryPickGlobalState>().rows;
		idx_t changed_rows = 0;
		for (auto &row : rows) {
			auto deleted = row[ROWS_DELETED_COLUMN].GetValue<idx_t>();
			auto updated = row[ROWS_UPDATED_COLUMN].GetValue<idx_t>();
			if (deleted != row[ROWS_CHECKED_COLUMN].GetValue<idx_t>() || deleted < updated) {
				// a commit changed the feed between its reads, or the feed holds two versions of a row it removes once
				throw InvalidInputException("%s: the rows it removes from table \"%s\" changed while the call ran, "
				                            "call it again in a statement of its own",
				                            commit.FunctionName(), row[1].ToString());
			}
			row.pop_back();
			// the delete of a table also removed a version of every row the commit updated
			deleted -= updated;
			row[ROWS_DELETED_COLUMN] = Value::BIGINT(NumericCast<int64_t>(deleted));
			for (idx_t col_idx = ROWS_INSERTED_COLUMN; col_idx < row.size(); col_idx++) {
				changed_rows += row[col_idx].GetValue<idx_t>();
			}
		}
		auto &transaction = DuckLakeTransaction::Get(context, catalog);
		if (changed_rows == 0 && !commit.runs_alters) {
			// the rows were listed behind the source, a drop, a reset, a merge or an expiry since is told first
			transaction.CheckPickedSource(commit);
			ThrowChangedNoRows(commit);
		}
		for (auto &info : commit.new_entries) {
			CreateStatement statement;
			statement.info = info->Copy();
			try {
				// the steps bind nothing, a typed CREATE fails for a view or a macro that does not bind
				Binder::CreateBinder(context)->Bind(static_cast<SQLStatement &>(statement));
			} catch (std::exception &ex) {
				ErrorData error(ex);
				if (DuckLakeTransactionState::IsSevereError(error)) {
					throw;
				}
				auto text = "%s %s does not bind on the attached branch: %s";
				DuckLakeTransaction::ThrowCannotCherryPick(
				    commit, StringUtil::Format(text, StringUtil::Lower(CatalogTypeToString(info->type)),
				                               info->GetQualifiedName().Name(), error.RawMessage()));
			}
		}
		transaction.AddPickedCommit(commit);
		return SinkFinalizeType::READY;
	}

	unique_ptr<GlobalSinkState> GetGlobalSinkState(ClientContext &context) const override {
		return make_uniq<DuckLakeCherryPickGlobalState>();
	}

	bool IsSink() const override {
		return true;
	}

	void BuildPipelines(Pipeline &current, MetaPipeline &meta_pipeline) override {
		if (meta_pipeline.HasRecursiveCTE()) {
			// the recursive term of a recursive CTE runs its operators once per iteration and in no order
			throw InvalidInputException("%s: a statement runs the call once, call it in a statement of its own",
			                            commit.FunctionName());
		}
		if (commit.runs_alters && !StandsAlone()) {
			// an insert is planned for the table ahead of the ALTERs, another branch can read the catalog beside them
			throw BinderException("%s: stands alone in its statement where it %s an ALTER, a CREATE or a DROP",
			                      commit.FunctionName(), commit.revert ? "undoes" : "picks");
		}
		// the steps write as they run, so the transaction commits only once the sink has recorded the call
		DuckLakeTransaction::Get(current.GetClientContext(), catalog).BeginPick(commit.FunctionName());
		PhysicalOperator::BuildPipelines(current, meta_pipeline);
	}

	string GetName() const override {
		return commit.revert ? "DUCKLAKE_REVERT" : "DUCKLAKE_CHERRY_PICK";
	}

private:
	//! Whether the plan has no branch beside the call and no insert into a DuckLake above it
	bool StandsAlone() const {
		reference<const PhysicalOperator> op = plan.Root();
		while (&op.get() != this) {
			auto inputs = op.get().GetChildren();
			if (inputs.size() != 1 || dynamic_cast<const DuckLakeInsert *>(&op.get())) {
				return false;
			}
			op = inputs[0];
		}
		return true;
	}
};

//! References to the columns an operator returns
static vector<unique_ptr<Expression>> ColumnRefs(LogicalOperator &op) {
	op.ResolveOperatorTypes();
	auto bindings = op.GetColumnBindings();
	vector<unique_ptr<Expression>> refs;
	for (idx_t i = 0; i < bindings.size(); i++) {
		refs.push_back(make_uniq<BoundColumnRefExpression>(op.types[i], bindings[i]));
	}
	return refs;
}

//! A logical operator of a pick or a revert, it returns columns of the given types under a table index of its own
class DuckLakeLogicalPickOperator : public LogicalExtensionOperator {
public:
	DuckLakeLogicalPickOperator(TableIndex table_index, vector<LogicalType> column_types_p)
	    : table_index(table_index), column_types(std::move(column_types_p)) {
	}

	TableIndex table_index;
	vector<LogicalType> column_types;

public:
	vector<ColumnBinding> GetColumnBindings() override {
		return GenerateColumnBindings(table_index, column_types.size());
	}

	void ResolveTypes() override {
		types = column_types;
	}

	string GetExtensionName() const override {
		return "ducklake";
	}

	//! Takes the child with references to its columns, which keep them through the optimizer
	void SetChild(unique_ptr<LogicalOperator> child) {
		expressions = ColumnRefs(*child);
		children.push_back(std::move(child));
	}
};

class DuckLakeLogicalCherryPick : public DuckLakeLogicalPickOperator {
public:
	DuckLakeLogicalCherryPick(TableIndex table_index, DuckLakeCatalog &catalog,
	                          shared_ptr<DuckLakePickedCommit> commit_p)
	    : DuckLakeLogicalPickOperator(table_index, CherryPickResultTypes()), catalog(catalog),
	      commit(std::move(commit_p)) {
	}

	DuckLakeCatalog &catalog;
	//! Shared with the checks among the steps of the call
	shared_ptr<DuckLakePickedCommit> commit;

public:
	PhysicalOperator &CreatePlan(ClientContext &context, PhysicalPlanGenerator &planner) override {
		// a statement is refused where it plans the call, a view that is bound for its columns plans none
		DuckLakeTransaction::Get(context, catalog).PlanPickAlone(context, commit->FunctionName());
		auto &child = planner.CreatePlan(*children[0]);
		return planner.Make<DuckLakeCherryPick>(types, catalog, *commit, child);
	}

	string GetName() const override {
		return commit->revert ? "DUCKLAKE_REVERT" : "DUCKLAKE_CHERRY_PICK";
	}
};

class DuckLakeCherryPickCheckState : public GlobalSinkState {
public:
	//! The count of the removed rows
	idx_t row_count = 0;
	//! The lowest row id that a transaction numbered for itself among the removed rows of the first such commit
	optional_idx local_row;
	idx_t local_snapshot = 0;
	//! The lowest row id that the attached branch does not hold as the commit did among those of the first such commit
	optional_idx refused_row;
	idx_t refused_snapshot = 0;
	bool refused_row_held = false;
	bool refused_row_updated = false;
	//! The last snapshot that wrote a row the drop would lose, an invalid index where this transaction did
	idx_t last_writer = 0;

	//! Whether a row of a commit stands ahead of the row kept so far, an earlier commit or a lower row id of the same
	static bool IsFirst(idx_t snapshot_id, idx_t row_id, idx_t kept_snapshot_id, const optional_idx &kept_row) {
		return !kept_row.IsValid() || make_pair(snapshot_id, row_id) < make_pair(kept_snapshot_id, kept_row.GetIndex());
	}
};

//! Checks the rows that the call removes from a table against the commit, or that a drop loses no row written since
class DuckLakeCherryPickCheck : public PhysicalOperator {
public:
	DuckLakeCherryPickCheck(PhysicalPlan &physical_plan, const vector<LogicalType> &types,
	                        shared_ptr<DuckLakePickedCommit> commit_p, DuckLakeTableEntry &table, string dropped_p,
	                        PhysicalOperator &child)
	    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXTENSION, types, 1), commit(std::move(commit_p)),
	      table(table), dropped(std::move(dropped_p)) {
		children.push_back(child);
	}

	shared_ptr<DuckLakePickedCommit> commit;
	DuckLakeTableEntry &table;
	//! What a refusal says of the table, column or field that a drop takes, empty for the rows the call removes
	string dropped;

public:
	SourceResultType GetDataInternal(ExecutionContext &context, DataChunk &chunk,
	                                 OperatorSourceInput &input) const override {
		auto &gstate = sink_state->Cast<DuckLakeCherryPickCheckState>();
		chunk.data[0].Append(Value::BIGINT(NumericCast<int64_t>(gstate.row_count)));
		chunk.SetChildCardinality(1);
		return SourceResultType::FINISHED;
	}

	bool IsSource() const override {
		return true;
	}

	SinkResultType Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const override {
		auto &gstate = input.global_state.Cast<DuckLakeCherryPickCheckState>();
		if (!dropped.empty()) {
			// the snapshot that wrote each row, a row of this transaction has none yet
			for (auto writer : chunk.data[0].Values<int64_t>()) {
				auto snapshot = writer.IsValid() ? NumericCast<idx_t>(writer.GetValue()) : DConstants::INVALID_INDEX;
				gstate.last_writer = MaxValue(gstate.last_writer, snapshot);
			}
			return SinkResultType::NEED_MORE_INPUT;
		}
		gstate.row_count += chunk.size();
		// a removed row by its row id, whether the attached branch holds it and its values, whether it was updated
		auto row_ids = chunk.data[0].Values<int64_t>();
		auto held = chunk.data[1].Values<bool>();
		auto same = chunk.data[2].Values<bool>();
		auto updated = chunk.data[3].Values<bool>();
		// and the snapshot of the commit that found it
		auto snapshot_ids = chunk.data[4].Values<int64_t>();
		for (idx_t row_idx = 0; row_idx < chunk.size(); row_idx++) {
			auto row_id = NumericCast<idx_t>(row_ids[row_idx].GetValue());
			auto snapshot_id = NumericCast<idx_t>(snapshot_ids[row_idx].GetValue());
			if (DuckLakeConstants::IsTransactionLocalRowId(row_ids[row_idx].GetValue())) {
				if (DuckLakeCherryPickCheckState::IsFirst(snapshot_id, row_id, gstate.local_snapshot,
				                                          gstate.local_row)) {
					gstate.local_row = row_id;
					gstate.local_snapshot = snapshot_id;
				}
				continue;
			}
			if (held[row_idx].GetValue() && same[row_idx].GetValue()) {
				continue;
			}
			if (!DuckLakeCherryPickCheckState::IsFirst(snapshot_id, row_id, gstate.refused_snapshot,
			                                           gstate.refused_row)) {
				continue;
			}
			gstate.refused_row = row_id;
			gstate.refused_snapshot = snapshot_id;
			gstate.refused_row_held = held[row_idx].GetValue();
			gstate.refused_row_updated = updated[row_idx].GetValue();
		}
		return SinkResultType::NEED_MORE_INPUT;
	}

	SinkFinalizeType Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
	                          OperatorSinkFinalizeInput &input) const override {
		auto &gstate = input.global_state.Cast<DuckLakeCherryPickCheckState>();
		if (!dropped.empty()) {
			// a pick is given only rows that hold it back, the number of its commit is one of another branch
			if (gstate.last_writer > (commit->revert ? commit->snapshot.snapshot_id : 0)) {
				auto writer = gstate.last_writer == DConstants::INVALID_INDEX
				                  ? "this transaction"
				                  : StringUtil::Format("snapshot %d", gstate.last_writer);
				DuckLakeTransaction::ThrowCannotCherryPick(*commit, dropped + " last written by " + writer);
			}
			// a concurrent insert or update could have written what the drop would lose
			DuckLakeTransaction::Get(context, table.catalog).MarkDeleteAttempted(table.GetTableId());
			return SinkFinalizeType::READY;
		}
		auto table_name = table.name.GetIdentifierName();
		// a refusal names the commit of the call that found the row
		if (gstate.local_row.IsValid()) {
			DuckLakeTransaction::ThrowCannotCherryPick(
			    commit->At(gstate.local_snapshot),
			    StringUtil::Format("row %d of table \"%s\" has a transaction local row id", gstate.local_row.GetIndex(),
			                       table_name));
		}
		if (gstate.refused_row.IsValid()) {
			// a pick names what the commit does to the row, a revert what the commit did to it
			auto updated = commit->revert ? "updated" : "updates";
			auto removed = commit->revert ? "inserted" : "deletes";
			DuckLakeTransaction::ThrowCannotCherryPick(
			    commit->At(gstate.refused_snapshot),
			    StringUtil::Format("it %s row %d of table \"%s\", which the attached branch %s",
			                       gstate.refused_row_updated ? updated : removed, gstate.refused_row.GetIndex(),
			                       table_name, gstate.refused_row_held ? "holds with other values" : "does not hold"));
		}
		return SinkFinalizeType::READY;
	}

	unique_ptr<GlobalSinkState> GetGlobalSinkState(ClientContext &context) const override {
		return make_uniq<DuckLakeCherryPickCheckState>();
	}

	bool IsSink() const override {
		return true;
	}

	string GetName() const override {
		return commit->revert ? "DUCKLAKE_REVERT_CHECK" : "DUCKLAKE_CHERRY_PICK_CHECK";
	}
};

//! The check of a table ahead of its writes, returns the count of the removed rows it held
class DuckLakeLogicalCherryPickCheck : public DuckLakeLogicalPickOperator {
public:
	DuckLakeLogicalCherryPickCheck(TableIndex table_index, shared_ptr<DuckLakePickedCommit> commit_p,
	                               DuckLakeTableEntry &table, string dropped_p = string())
	    : DuckLakeLogicalPickOperator(table_index, {LogicalType::BIGINT}), commit(std::move(commit_p)), table(table),
	      dropped(std::move(dropped_p)) {
	}

	shared_ptr<DuckLakePickedCommit> commit;
	DuckLakeTableEntry &table;
	string dropped;

public:
	PhysicalOperator &CreatePlan(ClientContext &context, PhysicalPlanGenerator &planner) override {
		auto &child = planner.CreatePlan(*children[0]);
		return planner.Make<DuckLakeCherryPickCheck>(types, commit, table, dropped, child);
	}

	string GetName() const override {
		return commit->revert ? "DUCKLAKE_REVERT_CHECK" : "DUCKLAKE_CHERRY_PICK_CHECK";
	}
};

//! Writes versions of the rows a commit updated under the row ids they have, returns their count
class DuckLakeLogicalCherryPickUpdate : public DuckLakeLogicalPickOperator {
public:
	DuckLakeLogicalCherryPickUpdate(TableIndex table_index, shared_ptr<DuckLakePickedCommit> commit_p,
	                                DuckLakeTableEntry &table)
	    : DuckLakeLogicalPickOperator(table_index, {LogicalType::BIGINT}), commit(std::move(commit_p)), table(table) {
	}

	shared_ptr<DuckLakePickedCommit> commit;
	DuckLakeTableEntry &table;

public:
	PhysicalOperator &CreatePlan(ClientContext &context, PhysicalPlanGenerator &planner) override {
		// the child returns the columns of the table and the row id behind them, as the insert of an update takes them
		auto &child = planner.CreatePlan(*children[0]);
		auto &verified_plan = DuckLakeVerifyNotNull::Plan(planner, table, child);
		DuckLakeCopyInput copy_input(context, table);
		copy_input.virtual_columns = InsertVirtualColumns::WRITE_ROW_ID;
		auto &catalog = table.ParentCatalog().Cast<DuckLakeCatalog>();
		return catalog.PlanUpdateInsert(context, planner, table, verified_plan, copy_input);
	}

	string GetName() const override {
		return commit->revert ? "DUCKLAKE_REVERT_UPDATE" : "DUCKLAKE_CHERRY_PICK_UPDATE";
	}
};

//! The columns and nested fields of a table entry as its column rows would hold them
static void AddColumnRows(const vector<DuckLakeColumnInfo> &columns, optional_idx parent_column,
                          map<idx_t, DuckLakeColumnRow> &rows) {
	for (auto &column : columns) {
		DuckLakeColumnRow row;
		row.name = column.name;
		row.type = DuckLakeTypes::FromString(column.type);
		row.parent_column = parent_column;
		row.initial_default = column.initial_default;
		rows.emplace(column.id.index, std::move(row));
		AddColumnRows(column.children, column.id.index, rows);
	}
}

//! The table of the attached branch that has the id of a table of the picked commit
static DuckLakeTableEntry &GetAttachedTable(DuckLakeTransaction &transaction, const DuckLakePickedCommit &commit,
                                            TableIndex table_id) {
	auto entry = transaction.GetLatestEntryById(table_id);
	if (!entry || entry->type != CatalogType::TABLE_ENTRY || transaction.IsDeleted(*entry)) {
		DuckLakeTransaction::ThrowCannotCherryPick(
		    commit, StringUtil::Format("table %d does not exist on the attached branch", table_id.index));
	}
	return entry->Cast<DuckLakeTableEntry>();
}

//! The table of the attached branch that a table of the picked commit is written to
static DuckLakeTableEntry &GetPickedTable(DuckLakeTransaction &transaction, const DuckLakePickedCommit &commit,
                                          TableIndex table_id, const DuckLakeSnapshot &snapshot) {
	auto &table = GetAttachedTable(transaction, commit, table_id);
	// this entry reads the files of the commit, so its columns and initial defaults have to be those at the snapshot
	auto picked_columns = transaction.GetMetadataManager().GetTableColumnRows(table_id, snapshot, commit.chain);
	map<idx_t, DuckLakeColumnRow> columns;
	AddColumnRows(table.GetTableColumns(), optional_idx(), columns);
	bool same_columns = columns.size() == picked_columns.size();
	for (auto &picked : picked_columns) {
		auto column = columns.find(picked.first);
		same_columns = same_columns && column != columns.end() &&
		               column->second.name.GetIdentifierName() == picked.second.name.GetIdentifierName() &&
		               column->second.type == picked.second.type &&
		               column->second.parent_column == picked.second.parent_column &&
		               Value::NotDistinctFrom(column->second.initial_default, picked.second.initial_default);
	}
	if (!same_columns) {
		auto when = snapshot.snapshot_id < commit.snapshot.snapshot_id ? "before" : "at";
		DuckLakeTransaction::ThrowCannotCherryPick(
		    commit.revert ? commit.Last() : commit,
		    StringUtil::Format("the columns of table \"%s\" on the attached branch are not the columns it had "
		                       "%s that snapshot",
		                       table.name.GetIdentifierName(), when));
	}
	return table;
}

//! Fails where DuckDB 1.4 or older compacted the table behind the commit, it kept no record of the rows it moved
static void CheckNotCompacted(const DuckLakePickedCommit &commit, const DuckLakeTableEntry &table) {
	auto compaction = commit.compacted_tables.find(table.GetTableId());
	if (compaction != commit.compacted_tables.end()) {
		auto changed_by = commit.range.empty() ? "it" : "its range";
		DuckLakeTransaction::ThrowCannotCherryPick(
		    commit,
		    StringUtil::Format("the rows %s changed are no longer known, since snapshot %d compacted table \"%s\" with "
		                       "DuckDB 1.4 or older",
		                       changed_by, compaction->second, table.name.GetIdentifierName()));
	}
}

//! Fails where a flush by DuckDB 1.4 or older can be behind the commit, it drops deleted rows and may not be listed
static void CheckInlinedRowsKept(DuckLakeTransaction &transaction, const DuckLakePickedCommit &commit,
                                 const DuckLakeTableEntry &table, bool listed) {
	if (transaction.GetMetadataManager().CanPrecedeOldFlush(commit, table.GetTableId(), listed)) {
		DuckLakeTransaction::ThrowCannotCherryPick(
		    commit, StringUtil::Format("a flush by DuckDB 1.4 or older can have dropped inlined rows of table \"%s\" "
		                               "that it changed",
		                               table.name.GetIdentifierName()));
	}
}

//! Fails where the entry of the table lacks an inlined data table of the transaction, its scans would miss the rows
static void CheckInlinedDataTables(DuckLakeTransaction &transaction, const DuckLakePickedCommit &commit,
                                   const DuckLakeTableEntry &table) {
	if (transaction.GetMetadataManager().CommitsEachStatement()) {
		// the registry lists the tables of later commits there and none that was dropped
		return;
	}
	if (transaction.GetCatalog().OnBranch()) {
		// the scans of a branch attach take the list from the catalog and not from the entry
		return;
	}
	// an entry loaded behind a flush or an ALTER of another transaction lacks the inlined data tables it dropped
	auto registered_tables =
	    transaction.GetMetadataManager().GetRegisteredInlinedTables(table.GetTableId(), transaction.GetSnapshot());
	identifier_set_t missing_tables;
	for (auto &inlined_table : registered_tables) {
		missing_tables.insert(inlined_table.table_name);
	}
	for (auto &inlined_table : table.GetInlinedDataTables()) {
		missing_tables.erase(inlined_table.table_name);
	}
	if (!missing_tables.empty()) {
		DuckLakeTransaction::ThrowCannotCherryPick(
		    commit, StringUtil::Format("another transaction has dropped an inlined data table of table \"%s\", call it "
		                               "again in a new transaction",
		                               table.name.GetIdentifierName()));
	}
}

//! A scan of the table that returns its columns when asked for them and the given virtual columns behind them
static unique_ptr<LogicalOperator> PlanScan(Binder &binder, DuckLakeTableEntry &table, TableFunction scan_function,
                                            unique_ptr<FunctionData> bind_data, bool table_columns,
                                            const vector<column_t> &virtual_columns) {
	auto &read_info = scan_function.function_info->Cast<DuckLakeFunctionInfo>();
	auto column_types = read_info.column_types;
	auto column_names = StringsToIdentifiers(read_info.column_names);
	auto scan = make_uniq<LogicalGet>(binder.GenerateTableIndex(), BoundTableFunction(std::move(scan_function)),
	                                  std::move(bind_data), std::move(column_types), std::move(column_names),
	                                  table.GetVirtualColumns());
	auto &column_ids = scan->GetMutableColumnIds();
	if (table_columns) {
		for (idx_t i = 0; i < table.GetColumns().PhysicalColumnCount(); i++) {
			column_ids.emplace_back(i);
		}
	}
	for (auto &virtual_column : virtual_columns) {
		column_ids.emplace_back(virtual_column);
	}
	return std::move(scan);
}

//! The scan function of the table and its bind data
static TableFunction BindTableScan(ClientContext &context, DuckLakeTableEntry &table,
                                   unique_ptr<FunctionData> &bind_data) {
	EntryLookupInfo lookup(CatalogType::TABLE_ENTRY, QualifiedName(table.name));
	return table.GetScanFunctionById(context, bind_data, lookup);
}

//! The feed of the commit that holds the rows its call removes from the attached branch
static DuckLakeScanType RemovedScan(const DuckLakePickedCommit &commit) {
	return commit.revert ? DuckLakeScanType::SCAN_INSERTIONS : DuckLakeScanType::SCAN_DELETIONS;
}

//! The feed of the commit that holds the rows its call writes to the attached branch
static DuckLakeScanType WrittenScan(const DuckLakePickedCommit &commit) {
	return commit.revert ? DuckLakeScanType::SCAN_DELETIONS : DuckLakeScanType::SCAN_INSERTIONS;
}

//! The scan of the rows the commits of the call inserted into the table or removed from it
static unique_ptr<LogicalOperator> ScanPickedSnapshots(ClientContext &context, Binder &binder,
                                                       DuckLakeTransaction &transaction,
                                                       const DuckLakePickedCommit &commit, DuckLakeTableEntry &table,
                                                       DuckLakeScanType scan_type, bool table_columns,
                                                       const vector<column_t> &virtual_columns) {
	unique_ptr<FunctionData> bind_data;
	auto scan_function = BindTableScan(context, table, bind_data);
	auto &read_info = scan_function.function_info->Cast<DuckLakeFunctionInfo>();
	// the first commit to the last are read over the chain of the branch, without the changes of this transaction
	read_info.scan_type = scan_type;
	read_info.snapshot = commit.Last().snapshot;
	read_info.start_snapshot = make_uniq<DuckLakeSnapshot>(commit.snapshot);
	read_info.include_local_changes = false;
	read_info.dated_by_earlier_files = commit.revert;
	if (!commit.revert) {
		// a revert leaves it unset, so its scans read the attached chain and list its inlined data tables
		read_info.chain = make_uniq<DuckLakeBranchChain>(commit.chain);
		read_info.runs_alters = commit.runs_alters;
	}
	if (scan_type == DuckLakeScanType::SCAN_DELETIONS) {
		// a deletion scan takes no pushed filters, as the deletion feed function reads it
		scan_function.filter_pushdown = false;
	}
	auto file_list = make_shared_ptr<DuckLakeMultiFileList>(read_info, vector<DuckLakeDataFile>(), nullptr);
	// a file added by name names a name map, which the attach loads by the file ids of its own snapshots
	set<idx_t> mapping_ids;
	for (auto &file : file_list->GetFiles()) {
		if (file.mapping_id.IsValid()) {
			mapping_ids.insert(file.mapping_id.index);
		}
	}
	transaction.GetCatalog().AddNameMaps(transaction.GetMetadataManager().GetColumnMappings(mapping_ids));
	bind_data->Cast<MultiFileBindData>().file_list = std::move(file_list);
	return PlanScan(binder, table, std::move(scan_function), std::move(bind_data), table_columns, virtual_columns);
}

//! The scan of the rows the attached branch holds in the table, with the changes of this transaction
static unique_ptr<LogicalOperator> ScanAttachedRows(ClientContext &context, Binder &binder, DuckLakeTableEntry &table,
                                                    bool table_columns, const vector<column_t> &virtual_columns) {
	unique_ptr<FunctionData> bind_data;
	auto scan_function = BindTableScan(context, table, bind_data);
	return PlanScan(binder, table, std::move(scan_function), std::move(bind_data), table_columns, virtual_columns);
}

//! A comparison of two values as the binder binds it, with the collation of their common type
static unique_ptr<Expression> CompareValues(ClientContext &context, Binder &binder, ExpressionType comparison,
                                            unique_ptr<Expression> left, unique_ptr<Expression> right) {
	ExpressionBinder expression_binder(binder, context);
	ErrorData error;
	auto result = expression_binder.CreateBoundComparison(comparison, std::move(left), std::move(right), error);
	if (!result) {
		error.Throw(); // LCOV_EXCL_LINE: the two sides of every comparison bound here have a common type
	}
	return result;
}

//! A join of two scans on their row ids, and on a comparison of their snapshots or values where these are given
static unique_ptr<LogicalOperator> JoinRowIds(ClientContext &context, Binder &binder, JoinType join_type,
                                              unique_ptr<LogicalOperator> left, const Expression &left_row_id,
                                              unique_ptr<LogicalOperator> right, const Expression &right_row_id,
                                              optional_ptr<const Expression> left_value = nullptr,
                                              optional_ptr<const Expression> right_value = nullptr,
                                              ExpressionType value_comparison = ExpressionType::COMPARE_EQUAL) {
	auto condition =
	    CompareValues(context, binder, ExpressionType::COMPARE_EQUAL, left_row_id.Copy(), right_row_id.Copy());
	if (left_value || right_value) {
		// the values of both sides or of none, one given alone fails where the other is read
		vector<unique_ptr<Expression>> conditions;
		conditions.push_back(std::move(condition));
		conditions.push_back(CompareValues(context, binder, value_comparison, left_value->Copy(), right_value->Copy()));
		condition = BoundConjunctionExpression::Create(ExpressionType::CONJUNCTION_AND, std::move(conditions));
	}
	return LogicalComparisonJoin::CreateJoin(context, join_type, JoinRefType::REGULAR, std::move(left),
	                                         std::move(right), std::move(condition));
}

//! The scan of the rows the picked commit inserted into the table or removed from it, of a range their net change
static unique_ptr<LogicalOperator> ScanPickedChanges(ClientContext &context, Binder &binder,
                                                     DuckLakeTransaction &transaction,
                                                     const DuckLakePickedCommit &commit, DuckLakeTableEntry &table,
                                                     DuckLakeScanType scan_type, bool table_columns, bool row_ids,
                                                     bool net_change, bool snapshot_ids = false) {
	vector<column_t> virtual_columns;
	if (row_ids) {
		virtual_columns.push_back(COLUMN_IDENTIFIER_ROW_ID);
	}
	if (!net_change) {
		if (snapshot_ids) {
			virtual_columns.push_back(DuckLakeMultiFileReader::COLUMN_IDENTIFIER_SNAPSHOT_ID);
		}
		return ScanPickedSnapshots(context, binder, transaction, commit, table, scan_type, table_columns,
		                           virtual_columns);
	}
	D_ASSERT(row_ids);
	// a removed row counts unless the range wrote it before, a written row unless the range removes it later
	bool removed = scan_type == DuckLakeScanType::SCAN_DELETIONS;
	virtual_columns.push_back(DuckLakeMultiFileReader::COLUMN_IDENTIFIER_SNAPSHOT_ID);
	// the scan that filters is planned first and so lists its files ahead of the scan whose rows are returned
	auto other_rows = ScanPickedSnapshots(
	    context, binder, transaction, commit, table,
	    removed ? DuckLakeScanType::SCAN_INSERTIONS : DuckLakeScanType::SCAN_DELETIONS, false, virtual_columns);
	auto other = ColumnRefs(*other_rows);
	if (scan_type == RemovedScan(commit)) {
		// rows of several commits can share a row id a transaction numbered for itself, the check refuses its removal
		auto first_local_row_id = make_uniq<BoundConstantExpression>(
		    Value::BIGINT(NumericCast<int64_t>(DuckLakeConstants::TRANSACTION_LOCAL_ROW_ID_START)));
		auto filter = make_uniq<LogicalFilter>(CompareValues(context, binder, ExpressionType::COMPARE_LESSTHAN,
		                                                     other[0]->Copy(), std::move(first_local_row_id)));
		filter->children.push_back(std::move(other_rows));
		other_rows = std::move(filter);
	}
	auto rows =
	    ScanPickedSnapshots(context, binder, transaction, commit, table, scan_type, table_columns, virtual_columns);
	auto row = ColumnRefs(*rows);
	auto &row_id = *row[row.size() - 2];
	auto &snapshot_id = *row.back();
	auto net_rows = JoinRowIds(context, binder, JoinType::ANTI, std::move(rows), row_id, std::move(other_rows),
	                           *other[0], &snapshot_id, other[1].get(),
	                           removed ? ExpressionType::COMPARE_GREATERTHAN : ExpressionType::COMPARE_LESSTHAN);
	if (!snapshot_ids) {
		row.pop_back();
	}
	auto result = make_uniq<LogicalProjection>(binder.GenerateTableIndex(), std::move(row));
	result->children.push_back(std::move(net_rows));
	return std::move(result);
}

static unique_ptr<Expression> IsNotNull(unique_ptr<Expression> child) {
	auto result = make_uniq<BoundOperatorExpression>(ExpressionType::OPERATOR_IS_NOT_NULL, LogicalType::BOOLEAN);
	result->GetChildrenMutable().push_back(std::move(child));
	return std::move(result);
}

//! The check that the attached branch holds every row the call removes from the table with the values of the commit
static unique_ptr<LogicalOperator> PlanPickedCheck(ClientContext &context, Binder &binder,
                                                   DuckLakeTransaction &transaction,
                                                   const shared_ptr<DuckLakePickedCommit> &commit,
                                                   DuckLakeTableEntry &table, bool writes_rows) {
	auto column_count = table.GetColumns().PhysicalColumnCount();
	// a removed row of a range comes with the snapshot of the commit that found it
	bool range = !commit->range.empty();
	auto removed_rows = ScanPickedChanges(context, binder, transaction, *commit, table, RemovedScan(*commit), true,
	                                      true, range && writes_rows, range);
	auto removed = ColumnRefs(*removed_rows);
	auto attached_rows = ScanAttachedRows(context, binder, table, true, {COLUMN_IDENTIFIER_ROW_ID});
	auto attached = ColumnRefs(*attached_rows);
	auto rows = JoinRowIds(context, binder, JoinType::LEFT, std::move(removed_rows), *removed[column_count],
	                       std::move(attached_rows), *attached[column_count]);
	// a removed row whose row id stands among the written rows of its commit as well is a row that commit updated
	unique_ptr<Expression> updated = make_uniq<BoundConstantExpression>(Value::BOOLEAN(false));
	if (writes_rows) {
		auto written_rows = ScanPickedChanges(context, binder, transaction, *commit, table, WrittenScan(*commit), false,
		                                      true, false, range);
		auto written = ColumnRefs(*written_rows);
		rows = JoinRowIds(context, binder, JoinType::LEFT, std::move(rows), *removed[column_count],
		                  std::move(written_rows), *written[0], range ? removed[column_count + 1].get() : nullptr,
		                  range ? written[1].get() : nullptr);
		updated = IsNotNull(std::move(written[0]));
	}
	vector<unique_ptr<Expression>> same_values;
	for (idx_t i = 0; i < column_count; i++) {
		same_values.push_back(CompareValues(context, binder, ExpressionType::COMPARE_NOT_DISTINCT_FROM,
		                                    std::move(attached[i]), std::move(removed[i])));
	}
	vector<unique_ptr<Expression>> verdict;
	verdict.push_back(std::move(removed[column_count]));
	verdict.push_back(IsNotNull(std::move(attached[column_count])));
	verdict.push_back(BoundConjunctionExpression::Create(ExpressionType::CONJUNCTION_AND, std::move(same_values)));
	verdict.push_back(std::move(updated));
	if (range) {
		verdict.push_back(std::move(removed[column_count + 1]));
	} else {
		verdict.push_back(
		    make_uniq<BoundConstantExpression>(Value::BIGINT(NumericCast<int64_t>(commit->snapshot.snapshot_id))));
	}
	auto verdicts = make_uniq<LogicalProjection>(binder.GenerateTableIndex(), std::move(verdict));
	verdicts->children.push_back(std::move(rows));
	auto check = make_uniq<DuckLakeLogicalCherryPickCheck>(binder.GenerateTableIndex(), commit, table);
	check->SetChild(std::move(verdicts));
	return std::move(check);
}

//! The delete of the rows the call removes from the table, whole rows and versions of updated rows alike
static unique_ptr<LogicalOperator> PlanPickedDelete(ClientContext &context, Binder &binder,
                                                    DuckLakeTransaction &transaction,
                                                    const DuckLakePickedCommit &commit, DuckLakeTableEntry &table,
                                                    bool writes_rows) {
	auto attached_rows = ScanAttachedRows(context, binder, table, false, table.GetRowIdColumns());
	auto removed_rows = ScanPickedChanges(context, binder, transaction, commit, table, RemovedScan(commit), false, true,
	                                      !commit.range.empty() && writes_rows);
	auto del = make_uniq<LogicalDelete>(table, binder.GenerateTableIndex());
	// the row id and the place of a row in its file, as the delete of the table takes them
	del->expressions = ColumnRefs(*attached_rows);
	auto removed = ColumnRefs(*removed_rows);
	del->children.push_back(JoinRowIds(context, binder, JoinType::SEMI, std::move(attached_rows), *del->expressions[0],
	                                   std::move(removed_rows), *removed[0]));
	return std::move(del);
}

//! The rows the call writes, the versions of the rows the commit updated or the other rows, with row ids if asked for
static unique_ptr<LogicalOperator> ScanWrittenRows(ClientContext &context, Binder &binder,
                                                   DuckLakeTransaction &transaction, const DuckLakePickedCommit &commit,
                                                   DuckLakeTableEntry &table, bool updated_rows, bool row_ids) {
	// the commit wrote rows of the table and removed rows of it, the scans of a range return its net change
	bool net_change = !commit.range.empty();
	auto written_rows =
	    ScanPickedChanges(context, binder, transaction, commit, table, WrittenScan(commit), true, true, net_change);
	auto written = ColumnRefs(*written_rows);
	auto removed_rows =
	    ScanPickedChanges(context, binder, transaction, commit, table, RemovedScan(commit), false, true, net_change);
	auto removed = ColumnRefs(*removed_rows);
	// a row is updated by the commit when its row id stands among the removed rows as well
	auto rows = JoinRowIds(context, binder, updated_rows ? JoinType::SEMI : JoinType::ANTI, std::move(written_rows),
	                       *written.back(), std::move(removed_rows), *removed[0]);
	if (!row_ids) {
		written.pop_back();
	}
	auto result = make_uniq<LogicalProjection>(binder.GenerateTableIndex(), std::move(written));
	result->children.push_back(std::move(rows));
	return std::move(result);
}

//! The rows in the order of the row ids in their last column, without that column
static unique_ptr<LogicalOperator> SortByRowId(Binder &binder, unique_ptr<LogicalOperator> rows) {
	auto columns = ColumnRefs(*rows);
	vector<BoundOrderByNode> orders;
	orders.emplace_back(OrderType::ASCENDING, OrderByNullType::NULLS_LAST, std::move(columns.back()));
	columns.pop_back();
	auto sorted_rows = make_uniq<LogicalOrder>(std::move(orders));
	sorted_rows->children.push_back(std::move(rows));
	auto result = make_uniq<LogicalProjection>(binder.GenerateTableIndex(), std::move(columns));
	result->children.push_back(std::move(sorted_rows));
	return std::move(result);
}

//! The row a step of a table, a view, a macro or a schema returns, the count of the step stands in its column
static unique_ptr<LogicalOperator> PlanStepResult(Binder &binder, const CatalogEntry &entry,
                                                  unique_ptr<LogicalOperator> step, idx_t count_column) {
	auto count = ColumnRefs(*step);
	vector<unique_ptr<Expression>> row;
	bool is_schema = entry.type == CatalogType::SCHEMA_ENTRY;
	auto &schema = is_schema ? entry.Cast<SchemaCatalogEntry>() : entry.ParentSchema();
	auto table_name = is_schema ? Value(LogicalType::VARCHAR) : Value(entry.name.GetIdentifierName());
	row.push_back(make_uniq<BoundConstantExpression>(Value(schema.GetSchemaName())));
	row.push_back(make_uniq<BoundConstantExpression>(std::move(table_name)));
	for (idx_t column = ROWS_INSERTED_COLUMN; column < CherryPickStepTypes().size(); column++) {
		if (column == count_column) {
			row.push_back(std::move(count[0]));
		} else {
			row.push_back(make_uniq<BoundConstantExpression>(Value::BIGINT(0)));
		}
	}
	auto result = make_uniq<LogicalProjection>(binder.GenerateTableIndex(), std::move(row));
	result->children.push_back(std::move(step));
	return std::move(result);
}

//! A column or a field of one, as a message names it
static string FieldText(const vector<Identifier> &path) {
	return StringUtil::Format(path.size() > 1 ? "field %s" : "column %s", Identifier(StringUtil::Join(path, ".")));
}

//! Takes the rows of where the branches parted out of a drop check, if asked also those the picked branch wrote since
static unique_ptr<LogicalOperator> FilterOwnRows(ClientContext &context, Binder &binder,
                                                 const DuckLakePickedCommit &commit, DuckLakeTableEntry &table,
                                                 FieldIndex column_id, unique_ptr<LogicalOperator> rows, bool written) {
	optional_idx parted;
	auto &attached_chain = table.catalog.Cast<DuckLakeCatalog>().AttachedChain();
	DuckLakeBranchChain::SharedSnapshot(attached_chain, commit.chain, parted);
	// rows that read as equal can differ where the tables differ in a column or a type, but for one the branch added
	map<idx_t, DuckLakeColumnRow> columns;
	AddColumnRows(table.GetTableColumns(), optional_idx(), columns);
	auto &metadata_manager = DuckLakeTransaction::Get(context, table.catalog).GetMetadataManager();
	auto picked = metadata_manager.GetTableColumnRows(table.GetTableId(), {commit.snapshot.snapshot_id - 1, 0, 0, 0},
	                                                  commit.chain);
	auto shared = metadata_manager.GetTableColumnRows(table.GetTableId(), {parted.GetIndex(), 0, 0, 0}, commit.chain);
	shared.insert(picked.begin(), picked.end());
	for (auto &column : shared) {
		written = written && columns[column.first].type == picked[column.first].type;
	}
	auto column_count = table.GetColumns().PhysicalColumnCount();
	auto get_value = [&](LogicalOperator &op) {
		auto values = ColumnRefs(op);
		if (!written && column_id.IsValid()) {
			auto &field = *table.GetFieldId(column_id);
			auto &value = values[table.GetColumn(field.TopLevelField().Name()).Physical().index];
			// a field is compared without the fields beside it
			return BoundCastExpression::AddCastToType(context, std::move(value), field.ColumnTypeAlone());
		}
		values.resize(column_count);
		return FunctionBinder(context).BindScalarFunction(Identifier::DefaultSchema(), "row", std::move(values));
	};
	// the feed of the picked branch ahead of the commit, or the attached one where they parted as a revert reads it
	auto source = commit;
	source.revert = !written;
	source.chain = written ? commit.chain : attached_chain;
	source.snapshot.snapshot_id = written ? commit.snapshot.snapshot_id - 1 : parted.GetIndex();
	source.range = {source};
	source.snapshot.snapshot_id = parted.GetIndex() + 1;
	auto scan_type = written ? DuckLakeScanType::SCAN_INSERTIONS : DuckLakeScanType::SCAN_TABLE;
	auto source_rows = ScanPickedSnapshots(context, binder, DuckLakeTransaction::Get(context, table.catalog), source,
	                                       table, scan_type, true, {COLUMN_IDENTIFIER_ROW_ID});
	auto key = std::move(ColumnRefs(*rows)[column_count]);
	// rows can share a row id that a transaction numbered for itself, which the cast makes a NULL that joins no row
	auto source_key = BoundCastExpression::AddCastToType(context, std::move(ColumnRefs(*source_rows)[column_count]),
	                                                     LogicalType::DECIMAL(18, 0), true);
	if (written) {
		// the feed shows each version of a row, those that read the same are one row
		auto version = ColumnRefs(*source_rows);
		for (auto &value : version) {
			ExpressionBinder::PushCollation(context, value, value->GetReturnType());
		}
		auto distinct = make_uniq<LogicalDistinct>(std::move(version), DistinctType::DISTINCT_ON);
		distinct->children.push_back(std::move(source_rows));
		source_rows = std::move(distinct);
		for (auto side : {&rows, &source_rows}) {
			// what stood where they parted was not written since, behind an expired rewrite the feed shows it too
			*side = FilterOwnRows(context, binder, commit, table, column_id, std::move(*side), false);
			// a pick gives a row a new row id, so equal rows are numbered and one of the picked branch stands for one
			vector<unique_ptr<Expression>> values;
			values.push_back(get_value(**side));
			ExpressionBinder::PushCollation(context, values[0], values[0]->GetReturnType());
			*side = LogicalWindow::CreateRowNumberWindow(binder, std::move(*side), binder.GenerateTableIndex(),
			                                             std::move(values));
		}
		key = std::move(ColumnRefs(*rows).back());
		source_key = std::move(ColumnRefs(*source_rows).back());
	}
	auto value = get_value(*rows);
	auto source_value = get_value(*source_rows);
	return JoinRowIds(context, binder, JoinType::ANTI, std::move(rows), *key, std::move(source_rows), *source_key,
	                  value.get(), source_value.get());
}

//! The step that checks a drop, what goes holds nothing written since, but what the picked branch wrote
static unique_ptr<LogicalOperator> PlanDropCheck(ClientContext &context, Binder &binder,
                                                 DuckLakeTransaction &transaction,
                                                 const shared_ptr<DuckLakePickedCommit> &commit,
                                                 const set<TableIndex> &inserted_tables, TableIndex table_id,
                                                 FieldIndex column_id) {
	auto &table = GetAttachedTable(transaction, *commit, table_id);
	CheckInlinedDataTables(transaction, *commit, table);
	auto rows = ScanAttachedRows(context, binder, table, true,
	                             {COLUMN_IDENTIFIER_ROW_ID, DuckLakeMultiFileReader::COLUMN_IDENTIFIER_SNAPSHOT_ID});
	auto attached = ColumnRefs(*rows);
	if (commit->revert && inserted_tables.count(table_id) > 0) {
		// the rows of the commit have a check of their own, a later write can have dated them anew
		auto removed_rows =
		    ScanPickedChanges(context, binder, transaction, *commit, table, RemovedScan(*commit), false, true, false);
		auto removed = ColumnRefs(*removed_rows);
		rows = JoinRowIds(context, binder, JoinType::ANTI, std::move(rows), *attached[attached.size() - 2],
		                  std::move(removed_rows), *removed[0]);
	}
	auto dropped = StringUtil::Format("%s %s table %s, which holds a row", CommitText(*commit),
	                                  commit->revert ? "created" : "dropped", table.name);
	if (column_id.IsValid()) {
		auto &field = *table.GetFieldId(column_id);
		auto &column = field.TopLevelField();
		dropped = StringUtil::Format("%s %s %s of table %s, which holds a value in a row", CommitText(*commit),
		                             commit->revert ? "added" : "dropped", FieldText(field.Path()), table.name);
		auto &value = attached[table.GetColumn(column.Name()).Physical().index];
		auto holds_value = IsNotNull(value->Copy());
		if (&field != &column) {
			// the value without what the field holds, NULL for a map whose keys are equal then
			auto kept_type = column.RemoveField(field.Path())->Type();
			auto kept = BoundCastExpression::AddCastToType(context, value->Copy(), kept_type, true);
			kept = BoundCastExpression::AddCastToType(context, std::move(kept), column.Type());
			holds_value = CompareValues(context, binder, ExpressionType::COMPARE_DISTINCT_FROM, std::move(value),
			                            std::move(kept));
		}
		auto filter = make_uniq<LogicalFilter>(std::move(holds_value));
		filter->children.push_back(std::move(rows));
		rows = std::move(filter);
	}
	if (!commit->revert) {
		rows = FilterOwnRows(context, binder, *commit, table, column_id, std::move(rows), true);
		dropped += " of the attached branch";
	}
	vector<unique_ptr<Expression>> writer;
	writer.push_back(std::move(attached.back()));
	auto writers = make_uniq<LogicalProjection>(binder.GenerateTableIndex(), std::move(writer));
	writers->children.push_back(std::move(rows));
	auto check =
	    make_uniq<DuckLakeLogicalCherryPickCheck>(binder.GenerateTableIndex(), commit, table, std::move(dropped));
	check->SetChild(std::move(writers));
	return PlanStepResult(binder, table, std::move(check), DConstants::INVALID_INDEX);
}

//! The steps that write the changes of the picked commit to a table or undo them, in the order they run in
static void PlanPickedTable(ClientContext &context, Binder &binder, DuckLakeTransaction &transaction,
                            const shared_ptr<DuckLakePickedCommit> &commit, DuckLakeTableEntry &table, bool writes_rows,
                            bool keeps_order, bool removes_rows, vector<unique_ptr<LogicalOperator>> &steps) {
	auto &open_table = commit->open_tables[table.GetTableId()];
	auto &written_table = open_table ? *open_table : table;
	// the rows of a table whose fields change are read through its copy, which has the fields they hold
	auto &read_table = written_table.GetTypes() != table.GetTypes() ? written_table : table;
	if (removes_rows) {
		steps.push_back(PlanStepResult(binder, table,
		                               PlanPickedCheck(context, binder, transaction, commit, table, writes_rows),
		                               ROWS_CHECKED_COLUMN));
		// one delete per table, a second one would replace the delete files of the first
		steps.push_back(PlanStepResult(binder, table,
		                               PlanPickedDelete(context, binder, transaction, *commit, table, writes_rows),
		                               ROWS_DELETED_COLUMN));
	}
	if (removes_rows && writes_rows) {
		// the written versions follow the delete, which must not read them under the row ids it deletes
		auto update = make_uniq<DuckLakeLogicalCherryPickUpdate>(binder.GenerateTableIndex(), commit, written_table);
		update->SetChild(ScanWrittenRows(context, binder, transaction, *commit, read_table, true, true));
		steps.push_back(PlanStepResult(binder, table, std::move(update), ROWS_UPDATED_COLUMN));
	}
	if (writes_rows) {
		// the rows that are not updated get new row ids through the insert of the attached branch
		auto insert = make_uniq<LogicalInsert>(written_table, binder.GenerateTableIndex());
		auto rows = removes_rows
		                ? ScanWrittenRows(context, binder, transaction, *commit, read_table, false, keeps_order)
		                : ScanPickedChanges(context, binder, transaction, *commit, read_table, WrittenScan(*commit),
		                                    true, keeps_order, false);
		// where a picked commit inlined its rows the new row ids follow the order of the old ones
		insert->children.push_back(keeps_order ? SortByRowId(binder, std::move(rows)) : std::move(rows));
		steps.push_back(PlanStepResult(binder, table, std::move(insert), ROWS_INSERTED_COLUMN));
	}
}

//! Puts each rename behind the one that frees its new name, false where names are exchanged
static bool OrderRenames(vector<pair<QualifiedName, QualifiedName>> &renames) {
	for (auto begin = renames.begin(); begin != renames.end(); begin++) {
		auto next = std::find_if(begin, renames.end(), [&](const auto &rename) {
			return std::none_of(begin, renames.end(),
			                    [&](const auto &other) { return &other != &rename && other.first == rename.second; });
		});
		if (next == renames.end()) {
			return false;
		}
		std::swap(*begin, *next);
	}
	return true;
}

//! The type of each column and field by its name, a version that DuckDB 1.3 or 1.4 wrote can hold one under several
static map<FieldIndex, map<string, string>> GetFieldNames(const vector<unique_ptr<DuckLakeFieldId>> &fields) {
	map<FieldIndex, map<string, string>> names;
	for (auto &field : fields) {
		names.merge(GetFieldNames(field->Children()));
		names[field->GetFieldIndex()][field->Name().GetIdentifierName()] = field->Type().ToString();
	}
	return names;
}

//! The ALTERs from one state of a table, or from the attached one, to another, or none and the refusal of the rest
static vector<unique_ptr<AlterInfo>> GetAlters(const DuckLakePickedCommit &commit, const DuckLakeTableEntry &from,
                                               const DuckLakeTableEntry &to, string &refusal, bool attached = false) {
	auto lost = from.GetNewFields(to);
	auto refuse = [&](const string &change, const string &remark, const string &alter = string()) {
		// beside an added column the ALTER is left out, the next statement to type would be a DROP COLUMN
		bool names_alter = lost.empty() && commit.range.empty();
		auto call = commit.revert ? "revert does not undo" + remark + (names_alter ? alter : string())
		                          : "cherry pick does not take yet";
		refusal = StringUtil::Format("%s %s of table %s, which a %s", CommitText(commit), change, from.name, call);
		return vector<unique_ptr<AlterInfo>>();
	};
	auto gained = to.GetNewFields(from);
	if (!gained.empty() && !attached) {
		auto path = to.GetFieldId(*gained.begin())->Path();
		if (!commit.revert) {
			return refuse("added " + FieldText(path), "");
		}
		vector<Identifier> parent_path(path.begin(), path.end() - 1);
		// the commit can have renamed what held the field
		auto new_path =
		    parent_path.empty() ? parent_path : from.GetFieldId(to.GetFieldId(parent_path).GetFieldIndex())->Path();
		new_path.push_back(path.back());
		auto source = new_path == path ? "table" : FieldText(path) + " of table";
		return refuse("dropped " + FieldText(new_path),
		              StringUtil::Format(", ADD COLUMN and an UPDATE from %s %s AT (VERSION => %d) write it again",
		                                 source, to.name, commit.snapshot.snapshot_id - 1));
	}
	vector<unique_ptr<AlterInfo>> alters;
	// an ALTER gets the name of its table where it runs, until then it has the name of what it alters
	AlterEntryData entry(from.ParentSchema().GetQualifiedName(from.name), OnEntryNotFound::THROW_EXCEPTION);
	// names, types and defaults are compared as they are written, equal ones can differ in the case of a name
	auto from_names = GetFieldNames(from.GetFieldData().GetFieldIds());
	// a column or field that goes is dropped first, a renamed one can take its name
	for (auto &field_index : lost) {
		auto &field = *from.GetFieldId(field_index);
		entry.qualified_name = Identifier(FieldText(field.Path()));
		if (from_names[field_index].size() > 1) {
			return refuse("altered " + FieldText(field.Path()), "");
		}
		if (!commit.revert && !attached && field.InMapKey()) {
			// DuckDB cannot cast a map in which two keys are equal without the field
			return refuse("dropped " + FieldText(field.Path()), "");
		}
		if (&field != &field.TopLevelField()) {
			alters.push_back(make_uniq<RemoveFieldInfo>(entry, field.Path(), false, false));
			continue;
		}
		alters.push_back(make_uniq<RemoveColumnInfo>(entry, field.Name().GetIdentifierName(), false, false));
	}
	auto not_null_from = from.GetNotNullFields();
	auto not_null_to = to.GetNotNullFields();
	auto default_text = [](const ColumnDefinition &column) {
		auto text = column.HasDefaultValue() ? column.DefaultValue().ToString() : string();
		// a default of NULL is stored as a cast of it for some types
		return text == "NULL" || StringUtil::StartsWith(text, "CAST(NULL AS ") ? string() : text;
	};
	vector<pair<QualifiedName, QualifiedName>> renames;
	vector<pair<QualifiedName, QualifiedName>> field_renames;
	// a sort key names fields in its text, so it is one thing with those that the branch dropped or renamed
	auto sort = to.GetSortData() ? *to.GetSortData() : DuckLakeSort();
	auto sort_text = [&](FieldIndex field_index) {
		auto text = StringUtil::Lower(StringUtil::Join(sort.fields, ", ", [](auto &key) { return key.expression; }));
		auto &column = to.GetFieldId(field_index)->TopLevelField().Name().GetIdentifierName();
		return StringUtil::Contains(text, StringUtil::Lower(SQLIdentifier::ToString(column))) ? text : string();
	};
	// a field has a higher id than the one that holds it, an inner one is renamed first, under the names of now
	for (auto &new_names : GetFieldNames(to.GetFieldData().GetFieldIds())) {
		auto &other = *to.GetFieldId(new_names.first);
		if (!from.GetFieldId(new_names.first)) {
			// what the branch dropped is told by its type, a column also by all else that it had
			entry.qualified_name = Identifier(StringUtil::Format("field %s", other.Name()));
			auto dropped = other.Type().ToString() + to_string(new_names.first.index) + sort_text(new_names.first);
			alters.push_back(make_uniq<RemoveColumnInfo>(entry, dropped, false, false));
			continue;
		}
		auto &names = from_names[new_names.first];
		auto &field = *from.GetFieldId(new_names.first);
		auto &column = field.TopLevelField();
		// a pick takes the first rename of a column, which can stand under two names behind it
		idx_t new_limit = attached || commit.revert || &field != &column ? 1 : 2;
		if (names != new_names.second && (names.size() > 1 || new_names.second.size() > new_limit)) {
			return refuse("altered " + FieldText(field.Path()), "", ", ALTER TABLE .. RENAME COLUMN does for its name");
		}
		if (!field.HasChildren() && names.begin()->second != new_names.second.begin()->second) {
			if (commit.revert && !attached) {
				return refuse("changed the type of " + FieldText(field.Path()), "");
			}
			if (&field != &column) {
				entry.qualified_name = Identifier(FieldText(field.Path()));
				alters.push_back(make_uniq<ChangeColumnTypeInfo>(entry, field.Path(), other.Type(), nullptr));
			}
		}
		if (names.begin()->first != new_names.second.begin()->first && &field != &column) {
			auto name = QualifiedName::FromPath(field.Path());
			field_renames.emplace(field_renames.begin(), name, name.WithName(to.GetFieldId(new_names.first)->Name()));
		}
	}
	bool exchanged = !OrderRenames(field_renames);
	for (auto &rename : field_renames) {
		auto key = Identifier(sort_text(from.GetFieldId(rename.first.Path()).GetFieldIndex()));
		entry.qualified_name = QualifiedName({key}, Identifier(FieldText(rename.first.Path())));
		alters.push_back(make_uniq<RenameFieldInfo>(entry, rename.first.Path(), rename.second.Name()));
	}
	for (auto &new_column : to.GetColumns().Logical()) {
		auto field_index = to.GetFieldId(new_column.Physical()).GetFieldIndex();
		auto &new_name = new_column.Name();
		if (!from.GetFieldId(field_index)) {
			auto dropped = new_column.ToSQLString() + new_column.Comment().ToSQLString() + sort_text(field_index);
			renames.emplace_back(Identifier(dropped + to_string(not_null_to.count(new_name))), new_name);
			continue;
		}
		// a column that keeps its name is found by the name, its id can stand under several
		bool by_name = from_names[field_index].count(new_name.GetIdentifierName()) > 0;
		auto &column = by_name ? from.GetColumn(new_name) : from.GetColumnByFieldId(field_index);
		vector<Identifier> path {column.Name()};
		entry.qualified_name = Identifier(FieldText(path));
		// the text of a nested type holds the names of its fields, their types are set above
		if (!DuckLakeTypes::IsNested(column.Type()) && column.Type().ToString() != new_column.Type().ToString()) {
			auto cast = make_uniq<CastExpression>(new_column.Type(), make_uniq<ColumnRefExpression>(column.Name()));
			alters.push_back(make_uniq<ChangeColumnTypeInfo>(entry, path, new_column.Type(), std::move(cast)));
		}
		if (column.Name().GetIdentifierName() != new_name.GetIdentifierName()) {
			renames.emplace_back(column.Name(), new_name);
		}
		bool was_not_null = not_null_from.count(column.Name()) > 0;
		bool is_not_null = not_null_to.count(new_name) > 0;
		if (is_not_null && !was_not_null) {
			alters.push_back(make_uniq<SetNotNullInfo>(entry, path));
		}
		if (was_not_null && !is_not_null) {
			alters.push_back(make_uniq<DropNotNullInfo>(entry, path));
		}
		if (default_text(column) != default_text(new_column)) {
			auto new_default = default_text(new_column).empty() ? nullptr : new_column.DefaultValue().Copy();
			alters.push_back(make_uniq<SetDefaultInfo>(entry, path, std::move(new_default)));
		}
		if (!Value::NotDistinctFrom(column.Comment(), new_column.Comment())) {
			auto comment = make_uniq<SetColumnCommentInfo>(entry.qualified_name, column.Name(), new_column.Comment(),
			                                               entry.if_not_found);
			comment->catalog_entry_type = CatalogType::TABLE_ENTRY;
			alters.push_back(std::move(comment));
		}
	}
	if (exchanged || !OrderRenames(renames)) {
		return refuse("exchanged column names", " yet", ", ALTER TABLE .. RENAME COLUMN does by way of a third name");
	}
	entry.qualified_name = Identifier("the partition key");
	auto partition = to.GetPartitionData() ? *to.GetPartitionData() : DuckLakePartition();
	if (!FieldsMatch<const DuckLakePartition>(from.GetPartitionData(), partition)) {
		vector<unique_ptr<ParsedExpression>> keys;
		for (auto &field : partition.fields) {
			auto own_column = from.GetFieldId(field.field_id);
			auto column = own_column ? own_column : to.GetFieldId(field.field_id);
			if (!column || &*column != &column->TopLevelField() || (!own_column && from.ColumnExists(column->Name()))) {
				return refuse("changed a partition key that names no column", "");
			}
			auto buckets = field.transform.bucket_count > 0 ? to_string(field.transform.bucket_count) + ", " : "";
			auto key = StringUtil::Format("%s%s", buckets, column->Name());
			if (field.transform.type != DuckLakeTransformType::IDENTITY) {
				key = StringUtil::Format("%s(%s)", DuckLakePartitionUtils::GetTransformName(field.transform.type), key);
			}
			keys.push_back(Parser::GetBuiltinParser().ParseSingleExpression(key));
		}
		alters.push_back(make_uniq<SetPartitionedByInfo>(entry, std::move(keys)));
	}
	entry.qualified_name = Identifier("the sort key");
	// the sort key is set ahead of the renames of columns, so they are taken back in it, the last one first
	try {
		for (auto rename = renames.rbegin(); rename != renames.rend(); rename++) {
			sort.RenameColumn(rename->second.Name(), rename->first.Name());
		}
	} catch (ParserException &) {
		return refuse("changed the non-DuckDB sort key", "");
	}
	if (!FieldsMatch<const DuckLakeSort>(from.GetSortData(), sort)) {
		auto orders = DuckLakeCompactor::ParseSortOrders(sort);
		if (orders.size() != sort.fields.size()) {
			return refuse("changed the non-DuckDB sort key", "");
		}
		alters.push_back(make_uniq<SetSortedByInfo>(entry, std::move(orders)));
	}
	for (auto &rename : renames) {
		entry.qualified_name = Identifier(FieldText(rename.second.Path()));
		alters.push_back(make_uniq<RenameColumnInfo>(entry, rename.first.Name(), rename.second.Name()));
	}
	entry.qualified_name = Identifier("the comment");
	if (!Value::NotDistinctFrom(from.comment, to.comment)) {
		alters.push_back(
		    make_uniq<SetCommentInfo>(CatalogType::TABLE_ENTRY, entry.qualified_name, to.comment, entry.if_not_found));
	}
	entry.qualified_name = Identifier("the name");
	if (from.name.GetIdentifierName() != to.name.GetIdentifierName()) {
		alters.push_back(make_uniq<RenameTableInfo>(entry, to.name));
	}
	return alters;
}

//! Whether an entry stands unaltered in another state, a view by its definition, a schema by its name, others by the id
static bool IsUnaltered(const CatalogEntry &entry, optional_ptr<CatalogEntry> other) {
	// the other tags load in no fixed order
	if (!other || other->type != entry.type || !Value::NotDistinctFrom(other->comment, entry.comment) ||
	    !std::is_permutation(other->tags.begin(), other->tags.end(), entry.tags.begin(), entry.tags.end())) {
		return false;
	}
	if (entry.type != CatalogType::VIEW_ENTRY) {
		return entry.type == CatalogType::SCHEMA_ENTRY ? other->ToSQL() == entry.ToSQL() : other->oid == entry.oid;
	}
	// a view that came back has another id
	auto &view = entry.Cast<DuckLakeViewEntry>();
	auto &other_view = other->Cast<DuckLakeViewEntry>();
	return other_view.GetQuerySQL() == view.GetQuerySQL() && other_view.ToSQL() == view.ToSQL() &&
	       other_view.GetDialect() == view.GetDialect() && other_view.GetColumnComments() == view.GetColumnComments();
}

//! A step that returns no row, the entry has one in the answer all the same
static void PlanEntryStep(Binder &binder, const CatalogEntry &entry, unique_ptr<LogicalOperator> step,
                          vector<unique_ptr<LogicalOperator>> &steps) {
	steps.push_back(PlanStepResult(binder, entry, std::move(step), DConstants::INVALID_INDEX));
	steps.push_back(PlanStepResult(binder, entry, make_uniq<LogicalDummyScan>(binder.GenerateTableIndex()),
	                               DConstants::INVALID_INDEX));
}

//! Whether two macros have one definition, the text of either one can have been read and stored once more
static bool IsSameMacro(ClientContext &context, const CatalogEntry &entry, optional_ptr<CatalogEntry> other_entry) {
	auto macro = dynamic_cast<const MacroCatalogEntry *>(&entry);
	auto other = dynamic_cast<const MacroCatalogEntry *>(other_entry.get());
	if (!macro || !other || DuckLakeSchemaEntry::IsIncomplete(*macro) || DuckLakeSchemaEntry::IsIncomplete(*other)) {
		return false;
	}
	auto stored = [](const MacroCatalogEntry &source) {
		return DuckLakeMetadataManager::WriteNewMacros({DuckLakeTransactionState::GetMacroInfo(source)}, true);
	};
	// a macro as it stands, read once more, and that copied once or twice, a copy can turn the list of a star around
	auto texts = [&](const MacroCatalogEntry &source) {
		vector<string> result {stored(source)};
		auto info = DuckLakeTransactionState::GetMacroInfo(source);
		auto read_info = CreateMacroInfoFromDucklake(context, info, macro->schema.name);
		unique_ptr<CatalogEntry> read = MacroCatalogEntry::Create(macro->catalog, macro->schema, *read_info);
		for (idx_t copies = 0; copies < 3; copies++) {
			result.push_back(stored(read->Cast<MacroCatalogEntry>()));
			read = read->Copy(context);
		}
		return result;
	};
	auto known = texts(*macro);
	auto others = texts(*other);
	return std::find_first_of(others.begin(), others.end(), known.begin(), known.end()) != others.end();
}

//! Drops an entry of the state the call begins with, fails unless the attached branch holds it as it was there
static void PlanDrop(Binder &binder, const DuckLakePickedCommit &commit, const CatalogEntry &created,
                     const QualifiedName &name, optional_ptr<CatalogEntry> entry,
                     vector<unique_ptr<LogicalOperator>> &steps) {
	if (!IsUnaltered(created, entry) && !IsSameMacro(binder.context, created, entry)) {
		auto text = commit.revert ? "%s %s was altered, replaced or dropped since%s"
		                          : "the attached branch does not hold %s %s as it was before that snapshot%s";
		DuckLakeTransaction::ThrowCannotCherryPick(
		    commit.revert ? commit.Last() : commit,
		    StringUtil::Format(text, StringUtil::Lower(CatalogTypeToString(created.type)), created.name,
		                       entry && entry->oid != created.oid ? ", another entry has its name" : ""));
	}
	auto drop = make_uniq<DropInfo>();
	drop->type = created.type;
	drop->SetQualifiedName(name);
	PlanEntryStep(binder, created, make_uniq<LogicalDrop>(std::move(drop)), steps);
}

//! The view or macro in the place of another one in a state of the catalog
static optional_ptr<CatalogEntry> FindEntry(DuckLakeCatalogSet &entries, const CatalogEntry &entry) {
	auto schema = entries.GetEntryById(entry.ParentSchema().Cast<DuckLakeSchemaEntry>().GetSchemaId());
	return schema ? schema->Cast<DuckLakeSchemaEntry>().GetCatalogSet(entry.type).GetEntry(entry.name) : nullptr;
}

//! The drops of the views or macros that are gone or altered in the state the call leaves
template <class ENTRIES>
static void PlanEntryDrops(Binder &binder, const DuckLakePickedCommit &commit, DuckLakeCatalogSet &previous,
                           const ENTRIES &entries, vector<unique_ptr<LogicalOperator>> &steps) {
	for (auto &entry : entries) {
		auto &after = entry.second.get();
		auto before = FindEntry(previous, after);
		// one commit goes by the id, a range can have made the entry anew as it was
		auto other = commit.range.empty() ? previous.GetEntryById(entry.first) : before;
		if (after.type == CatalogType::TABLE_ENTRY || IsUnaltered(after, other) ||
		    (other && IsSameMacro(binder.context, *other, after))) {
			continue;
		}
		auto name = after.ParentSchema().GetQualifiedName(after.name);
		auto now = Catalog::GetEntry(binder.context, EntryLookupInfo(after.type, name), OnEntryNotFound::RETURN_NULL);
		// a macro that a table calls can be replaced and not dropped, so the drop of a replaced one is left out
		vector<unique_ptr<LogicalOperator>> left_out;
		bool replaced = after.type != CatalogType::VIEW_ENTRY && before;
		PlanDrop(binder, commit, after, name, now, replaced ? left_out : steps);
	}
}

//! Creates the schemas, views or macros that are new or altered in the state the call leaves
template <class ENTRIES>
static void PlanEntryCreates(Binder &binder, DuckLakePickedCommit &commit, const ENTRIES &previous,
                             DuckLakeCatalogSet &entries, vector<unique_ptr<LogicalOperator>> &steps) {
	for (auto &entry : previous) {
		CatalogEntry &before = entry.second.get();
		auto after = before.type == CatalogType::SCHEMA_ENTRY ? nullptr : FindEntry(entries, before);
		auto other = commit.range.empty() || !after ? entries.GetEntryById(entry.first) : after;
		if (before.type == CatalogType::TABLE_ENTRY || IsUnaltered(before, other) ||
		    IsSameMacro(binder.context, before, other)) {
			continue;
		}
		auto type = LogicalOperatorType::LOGICAL_CREATE_MACRO;
		auto view = dynamic_cast<DuckLakeViewEntry *>(&before);
		auto info = view ? view->CopyUnbound()->GetInfo() : before.GetInfo()->Copy();
		if (!commit.revert && before.type != CatalogType::SCHEMA_ENTRY && !entries.GetEntryById(entry.first)) {
			commit.new_entries.push_back(info->Copy());
		}
		if (view) {
			// the parse refuses a view of another dialect, the query stays as it is stored
			type = LogicalOperatorType::LOGICAL_CREATE_VIEW;
			info->Cast<CreateViewInfo>().query.reset();
			info->Cast<CreateViewInfo>().sql = view->GetQuerySQL();
		} else if (before.type == CatalogType::SCHEMA_ENTRY) {
			type = LogicalOperatorType::LOGICAL_CREATE_SCHEMA;
			info->SetQualifiedName(before.Cast<SchemaCatalogEntry>().GetQualifiedName(Identifier()));
		} else if (DuckLakeSchemaEntry::IsIncomplete(before)) {
			auto text = commit.revert ? "macro %s had an implementation before it that DuckDB cannot call"
			                          : "macro %s has an implementation that DuckDB cannot call";
			DuckLakeTransaction::ThrowCannotCherryPick(commit, StringUtil::Format(text, before.name));
		}
		bool replaces = type == LogicalOperatorType::LOGICAL_CREATE_MACRO && after;
		info->on_conflict = replaces ? OnCreateConflict::REPLACE_ON_CONFLICT : OnCreateConflict::ERROR_ON_CONFLICT;
		PlanEntryStep(binder, before, make_uniq<LogicalCreate>(type, std::move(info)), steps);
	}
}

//! The drops of the schemas that are gone in the state the call leaves, fails for one that holds more than it did
static void PlanSchemaDrops(Binder &binder, const DuckLakePickedCommit &commit, DuckLakeCatalogSet &previous,
                            DuckLakeCatalogSet &entries, vector<unique_ptr<LogicalOperator>> &steps) {
	// a schema that stands in another one has the higher id
	auto &schemas = entries.GetSchemaIdMap();
	for (auto entry = schemas.rbegin(); entry != schemas.rend(); entry++) {
		if (previous.GetEntryById(entry->first)) {
			continue;
		}
		auto &after = entry->second.get();
		auto name = after.GetQualifiedName(Identifier()).Parent();
		auto schema = after.ParentCatalog().GetSchema(binder.context, EntryLookupInfo(after.type, name),
		                                              OnEntryNotFound::RETURN_NULL);
		PlanDrop(binder, commit, after, name, schema.get(), steps);
		for (auto type : {CatalogType::SCHEMA_ENTRY, CatalogType::TABLE_ENTRY, CatalogType::MACRO_ENTRY,
		                  CatalogType::TABLE_MACRO_ENTRY}) {
			// the drops ahead of this one asked for each entry that stood in it, so its name is enough
			identifier_set_t left;
			after.Scan(type, [&](CatalogEntry &held) { left.insert(held.name); });
			schema->Scan(binder.context, type, [&](CatalogEntry &held) {
				if (left.count(held.name) == 0) {
					auto text = commit.revert ? "%s created schema %s, which holds %s %s"
					                          : "%s dropped schema %s, which holds %s %s on the attached branch";
					DuckLakeTransaction::ThrowCannotCherryPick(
					    commit, StringUtil::Format(text, CommitText(commit), after.name,
					                               StringUtil::Lower(CatalogTypeToString(held.type)), held.name));
				}
			});
		}
	}
}

//! The steps that run or undo what a commit did beside its rows, fails unless all stands where they begin
static vector<unique_ptr<LogicalOperator>> PlanAlters(Binder &binder, DuckLakeTransaction &transaction,
                                                      DuckLakePickedCommit &commit, const DuckLakeSnapshot &previous,
                                                      vector<unique_ptr<LogicalOperator>> &key_steps,
                                                      vector<pair<TableIndex, FieldIndex>> &drops) {
	if (commit.snapshot.snapshot_id == 0) {
		DuckLakeTransaction::ThrowCannotCherryPick(commit, "it created the DuckLake");
	}
	auto &catalog = transaction.GetCatalog();
	// the schema cache of the attach holds the tables of its own chain alone
	auto tables_from = catalog.LoadSchemaForSnapshot(transaction, previous, commit.chain);
	auto tables_to = catalog.LoadSchemaForSnapshot(transaction, commit.Last().snapshot, commit.chain);
	if (commit.revert) {
		std::swap(tables_from, tables_to);
		for (auto &entry : tables_to->GetTableIdMap()) {
			// a dropped table is told first, one that a range created and dropped again stands in neither state
			auto &before = entry.second.get();
			if (before.type == CatalogType::TABLE_ENTRY && !tables_from->GetEntryById(entry.first)) {
				auto text = "%s dropped table %s, CREATE TABLE .. AS FROM .. AT (VERSION => %d) writes its rows again";
				DuckLakeTransaction::ThrowCannotCherryPick(
				    commit, StringUtil::Format(text, CommitText(commit), before.name, previous.snapshot_id));
			}
		}
	}
	string refusal;
	// a kind of ALTER that the call does not take is told for every table ahead of how the attached branch stands
	map<string, pair<const_reference<DuckLakeTableEntry>, vector<unique_ptr<AlterInfo>>>> table_alters;
	// the name of each of these tables ahead of its ALTERs and behind them
	vector<pair<QualifiedName, QualifiedName>> names;
	// a renamed table is listed as a created one, so every table is compared
	for (auto &entry : tables_to->GetTableIdMap()) {
		auto &created = entry.second.get();
		if (!commit.revert && created.type == CatalogType::TABLE_ENTRY && !tables_from->GetEntryById(entry.first)) {
			DuckLakeTransaction::ThrowCannotCherryPick(
			    commit, StringUtil::Format("%s created table %s, which a cherry pick does not take yet",
			                               CommitText(commit), created.name));
		}
	}
	for (auto &entry : tables_from->GetTableIdMap()) {
		if (entry.second.get().type != CatalogType::TABLE_ENTRY) {
			continue;
		}
		auto &from = entry.second.get().Cast<DuckLakeTableEntry>();
		auto name = from.ParentSchema().GetQualifiedName(from.name);
		auto to = tables_to->GetEntryById(entry.first);
		if (!to) {
			// a table that goes has no name behind the ALTERs and waits for no other, so a renamed one can take its own
			names.emplace_back(name, Identifier(""));
			table_alters.try_emplace(name.ToString(), from, vector<unique_ptr<AlterInfo>>());
			drops.emplace_back(entry.first, FieldIndex());
			continue;
		}
		auto alters = GetAlters(commit, from, to->Cast<DuckLakeTableEntry>(), refusal);
		if (!refusal.empty()) {
			DuckLakeTransaction::ThrowCannotCherryPick(commit, refusal);
		}
		for (auto &column_id : from.GetNewFields(to->Cast<DuckLakeTableEntry>())) {
			drops.emplace_back(entry.first, column_id);
		}
		// a table that the commit left as it was needs no ALTER
		if (!alters.empty()) {
			names.emplace_back(name, name.WithName(to->name));
			table_alters.try_emplace(name.ToString(), from, std::move(alters));
		}
	}
	// no ALTER is named where a DROP would be the next one to type, nor for a range, whose rows it leaves
	auto gone = [&](const auto &entries) {
		return std::any_of(entries.begin(), entries.end(),
		                   [&](const auto &entry) { return !tables_to->GetEntryById(entry.first); });
	};
	bool no_alter = !commit.range.empty() || !drops.empty() || gone(tables_from->GetTableIdMap()) ||
	                gone(tables_from->GetMacroIdMap()) || gone(tables_from->GetSchemaIdMap());
	if (!OrderRenames(names)) {
		auto call = commit.revert ? "revert does not undo yet" : "cherry pick does not take yet";
		auto alter = commit.revert && !no_alter ? ", ALTER TABLE .. RENAME TO does by way of a third name" : "";
		DuckLakeTransaction::ThrowCannotCherryPick(
		    commit, StringUtil::Format("%s exchanged table names, which a %s%s", CommitText(commit), call, alter));
	}
	vector<unique_ptr<LogicalOperator>> steps;
	// a renamed table can take its name from a view
	PlanEntryDrops(binder, commit, *tables_to, tables_from->GetTableIdMap(), steps);
	for (auto &name : names) {
		auto &entry = table_alters.at(name.first.ToString());
		auto &from = entry.first.get();
		auto &table = GetAttachedTable(transaction, commit, from.GetTableId());
		auto after = tables_to->GetEntryById(from.GetTableId());
		map<string, string> own_alters;
		for (auto &own : GetAlters(commit, table, from, refusal, true)) {
			own_alters[own->Copy()->ToString()] = own->GetQualifiedName().Name().GetIdentifierName() + " of ";
		}
		if (after && !own_alters.empty()) {
			entry.second.clear();
			for (auto &alter : GetAlters(commit, table, after->Cast<DuckLakeTableEntry>(), refusal, true)) {
				// what the branch altered stays, the statement that takes it back is the same for both states
				if (own_alters.erase(alter->Copy()->ToString()) == 0) {
					entry.second.push_back(std::move(alter));
				}
			}
		}
		// a pick finds the table by its id under any name, as its rows do, unless it renames or drops the table
		bool renames = name.first.Name().GetIdentifierName() != name.second.Name().GetIdentifierName();
		if (!own_alters.empty() || !refusal.empty()) {
			auto what = StringUtil::Format("%stable %s", refusal.empty() ? own_alters.begin()->second : "", table.name);
			auto reason = StringUtil::Format("%s was altered since, undo that first%s", what,
			                                 no_alter ? "" : " or alter the table by a statement");
			if (!commit.revert) {
				reason = "the attached branch does not hold " + what + " as it was before that snapshot";
			}
			if (!commit.revert && renames && table.name.GetIdentifierName() != from.name.GetIdentifierName()) {
				reason = StringUtil::Format("table %s has the name %s on the attached branch", from.name, table.name);
			}
			DuckLakeTransaction::ThrowCannotCherryPick(commit.revert ? commit.Last() : commit, reason);
		}
		if (!after) {
			PlanDrop(binder, commit, from, name.first, &table, steps);
			continue;
		}
		for (auto &alter : entry.second) {
			alter->SetQualifiedName(table.ParentSchema().GetQualifiedName(table.name));
			auto remove = dynamic_cast<RemoveColumnInfo *>(alter.get());
			auto change_type = dynamic_cast<ChangeColumnTypeInfo *>(alter.get());
			bool alters_field =
			    dynamic_cast<RemoveFieldInfo *>(alter.get()) || dynamic_cast<RenameFieldInfo *>(alter.get());
			if (remove || change_type || alters_field || dynamic_cast<DropNotNullInfo *>(alter.get())) {
				// the rows go into a copy with the new types and fields, without the NOT NULL that goes
				DropNotNullInfo open_column(alter->GetAlterEntryData(), {alter->GetColumnName()});
				auto &open_alter = remove ? open_column : *alter;
				auto &open_table = commit.open_tables[table.GetTableId()];
				for (; change_type && change_type->column_path.size() > 1; change_type->column_path.pop_back()) {
					// a statement casts the whole column, its type names the fields it has now
					auto &path = change_type->column_path;
					auto &type = change_type->target_type;
					auto &holder = (open_table ? *open_table : table).GetFieldId({path.begin(), path.end() - 1});
					child_list_t<LogicalType> types;
					for (auto &child : holder.Children()) {
						types.emplace_back(child->Name(), child->Name() == path.back() ? type : child->Type());
					}
					type = LogicalType::ConstructNestedType(holder.Type(), std::move(types));
					change_type->expression = make_uniq<CastExpression>(type, make_uniq<ColumnRefExpression>(path[0]));
				}
				auto opened = (open_table ? *open_table : table).Alter(binder.context, transaction, open_alter);
				if (opened) {
					open_table = unique_ptr_cast<CatalogEntry, DuckLakeTableEntry>(std::move(opened));
					if (open_table->StartsPartitionSpec()) {
						// the ALTER numbers the buckets of the new type anew, the files of the call go into none
						open_table->SetPartitionData(nullptr);
					}
				}
				if (change_type || alters_field) {
					// a sort key can bind for the old type alone, so the rows are written in the order they come
					open_table->SetSortData(nullptr);
				}
				if (change_type) {
					auto &to = tables_to->GetEntryById(table.GetTableId())->Cast<DuckLakeTableEntry>();
					for (auto &field : open_table->GetChangedFields().new_fields) {
						auto field_id = field.column_info.id;
						// an initial default that came by way of another type can differ from one that is cast once
						if (!Value::NotDistinctFrom(open_table->GetFieldId(field_id)->GetColumnData().initial_default,
						                            to.GetFieldId(field_id)->GetColumnData().initial_default)) {
							DuckLakeTransaction::ThrowCannotCherryPick(
							    commit, StringUtil::Format("%s changed the type of column %s of table %s by way of "
							                               "another one, which a cherry pick does not take yet",
							                               CommitText(commit), alter->GetColumnName(), table.name));
						}
					}
				}
			}
			auto partitioned_by = dynamic_cast<SetPartitionedByInfo *>(alter.get());
			auto sorted_by = dynamic_cast<SetSortedByInfo *>(alter.get());
			// a key can need the new type, and no key or field is altered beside rows that the transaction inlined
			auto &target = change_type || partitioned_by || sorted_by || alters_field ? key_steps : steps;
			target.push_back(
			    PlanStepResult(binder, table, make_uniq<LogicalAlter>(std::move(alter)), DConstants::INVALID_INDEX));
		}
		// an ALTER returns no row, the table has one in the answer all the same
		steps.push_back(PlanStepResult(binder, table, make_uniq<LogicalDummyScan>(binder.GenerateTableIndex()),
		                               DConstants::INVALID_INDEX));
	}
	PlanEntryDrops(binder, commit, *tables_to, tables_from->GetMacroIdMap(), steps);
	PlanSchemaDrops(binder, commit, *tables_to, *tables_from, steps);
	PlanEntryCreates(binder, commit, tables_to->GetSchemaIdMap(), *tables_from, steps);
	PlanEntryCreates(binder, commit, tables_to->GetMacroIdMap(), *tables_from, steps);
	// a view can take its name from a view or a table that goes
	PlanEntryCreates(binder, commit, tables_to->GetTableIdMap(), *tables_from, steps);
	return steps;
}

//! The changes a commit lists, fails for a change of another kind and in a range for none
static SnapshotChangeInformation GetPickedChanges(const DuckLakePickedCommit &commit, bool range) {
	if (range && commit.changes_made.empty()) {
		// DuckDB 1.3 listed no change for rows it inlined, a merge lists none for the creation of a branch it copies
		DuckLakeTransaction::ThrowCannotCherryPick(commit, "its change list is empty");
	}
	string other_change;
	if (SnapshotChangeInformation::FindChangeNotPicked(commit.changes_made, true, true, other_change,
	                                                   !commit.revert || range)) {
		string reason = "only inserts, updates and deletes of rows and schema changes are picked";
		if (commit.revert && StringUtil::StartsWith(other_change, "dropped_table:")) {
			reason = StringUtil::Format("CREATE TABLE .. AS FROM .. AT (VERSION => %d) writes its rows again",
			                            commit.snapshot.snapshot_id - 1);
		} else if (commit.revert) {
			reason = "only inserts, updates and deletes of rows and schema changes are reverted";
		}
		DuckLakeTransaction::ThrowCannotCherryPick(
		    commit, StringUtil::Format("it holds the change %s, %s", other_change, reason));
	}
	return SnapshotChangeInformation::ParseChangesMade(commit.changes_made);
}

//! Adds the tables a commit inserted into and deleted from, fails for inlined rows that a flush can move meanwhile
static void AddPickedTables(DuckLakeTransaction &transaction, const DuckLakePickedCommit &commit,
                            const SnapshotChangeInformation &changes, set<TableIndex> &inserted_tables,
                            set<TableIndex> &tables_inserted_inlined, set<TableIndex> &deleted_tables) {
	string other_change;
	if (transaction.GetMetadataManager().CommitsEachStatement() &&
	    SnapshotChangeInformation::FindChangeNotPicked(commit.changes_made, false, true, other_change, true)) {
		// a flush between two reads of the call moves the inlined rows of the commit
		DuckLakeTransaction::ThrowCannotCherryPick(
		    commit, StringUtil::Format("it holds the change %s, a commit with inlined rows is not %s on this "
		                               "metadata catalog yet",
		                               other_change, commit.revert ? "reverted" : "picked"));
	}
	// a commit writes and removes rows of a table in data files, inlined or both
	inserted_tables.insert(changes.inserted_tables.begin(), changes.inserted_tables.end());
	inserted_tables.insert(changes.tables_inserted_inlined.begin(), changes.tables_inserted_inlined.end());
	tables_inserted_inlined.insert(changes.tables_inserted_inlined.begin(), changes.tables_inserted_inlined.end());
	deleted_tables.insert(changes.tables_deleted_from.begin(), changes.tables_deleted_from.end());
	deleted_tables.insert(changes.tables_deleted_inlined.begin(), changes.tables_deleted_inlined.end());
}

//! Reads the bound commit, with an end its range, and plans the steps that write or undo the changes, or refuses it
static unique_ptr<LogicalOperator> PlanPickedCommit(ClientContext &context, Binder &binder,
                                                    DuckLakeTransaction &transaction,
                                                    const shared_ptr<DuckLakePickedCommit> &commit,
                                                    optional_idx end_snapshot_id) {
	transaction.ReadPickedCommit(*commit, end_snapshot_id);
	auto changes = GetPickedChanges(*commit, !commit->range.empty());
	// the state ahead of the commit is read by the number of its snapshot alone
	auto previous = commit->snapshot;
	previous.snapshot_id--;
	// what the commit did beside its rows is told ahead of what holds them back
	vector<unique_ptr<LogicalOperator>> alter_steps;
	vector<unique_ptr<LogicalOperator>> steps;
	// each column or field that goes with its table, a table that goes without one
	vector<pair<TableIndex, FieldIndex>> drops;
	string other_change;
	bool alters = SnapshotChangeInformation::FindChangeNotPicked(commit->changes_made, true, false, other_change);
	// a change that no call takes is told ahead of what the two ends of the range say
	vector<SnapshotChangeInformation> range_changes;
	for (auto &later : commit->range) {
		range_changes.push_back(GetPickedChanges(later, true));
		alters |= SnapshotChangeInformation::FindChangeNotPicked(later.changes_made, true, false, other_change);
		auto &altered_tables = range_changes.back().altered_tables;
		changes.altered_tables.insert(altered_tables.begin(), altered_tables.end());
	}
	if (alters) {
		alter_steps = PlanAlters(binder, transaction, *commit, previous, steps, drops);
		commit->runs_alters = !alter_steps.empty();
	}
	// the tables of a range are those of its commits, in the order of their ids
	set<TableIndex> inserted_tables;
	set<TableIndex> tables_inserted_inlined;
	set<TableIndex> deleted_tables;
	AddPickedTables(transaction, *commit, changes, inserted_tables, tables_inserted_inlined, deleted_tables);
	for (idx_t i = 0; i < range_changes.size(); i++) {
		auto &later_changes = range_changes[i];
		AddPickedTables(transaction, commit->range[i], later_changes, inserted_tables, tables_inserted_inlined,
		                deleted_tables);
		changes.tables_deleted_inlined.merge(later_changes.tables_deleted_inlined);
		changes.dropped_tables.merge(later_changes.dropped_tables);
	}
	// a revert removes the rows the commit inserted and writes the rows it deleted
	auto &written_tables = commit->revert ? deleted_tables : inserted_tables;
	auto &removed_tables = commit->revert ? inserted_tables : deleted_tables;
	auto tables = inserted_tables;
	tables.insert(deleted_tables.begin(), deleted_tables.end());
	for (auto &table_id : changes.dropped_tables) {
		// the rows of a dropped table went with it, a reverted range that holds one created it too
		tables.erase(table_id);
	}
	if (tables.empty() && alter_steps.empty()) {
		ThrowChangedNoRows(*commit);
	}
	// a table that is gone or has other columns is named ahead of one whose entry lacks an inlined data table
	vector<reference<DuckLakeTableEntry>> entries;
	// a reverted range can alter a table between its commits
	auto &columns_at = commit->revert ? commit->Last().snapshot : commit->snapshot;
	for (auto &table_id : tables) {
		// the rows of a table that a pick alters are written to the columns it had ahead of the commit
		bool altered = !commit->revert && changes.altered_tables.count(table_id) > 0;
		auto &table = GetPickedTable(transaction, *commit, table_id, altered ? previous : columns_at);
		// a pick reads and writes rows of a changed type through the copy, the table itself has the old type
		auto &open_table = commit->open_tables[table_id];
		bool uses_copy = !commit->revert && open_table && open_table->GetTypes() != table.GetTypes();
		entries.push_back(uses_copy ? *open_table : table);
	}
	// the steps of a table run one after the other, as the members of an ordered union
	for (auto &drop : drops) {
		steps.push_back(PlanDropCheck(context, binder, transaction, commit, inserted_tables, drop.first, drop.second));
	}
	for (auto &entry : entries) {
		auto &table = entry.get();
		auto table_id = table.GetTableId();
		CheckNotCompacted(*commit, table);
		bool inserts_inlined = tables_inserted_inlined.count(table_id) > 0;
		if (commit->revert && (inserts_inlined || changes.tables_deleted_inlined.count(table_id) > 0)) {
			// the scans of a pick list the inlined data tables of its chain themselves
			CheckInlinedDataTables(transaction, *commit, table);
		}
		// each commit of a range is asked by its own list
		for (auto id = commit->snapshot.snapshot_id; id <= commit->Last().snapshot.snapshot_id; id++) {
			auto own = SnapshotChangeInformation::ParseChangesMade(commit->At(id).changes_made);
			if (own.tables_inserted_inlined.count(table_id) > 0 || own.tables_deleted_inlined.count(table_id) > 0) {
				CheckInlinedRowsKept(transaction, commit->At(id), table, true);
			} else if (commit->revert &&
			           (own.inserted_tables.count(table_id) > 0 || own.tables_deleted_from.count(table_id) > 0)) {
				CheckInlinedRowsKept(transaction, commit->At(id), table, false);
			}
		}
		PlanPickedTable(context, binder, transaction, commit, table, written_tables.count(table_id) > 0,
		                !commit->revert && inserts_inlined, removed_tables.count(table_id) > 0, steps);
	}
	// the rows are planned for the tables ahead of the other ALTERs, so those run behind them
	for (auto &alter_step : alter_steps) {
		steps.push_back(std::move(alter_step));
	}
	return binder.UnionOperators(std::move(steps), CherryPickStepTypes().size());
}

//! Binds the commit of a cherry pick or a revert behind the gates of its function and plans its steps
static unique_ptr<LogicalOperator> BindPick(ClientContext &context, TableFunctionBindInput &input,
                                            TableIndex bind_index, vector<Identifier> &return_names,
                                            DuckLakeCatalog &catalog, const string &branch_name, const Value &snapshot,
                                            bool revert) {
	DuckLakeTableFunctionUtil::VerifySnapshotIdentifier(snapshot);
	auto snapshot_id = snapshot.DefaultCastAs(LogicalType::UBIGINT).GetValue<idx_t>();
	auto &transaction = DuckLakeTransaction::Get(context, catalog);
	auto end_snapshot_id = DuckLakeTableFunctionUtil::GetSnapshotIdOption(input, "end_snapshot");
	if (end_snapshot_id.IsValid() && end_snapshot_id.GetIndex() < snapshot_id) {
		throw BinderException("The end_snapshot option must not be less than snapshot_id.");
	}
	auto commit = transaction.BindPickedCommit(branch_name, snapshot_id, revert);
	unique_ptr<LogicalOperator> child;
	try {
		child = PlanPickedCommit(context, *input.binder, transaction, commit, end_snapshot_id);
	} catch (InvalidInputException &) {
		// a refusal rests on rows read behind the source, a drop, a reset, a merge or an expiry since is told first
		transaction.CheckPickedSource(*commit);
		throw;
	} catch (CatalogException &) {
		// so does a type that the copy of a table does not take
		transaction.CheckPickedSource(*commit);
		throw;
	}
	return_names = {"schema_name", "table_name", "rows_inserted", "rows_updated", "rows_deleted"};
	auto pick = make_uniq<DuckLakeLogicalCherryPick>(bind_index, catalog, std::move(commit));
	pick->SetChild(std::move(child));
	return std::move(pick);
}

//! Refuses a cherry pick or a revert where the metadata catalog in use reads at READ COMMITTED
static void RefuseReadCommitted(ClientContext &context, DuckLakeCatalog &catalog, const char *feature,
                                const char *operation) {
	auto &transaction = DuckLakeTransaction::Get(context, catalog);
	if (transaction.GetMetadataManager().MetadataCatalogIsReadCommitted()) {
		// the read of the commit is several statements there, each reads the rows of its own moment
		throw NotImplementedException("A DuckLake whose metadata catalog reads at READ COMMITTED does not support "
		                              "%s yet: attach it with a METADATA_CATALOG of its own and no "
		                              "META_ISOLATION_LEVEL to %s",
		                              feature, operation);
	}
}

static unique_ptr<LogicalOperator> CherryPickBind(ClientContext &context, TableFunctionBindInput &input,
                                                  TableIndex bind_index, vector<Identifier> &return_names) {
	auto &catalog = DuckLakeTableFunctionUtil::GetBranchCatalog(
	    context, input, DatabaseModificationType::INSERT_DATA | DatabaseModificationType::DELETE_DATA);
	RefuseReadCommitted(context, catalog, "cherry picking", "cherry pick");
	auto branch_name = DuckLakeTableFunctionUtil::NameFromInput(input.inputs[1], "Branch");
	return BindPick(context, input, bind_index, return_names, catalog, branch_name, input.inputs[2], false);
}

static unique_ptr<LogicalOperator> RevertBind(ClientContext &context, TableFunctionBindInput &input,
                                              TableIndex bind_index, vector<Identifier> &return_names) {
	auto &catalog = DuckLakeTableFunctionUtil::GetBranchCatalog(
	    context, input, DatabaseModificationType::INSERT_DATA | DatabaseModificationType::DELETE_DATA,
	    "reverting snapshots");
	RefuseReadCommitted(context, catalog, "reverting snapshots", "revert");
	if (catalog.OnBranch()) {
		// a revert reads its commit in the lineage of main alone
		catalog.ThrowUnsupportedOnBranch("reverting snapshots");
	}
	return BindPick(context, input, bind_index, return_names, catalog, string(), input.inputs[1], true);
}

DuckLakeCherryPickFunction::DuckLakeCherryPickFunction()
    : TableFunction("ducklake_cherry_pick",
                    FunctionSignature()
                        .AddPositionalOnly("catalog", LogicalType::VARCHAR)
                        .AddPositionalOnly("branch_name", LogicalType::VARCHAR)
                        .AddPositionalOnly("snapshot_id", LogicalType::BIGINT),
                    nullptr, nullptr, nullptr) {
	bind_operator = CherryPickBind;
	GetSignature().WithTypedKwargs("options",
	                               [&](TypedKwargs &options) { options.Add("end_snapshot", LogicalType::BIGINT); });
}

DuckLakeRevertFunction::DuckLakeRevertFunction()
    : TableFunction("ducklake_revert",
                    FunctionSignature()
                        .AddPositionalOnly("catalog", LogicalType::VARCHAR)
                        .AddPositionalOnly("snapshot_id", LogicalType::BIGINT),
                    nullptr, nullptr, nullptr) {
	bind_operator = RevertBind;
	GetSignature().WithTypedKwargs("options",
	                               [&](TypedKwargs &options) { options.Add("end_snapshot", LogicalType::BIGINT); });
}

} // namespace duckdb
