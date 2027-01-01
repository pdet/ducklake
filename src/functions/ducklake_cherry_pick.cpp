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
#include "duckdb/common/algorithm.hpp"
#include "duckdb/common/multi_file/multi_file_function.hpp"
#include "duckdb/execution/operator/scan/physical_column_data_scan.hpp"
#include "duckdb/execution/physical_plan_generator.hpp"
#include "duckdb/parallel/meta_pipeline.hpp"
#include "duckdb/parser/parsed_data/alter_table_info.hpp"
#include "duckdb/parser/parsed_data/comment_on_column_info.hpp"
#include "duckdb/planner/binder.hpp"
#include "duckdb/planner/expression/bound_columnref_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_constant_expression.hpp"
#include "duckdb/planner/expression/bound_operator_expression.hpp"
#include "duckdb/planner/expression_binder.hpp"
#include "duckdb/planner/operator/logical_alter.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_cross_product.hpp"
#include "duckdb/planner/operator/logical_delete.hpp"
#include "duckdb/planner/operator/logical_dummy_scan.hpp"
#include "duckdb/planner/operator/logical_extension_operator.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_insert.hpp"
#include "duckdb/planner/operator/logical_limit.hpp"
#include "duckdb/planner/operator/logical_order.hpp"
#include "duckdb/planner/operator/logical_projection.hpp"

namespace duckdb {

//! The row a pick or a revert returns for a table of the picked commit
static vector<LogicalType> CherryPickResultTypes() {
	return {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::BIGINT, LogicalType::BIGINT, LogicalType::BIGINT};
}

//! The columns of that row that count the rows a pick or a revert inserted, updated and deleted
static constexpr idx_t ROWS_INSERTED_COLUMN = 2;
static constexpr idx_t ROWS_UPDATED_COLUMN = 3;
static constexpr idx_t ROWS_DELETED_COLUMN = 4;
//! The column behind them in the row of a step, the count of the removed rows that the check of the table let land
static constexpr idx_t ROWS_CHECKED_COLUMN = 5;
//! The last column of that row, the id of the table
static constexpr idx_t TABLE_ID_COLUMN = 6;

//! The row a step of a pick or a revert returns for its table
static vector<LogicalType> CherryPickStepTypes() {
	auto types = CherryPickResultTypes();
	types.push_back(LogicalType::BIGINT);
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
	//! One row per table of the picked commit
	vector<vector<Value>> rows;
};

class DuckLakeCherryPickSourceState : public GlobalSourceState {
public:
	idx_t offset = 0;
};

//! Collects the rows of the tables of a pick or a revert, fails where a delete missed a checked row, then records it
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
			// the steps of a table return a row each, the counts follow the names of the schema and the table
			auto table_row = std::find_if(rows.begin(), rows.end(), [&](const vector<Value> &other) {
				return other[0] == row[0] && other[1] == row[1];
			});
			if (table_row == rows.end()) {
				rows.push_back(std::move(row));
				continue;
			}
			for (idx_t col_idx = ROWS_INSERTED_COLUMN; col_idx < TABLE_ID_COLUMN; col_idx++) {
				auto count = (*table_row)[col_idx].GetValue<idx_t>() + row[col_idx].GetValue<idx_t>();
				(*table_row)[col_idx] = Value::BIGINT(NumericCast<int64_t>(count));
			}
		}
		return SinkResultType::NEED_MORE_INPUT;
	}

	SinkFinalizeType Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
	                          OperatorSinkFinalizeInput &input) const override {
		auto &rows = input.global_state.Cast<DuckLakeCherryPickGlobalState>().rows;
		auto call = commit;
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
			if (row[ROWS_INSERTED_COLUMN].GetValue<idx_t>() > 0) {
				call.inserted_tables.insert(TableIndex(row[TABLE_ID_COLUMN].GetValue<idx_t>()));
			}
			row.resize(ROWS_CHECKED_COLUMN);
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
			if (!commit.answers.empty()) {
				DuckLakeTransaction::ThrowCannotCherryPick(commit,
				                                           "the answers in resolve_tables leave none of its changes");
			}
			ThrowChangedNoRows(commit);
		}
		transaction.AddPickedCommit(call);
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
			throw BinderException("%s: stands alone in its statement where it %s an ALTER", commit.FunctionName(),
			                      commit.revert ? "undoes" : "picks");
		}
		// the steps write as they run, so the transaction commits only once the sink has recorded the call
		DuckLakeTransaction::Get(current.GetClientContext(), catalog).BeginPick(commit);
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
	//! The count of the removed rows that land
	idx_t row_count = 0;
	//! The lowest row id that a transaction numbered for itself among the removed rows of the first such commit
	optional_idx local_row;
	idx_t local_snapshot = 0;
	//! The lowest row id that the attached branch does not hold as the commit did among those of the first such commit
	optional_idx refused_row;
	idx_t refused_snapshot = 0;
	bool refused_row_held = false;
	bool refused_row_updated = false;
	//! Whether a row needed the answer of the call
	bool answer_taken = false;
	//! The snapshots of the rows the check looked for
	set<idx_t> found_snapshots;

	//! Whether a row of a commit stands ahead of the row kept so far, an earlier commit or a lower row id of the same
	static bool IsFirst(idx_t snapshot_id, idx_t row_id, idx_t kept_snapshot_id, const optional_idx &kept_row) {
		return !kept_row.IsValid() || make_pair(snapshot_id, row_id) < make_pair(kept_snapshot_id, kept_row.GetIndex());
	}
};

//! The answer for a table and the removed rows that land with it, which the check of the table collects
struct DuckLakeResolvedRows {
	DuckLakeResolvedRows(ClientContext &context, Catalog &catalog, DuckLakePickAnswer answer)
	    : catalog(catalog), answer(answer), row_ids(context, {LogicalType::BIGINT}) {
	}

	Catalog &catalog;
	DuckLakePickAnswer answer;
	//! Whether a revert can have brought a deleted row of the table back under another row id
	bool rows_returned = false;
	ColumnDataCollection row_ids;
};

//! Checks the rows the call removes from a table, counts those that land and collects them where it has an answer
class DuckLakeCherryPickCheck : public PhysicalOperator {
public:
	DuckLakeCherryPickCheck(PhysicalPlan &physical_plan, const vector<LogicalType> &types,
	                        shared_ptr<DuckLakePickedCommit> commit_p, string table_name_p,
	                        std::function<void(const set<idx_t> &)> found_rows_p,
	                        shared_ptr<DuckLakeResolvedRows> resolved_p, PhysicalOperator &child)
	    : PhysicalOperator(physical_plan, PhysicalOperatorType::EXTENSION, types, 1), commit(std::move(commit_p)),
	      table_name(std::move(table_name_p)), found_rows(std::move(found_rows_p)), resolved(std::move(resolved_p)) {
		children.push_back(child);
	}

	shared_ptr<DuckLakePickedCommit> commit;
	string table_name;
	//! Runs with the snapshots of the rows the child returns if any, unset where it returns the removed rows
	std::function<void(const set<idx_t> &)> found_rows;
	//! Set where the call has an answer for the table
	shared_ptr<DuckLakeResolvedRows> resolved;

public:
	SourceResultType GetDataInternal(ExecutionContext &context, DataChunk &chunk,
	                                 OperatorSourceInput &input) const override {
		auto &gstate = sink_state->Cast<DuckLakeCherryPickCheckState>();
		if (!found_rows) {
			chunk.data[0].Append(Value::BIGINT(NumericCast<int64_t>(gstate.row_count)));
			chunk.SetChildCardinality(1);
		}
		return SourceResultType::FINISHED;
	}

	bool IsSource() const override {
		return true;
	}

	SinkResultType Sink(ExecutionContext &context, DataChunk &chunk, OperatorSinkInput &input) const override {
		auto &gstate = input.global_state.Cast<DuckLakeCherryPickCheckState>();
		if (found_rows) {
			for (auto snapshot_id : chunk.data[0].Values<int64_t>()) {
				gstate.found_snapshots.insert(NumericCast<idx_t>(snapshot_id.GetValue()));
			}
			return SinkResultType::NEED_MORE_INPUT;
		}
		// a removed row by its row id, whether the attached branch holds it and its values, whether it was updated
		auto row_ids = chunk.data[0].Values<int64_t>();
		auto held = chunk.data[1].Values<bool>();
		auto same = chunk.data[2].Values<bool>();
		auto updated = chunk.data[3].Values<bool>();
		// and the snapshot of the commit that found it
		auto snapshot_ids = chunk.data[4].Values<int64_t>();
		SelectionVector landing(chunk.size());
		idx_t landing_count = 0;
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
			bool row_held = held[row_idx].GetValue();
			bool row_updated = updated[row_idx].GetValue();
			if (row_held && same[row_idx].GetValue()) {
				landing.set_index(landing_count++, row_idx);
				continue;
			}
			// the new version of a row the attached branch does not hold is not written, it could stand there twice
			bool removed = !row_updated && resolved && !resolved->rows_returned;
			if (resolved && (resolved->answer == DuckLakePickAnswer::PREFER_ATTACHED || row_held || removed)) {
				gstate.answer_taken = true;
				if (resolved->answer == DuckLakePickAnswer::PREFER_COMMIT && row_held) {
					landing.set_index(landing_count++, row_idx);
				}
				continue;
			}
			if (!DuckLakeCherryPickCheckState::IsFirst(snapshot_id, row_id, gstate.refused_snapshot,
			                                           gstate.refused_row)) {
				continue;
			}
			gstate.refused_row = row_id;
			gstate.refused_snapshot = snapshot_id;
			gstate.refused_row_held = row_held;
			gstate.refused_row_updated = row_updated;
		}
		gstate.row_count += landing_count;
		if (resolved && landing_count > 0) {
			DataChunk landing_rows;
			landing_rows.InitializeEmpty({LogicalType::BIGINT});
			landing_rows.ReferenceColumns(chunk, {0});
			landing_rows.Slice(landing, landing_count);
			resolved->row_ids.Append(landing_rows);
		}
		return SinkResultType::NEED_MORE_INPUT;
	}

	SinkFinalizeType Finalize(Pipeline &pipeline, Event &event, ClientContext &context,
	                          OperatorSinkFinalizeInput &input) const override {
		auto &gstate = input.global_state.Cast<DuckLakeCherryPickCheckState>();
		if (!gstate.found_snapshots.empty()) {
			found_rows(gstate.found_snapshots);
		}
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
			string not_settled;
			if (resolved) {
				not_settled = gstate.refused_row_updated ? " and prefer_commit does not bring back"
				                                         : ", a revert can have brought it back under another row id";
			}
			DuckLakeTransaction::ThrowCannotCherryPick(
			    commit->At(gstate.refused_snapshot),
			    StringUtil::Format("it %s row %d of table \"%s\", which the attached branch %s%s",
			                       gstate.refused_row_updated ? updated : removed, gstate.refused_row.GetIndex(),
			                       table_name, gstate.refused_row_held ? "holds with other values" : "does not hold",
			                       not_settled));
		}
		if (resolved && !gstate.answer_taken) {
			// a source that is gone since the bind is told first, its rows are gone as well
			DuckLakeTransaction::Get(context, resolved->catalog).CheckPickedSource(*commit);
			DuckLakeTransaction::ThrowCannotCherryPick(
			    *commit,
			    StringUtil::Format("resolve_tables has an answer for table \"%s\", which needs none, the attached "
			                       "branch holds the rows it updates and deletes as the commit found them",
			                       table_name));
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

//! The check of a table ahead of its writes, returns the count of the removed rows that land
class DuckLakeLogicalCherryPickCheck : public DuckLakeLogicalPickOperator {
public:
	DuckLakeLogicalCherryPickCheck(TableIndex table_index, shared_ptr<DuckLakePickedCommit> commit_p,
	                               string table_name_p, std::function<void(const set<idx_t> &)> found_rows_p,
	                               shared_ptr<DuckLakeResolvedRows> resolved_p)
	    : DuckLakeLogicalPickOperator(table_index, {LogicalType::BIGINT}), commit(std::move(commit_p)),
	      table_name(std::move(table_name_p)), found_rows(std::move(found_rows_p)), resolved(std::move(resolved_p)) {
	}

	shared_ptr<DuckLakePickedCommit> commit;
	string table_name;
	std::function<void(const set<idx_t> &)> found_rows;
	shared_ptr<DuckLakeResolvedRows> resolved;

public:
	PhysicalOperator &CreatePlan(ClientContext &context, PhysicalPlanGenerator &planner) override {
		auto &child = planner.CreatePlan(*children[0]);
		return planner.Make<DuckLakeCherryPickCheck>(types, commit, table_name, found_rows, resolved, child);
	}

	string GetName() const override {
		return commit->revert ? "DUCKLAKE_REVERT_CHECK" : "DUCKLAKE_CHERRY_PICK_CHECK";
	}
};

//! The scan of the rows that the check of a table collects, a LogicalColumnDataGet would be empty to the optimizer
class DuckLakeLogicalResolvedRows : public DuckLakeLogicalPickOperator {
public:
	DuckLakeLogicalResolvedRows(TableIndex table_index, shared_ptr<DuckLakeResolvedRows> resolved_p)
	    : DuckLakeLogicalPickOperator(table_index, {LogicalType::BIGINT}), resolved(std::move(resolved_p)) {
	}

	shared_ptr<DuckLakeResolvedRows> resolved;

public:
	PhysicalOperator &CreatePlan(ClientContext &context, PhysicalPlanGenerator &planner) override {
		return planner.Make<PhysicalColumnDataScan>(types, PhysicalOperatorType::COLUMN_DATA_SCAN,
		                                            estimated_cardinality, resolved->row_ids);
	}

	string GetName() const override {
		return "DUCKLAKE_CHERRY_PICK_RESOLVED_ROWS";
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
		    commit, StringUtil::Format("the columns of table \"%s\" on the attached branch are not the columns it had "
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

//! Fails where a flush by DuckDB 1.5 or older can have dropped inlined rows of the commit, it may not be listed
static void CheckInlinedRowsKept(DuckLakeTransaction &transaction, const DuckLakePickedCommit &commit) {
	auto changes = SnapshotChangeInformation::ParseChangesMade(commit.changes_made);
	// a pick takes the rows that a commit lists, a revert has to bring back every row
	if ((commit.revert || !changes.tables_inserted_inlined.empty() || !changes.tables_deleted_inlined.empty()) &&
	    transaction.GetMetadataManager().CanPrecedeOldFlush(commit)) {
		DuckLakeTransaction::ThrowCannotCherryPick(
		    commit, "a flush by DuckDB 1.5 or older can have dropped inlined rows that it changed");
	}
}

//! Fails where the entry of the table lacks an inlined data table of the transaction, its scans would miss the rows
static void CheckInlinedDataTables(DuckLakeTransaction &transaction, const DuckLakePickedCommit &commit,
                                   const DuckLakeTableEntry &table) {
	if (transaction.GetMetadataManager().CommitsEachStatement()) {
		// the registry lists the tables of later commits there and none that was dropped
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

//! The scan of the rows the commits of the call inserted or removed, or of the table at the snapshot of the last one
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
	if (commit.chain.BranchId() != transaction.GetCatalog().AttachedBranchId()) {
		// a table scan reads inlined rows only over the attached chain, which it takes when it is given none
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

//! A comparison of two values of one type as the binder binds it, with the collation of the type
static unique_ptr<Expression> CompareValues(ClientContext &context, Binder &binder, ExpressionType comparison,
                                            unique_ptr<Expression> left, unique_ptr<Expression> right) {
	ExpressionBinder expression_binder(binder, context);
	ErrorData error;
	auto result = expression_binder.CreateBoundComparison(comparison, std::move(left), std::move(right), error);
	if (!result) {
		error.Throw(); // LCOV_EXCL_LINE: the two sides of every comparison bound here have one type
	}
	return result;
}

//! A join of two scans on their row ids, and on a comparison of their snapshots where the snapshots are given
static unique_ptr<LogicalOperator> JoinRowIds(ClientContext &context, Binder &binder, JoinType join_type,
                                              unique_ptr<LogicalOperator> left, const Expression &left_row_id,
                                              unique_ptr<LogicalOperator> right, const Expression &right_row_id,
                                              optional_ptr<const Expression> left_snapshot = nullptr,
                                              optional_ptr<const Expression> right_snapshot = nullptr,
                                              ExpressionType snapshot_comparison = ExpressionType::COMPARE_EQUAL) {
	auto condition =
	    CompareValues(context, binder, ExpressionType::COMPARE_EQUAL, left_row_id.Copy(), right_row_id.Copy());
	if (left_snapshot || right_snapshot) {
		// the snapshots of both sides or of none, one given alone fails where the other is read
		vector<unique_ptr<Expression>> conditions;
		conditions.push_back(std::move(condition));
		conditions.push_back(
		    CompareValues(context, binder, snapshot_comparison, left_snapshot->Copy(), right_snapshot->Copy()));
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

//! The check whether the attached branch holds the rows the call removes from the table with the values of the commit
static unique_ptr<LogicalOperator> PlanPickedCheck(ClientContext &context, Binder &binder,
                                                   DuckLakeTransaction &transaction,
                                                   const shared_ptr<DuckLakePickedCommit> &commit,
                                                   DuckLakeTableEntry &table, bool writes_rows,
                                                   const shared_ptr<DuckLakeResolvedRows> &resolved) {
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
	auto check = make_uniq<DuckLakeLogicalCherryPickCheck>(binder.GenerateTableIndex(), commit,
	                                                       table.name.GetIdentifierName(), nullptr, resolved);
	check->SetChild(std::move(verdicts));
	return std::move(check);
}

//! The row ids of the rows the call removes from the table, with an answer of those that land
static unique_ptr<LogicalOperator> ScanRemovedRows(ClientContext &context, Binder &binder,
                                                   DuckLakeTransaction &transaction, const DuckLakePickedCommit &commit,
                                                   DuckLakeTableEntry &table, bool net_change,
                                                   const shared_ptr<DuckLakeResolvedRows> &resolved) {
	if (resolved) {
		return make_uniq<DuckLakeLogicalResolvedRows>(binder.GenerateTableIndex(), resolved);
	}
	return ScanPickedChanges(context, binder, transaction, commit, table, RemovedScan(commit), false, true, net_change);
}

//! The delete of the rows the call removes from the table, whole rows and versions of updated rows alike
static unique_ptr<LogicalOperator> PlanPickedDelete(ClientContext &context, Binder &binder,
                                                    DuckLakeTransaction &transaction,
                                                    const DuckLakePickedCommit &commit, DuckLakeTableEntry &table,
                                                    bool writes_rows,
                                                    const shared_ptr<DuckLakeResolvedRows> &resolved) {
	auto attached_rows = ScanAttachedRows(context, binder, table, false, table.GetRowIdColumns());
	auto removed_rows =
	    ScanRemovedRows(context, binder, transaction, commit, table, !commit.range.empty() && writes_rows, resolved);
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
                                                   DuckLakeTableEntry &table, bool updated_rows, bool row_ids,
                                                   const shared_ptr<DuckLakeResolvedRows> &resolved) {
	// the commit wrote rows of the table and removed rows of it, the scans of a range return its net change
	bool net_change = !commit.range.empty();
	auto written_rows =
	    ScanPickedChanges(context, binder, transaction, commit, table, WrittenScan(commit), true, true, net_change);
	auto written = ColumnRefs(*written_rows);
	auto removed_rows = ScanRemovedRows(context, binder, transaction, commit, table, net_change, resolved);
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

//! The rows of the first scan whose row ids stand among those of the second, or those whose row ids do not
static unique_ptr<LogicalOperator> FilterRowIds(ClientContext &context, Binder &binder, JoinType join_type,
                                                unique_ptr<LogicalOperator> rows,
                                                unique_ptr<LogicalOperator> other_rows) {
	auto row = ColumnRefs(*rows);
	auto other = ColumnRefs(*other_rows);
	return JoinRowIds(context, binder, join_type, std::move(rows), *row[0], std::move(other_rows), *other[0]);
}

//! The row ids of the rows each commit of a pick inserts or a revert brings back, each with the snapshot of its commit
static unique_ptr<LogicalOperator> ScanInsertedRows(ClientContext &context, Binder &binder,
                                                    DuckLakeTransaction &transaction,
                                                    const DuckLakePickedCommit &commit, DuckLakeTableEntry &table) {
	auto rows =
	    ScanPickedChanges(context, binder, transaction, commit, table, WrittenScan(commit), false, true, false, true);
	auto row = ColumnRefs(*rows);
	auto removed_rows =
	    ScanPickedChanges(context, binder, transaction, commit, table, RemovedScan(commit), false, true, false, true);
	auto removed = ColumnRefs(*removed_rows);
	// a row that the same commit removed and wrote is one it updated
	rows = JoinRowIds(context, binder, JoinType::ANTI, std::move(rows), *row[0], std::move(removed_rows), *removed[0],
	                  row[1].get(), removed[1].get());
	if (!commit.revert || commit.range.empty()) {
		return rows;
	}
	// a revert brings back no row that its range wrote itself
	return FilterRowIds(
	    context, binder, JoinType::SEMI, std::move(rows),
	    ScanPickedChanges(context, binder, transaction, commit, table, WrittenScan(commit), false, true, true));
}

//! The row ids of the rows that a snapshot inserted
static unique_ptr<LogicalOperator> ScanSnapshotInserts(ClientContext &context, Binder &binder,
                                                       DuckLakeTransaction &transaction,
                                                       const DuckLakePickedCommit &commit, DuckLakeTableEntry &table) {
	if (commit.revert || commit.chain.BranchId() != transaction.GetCatalog().AttachedBranchId()) {
		// a scan of the table reads the attached chain alone and no row that a snapshot deleted
		return ScanInsertedRows(context, binder, transaction, commit, table);
	}
	// a flush beside the pick can hide a row from a scan of insertions but not from a scan of the table
	auto rows = ScanPickedChanges(context, binder, transaction, commit, table, DuckLakeScanType::SCAN_TABLE, false,
	                              true, false, true);
	auto inserted_rows = make_uniq<LogicalFilter>(CompareValues(
	    context, binder, ExpressionType::COMPARE_EQUAL, std::move(ColumnRefs(*rows)[1]),
	    make_uniq<BoundConstantExpression>(Value::BIGINT(NumericCast<int64_t>(commit.snapshot.snapshot_id)))));
	inserted_rows->children.push_back(std::move(rows));
	// a row that the snapshot removed too is one it updated
	return FilterRowIds(context, binder, JoinType::ANTI, std::move(inserted_rows),
	                    ScanPickedChanges(context, binder, transaction, commit, table, DuckLakeScanType::SCAN_DELETIONS,
	                                      false, true, false));
}

//! One row if the operator returns any
static unique_ptr<LogicalOperator> FirstRow(Binder &binder, unique_ptr<LogicalOperator> rows) {
	// the join order optimizer loses a limit that stands on a join
	auto projection = make_uniq<LogicalProjection>(binder.GenerateTableIndex(), ColumnRefs(*rows));
	projection->children.push_back(std::move(rows));
	auto result = make_uniq<LogicalLimit>(BoundLimitNode::ConstantValue(1), BoundLimitNode());
	result->children.push_back(std::move(projection));
	return std::move(result);
}

//! Reads the snapshot of a commit for a call, returns whether scans of its chain find every row it inserted or removed
static bool ReadPickedSnapshot(DuckLakeTransaction &transaction, DuckLakePickedCommit &call,
                               DuckLakePickedCommit &commit) {
	auto &metadata_manager = transaction.GetMetadataManager();
	bool found = metadata_manager.ReadPickedCommit(commit) && !commit.snapshot_expired;
	if (commit.revert) {
		// an expiry of the snapshot before a commit can remove files the commit emptied
		auto previous = commit;
		previous.snapshot.snapshot_id--;
		previous.snapshot.branch_id = commit.chain.OwnerOf(previous.snapshot.snapshot_id);
		found &= metadata_manager.ReadPickedCommit(previous) && !previous.snapshot_expired;
		if (found && metadata_manager.CommitsEachStatement()) {
			// another transaction can expire it before the scans list their files
			call.compared_snapshots.emplace(previous.snapshot.branch_id, previous.snapshot.snapshot_id);
		}
	}
	for (auto &later : commit.range) {
		later.chain = commit.chain;
		found &= ReadPickedSnapshot(transaction, call, later);
	}
	return found;
}

//! The row a step of a table returns, the count of the step stands in its column
static unique_ptr<LogicalOperator> PlanStepResult(Binder &binder, DuckLakeTableEntry &table,
                                                  unique_ptr<LogicalOperator> step, idx_t count_column) {
	auto count = ColumnRefs(*step);
	vector<unique_ptr<Expression>> row;
	row.push_back(make_uniq<BoundConstantExpression>(Value(table.schema.GetSchemaName())));
	row.push_back(make_uniq<BoundConstantExpression>(Value(table.name.GetIdentifierName())));
	for (idx_t column = ROWS_INSERTED_COLUMN; column < TABLE_ID_COLUMN; column++) {
		if (column == count_column) {
			row.push_back(std::move(count[0]));
		} else {
			row.push_back(make_uniq<BoundConstantExpression>(Value::BIGINT(0)));
		}
	}
	row.push_back(make_uniq<BoundConstantExpression>(Value::BIGINT(NumericCast<int64_t>(table.GetTableId().index))));
	auto result = make_uniq<LogicalProjection>(binder.GenerateTableIndex(), std::move(row));
	result->children.push_back(std::move(step));
	return std::move(result);
}

//! A step of a table that runs the function with the snapshots of the rows where there are any
static unique_ptr<LogicalOperator> PlanFoundRows(Binder &binder, const shared_ptr<DuckLakePickedCommit> &commit,
                                                 DuckLakeTableEntry &table, unique_ptr<LogicalOperator> rows,
                                                 unique_ptr<Expression> snapshot,
                                                 std::function<void(const set<idx_t> &)> found_rows) {
	vector<unique_ptr<Expression>> snapshots;
	snapshots.push_back(std::move(snapshot));
	auto found = make_uniq<LogicalProjection>(binder.GenerateTableIndex(), std::move(snapshots));
	found->children.push_back(std::move(rows));
	auto check = make_uniq<DuckLakeLogicalCherryPickCheck>(
	    binder.GenerateTableIndex(), commit, table.name.GetIdentifierName(), std::move(found_rows), nullptr);
	check->SetChild(std::move(found));
	return PlanStepResult(binder, table, std::move(check), ROWS_CHECKED_COLUMN);
}

//! Plans the steps that give the inserts of a revert the names of the inserts whose rows it brought back
static void PlanRestoredNames(ClientContext &context, Binder &binder, DuckLakeTransaction &transaction,
                              const shared_ptr<DuckLakePickedCommit> &commit, DuckLakeTableEntry &table,
                              const shared_ptr<DuckLakePickedInserts> &inserts,
                              vector<unique_ptr<LogicalOperator>> &steps) {
	// a revert is planned once, ahead of each that brings back rows of it
	vector<DuckLakeRevertedSnapshot> reverted_snapshots;
	reverted_snapshots.swap(inserts->reverted);
	for (auto &reverted : reverted_snapshots) {
		bool finds_deletes = ReadPickedSnapshot(transaction, *commit, reverted.commit);
		for (auto &deleted : reverted.inserts) {
			PlanRestoredNames(context, binder, transaction, commit, table, deleted, steps);
			auto deleted_commit = deleted->commit;
			if (!deleted_commit.revert) {
				deleted_commit.chain = reverted.commit.chain;
			}
			unique_ptr<LogicalOperator> rows;
			if (finds_deletes && ReadPickedSnapshot(transaction, *commit, deleted_commit)) {
				rows = FilterRowIds(context, binder, JoinType::SEMI,
				                    ScanInsertedRows(context, binder, transaction, reverted.commit, table),
				                    ScanSnapshotInserts(context, binder, transaction, deleted_commit, table));
				inserts->exact &= deleted->exact;
			} else {
				// nothing tells which rows the revert brought back
				rows = make_uniq<LogicalDummyScan>(binder.GenerateTableIndex());
				inserts->exact = false;
			}
			auto snapshot_id = Value::BIGINT(NumericCast<int64_t>(reverted.commit.snapshot.snapshot_id));
			steps.push_back(PlanFoundRows(
			    binder, commit, table, std::move(rows), make_uniq<BoundConstantExpression>(std::move(snapshot_id)),
			    [inserts, deleted](const set<idx_t> &) { inserts->names.Add(deleted->names); }));
		}
	}
}

//! Why a commit of a call is refused while the attached branch holds a row of it by the inserts of a snapshot
static string CopyRefusal(const DuckLakePickedInserts &inserts, const DuckLakePickedInserts &copy,
                          const string &table_name, bool can_pick_again) {
	bool exact = inserts.exact && copy.exact;
	auto snapshot_id = copy.commit.snapshot.snapshot_id;
	string refusal;
	string way_on;
	if (copy.local) {
		refusal = StringUtil::Format("this transaction %s its rows already", exact ? "inserted" : "can have inserted");
	} else if (copy.commit.revert) {
		auto last_snapshot_id = copy.commit.Last().snapshot.snapshot_id;
		auto deleted_by = last_snapshot_id == snapshot_id
		                      ? StringUtil::Format("snapshot %d", snapshot_id)
		                      : StringUtil::Format("snapshots %d to %d", snapshot_id, last_snapshot_id);
		refusal = StringUtil::Format("it %s back rows that %s deleted from table \"%s\", which the attached branch %s",
		                             inserts.exact ? "brings" : "can bring", deleted_by, table_name,
		                             copy.finds_rows && copy.exact ? "still holds" : "can still hold");
		way_on = ", delete them first to cherry pick it";
	} else if (copy.finds_rows && inserts.brought_back) {
		// the row it finds can be one that another commit brought back
		refusal = StringUtil::Format("the attached branch can hold it already by snapshot %d", snapshot_id);
	} else if (copy.finds_rows) {
		refusal = StringUtil::Format("the attached branch %s it already by snapshot %d", exact ? "holds" : "can hold",
		                             snapshot_id);
		way_on = StringUtil::Format(", delete the rows that snapshot inserted into table \"%s\" first to cherry pick "
		                            "it again",
		                            table_name);
	} else {
		// a rewrite or a merge of files loses which rows an expired snapshot inserted
		refusal = StringUtil::Format("the attached branch may hold it already by snapshot %d, which was expired",
		                             snapshot_id);
	}
	return can_pick_again ? refusal + way_on : refusal;
}

//! Plans the step that refuses a call while the attached branch holds a row of its commits by the inserts of a snapshot
static void PlanCopyCheck(ClientContext &context, Binder &binder, DuckLakeTransaction &transaction,
                          const shared_ptr<DuckLakePickedCommit> &commit, DuckLakeTableEntry &table,
                          const vector<shared_ptr<DuckLakePickedInserts>> &called,
                          const shared_ptr<DuckLakePickedInserts> &copy, bool can_pick_again,
                          const shared_ptr<DuckLakeResolvedRows> &resolved,
                          vector<unique_ptr<LogicalOperator>> &steps) {
	bool brings_back = false;
	for (auto &inserts : called) {
		PlanRestoredNames(context, binder, transaction, commit, table, inserts, steps);
		brings_back |= inserts->brought_back;
	}
	PlanRestoredNames(context, binder, transaction, commit, table, copy, steps);
	auto table_name = table.name.GetIdentifierName();
	// a commit that only updated rows of the table inserted none that can stand twice
	auto rows = ScanInsertedRows(context, binder, transaction, *commit, table);
	auto snapshot = std::move(ColumnRefs(*rows)[1]);
	if (copy->finds_rows) {
		// a row that the call removes cannot stand twice, one that an answer keeps can
		auto removed_rows = ScanRemovedRows(context, binder, transaction, *commit, table, false, resolved);
		if (brings_back) {
			// a row that the call updates can stand beside one that it brings back
			removed_rows =
			    FilterRowIds(context, binder, JoinType::ANTI, std::move(removed_rows),
			                 ScanPickedChanges(context, binder, transaction, *commit, table,
			                                   DuckLakeScanType::SCAN_INSERTIONS, false, true, !commit->range.empty()));
		}
		auto copy_rows = FilterRowIds(context, binder, JoinType::ANTI,
		                              ScanSnapshotInserts(context, binder, transaction, copy->commit, table),
		                              std::move(removed_rows));
		auto held_rows = FilterRowIds(context, binder, JoinType::SEMI,
		                              ScanAttachedRows(context, binder, table, false, {COLUMN_IDENTIFIER_ROW_ID}),
		                              std::move(copy_rows));
		rows = LogicalCrossProduct::Create(std::move(rows), FirstRow(binder, std::move(held_rows)));
	}
	auto refuse = [called, copy, table_name, can_pick_again](const set<idx_t> &snapshot_ids) {
		for (auto &inserts : called) {
			if (snapshot_ids.count(inserts->commit.snapshot.snapshot_id) > 0 &&
			    !inserts->names.Shared(copy->names).empty()) {
				DuckLakeTransaction::ThrowCannotCherryPick(inserts->commit,
				                                           CopyRefusal(*inserts, *copy, table_name, can_pick_again));
			}
		}
	};
	steps.push_back(PlanFoundRows(binder, commit, table, std::move(rows), std::move(snapshot), refuse));
}

//! The steps that write the changes of the picked commit to a table or undo them, in the order they run in
static void PlanPickedTable(ClientContext &context, Binder &binder, DuckLakeTransaction &transaction,
                            const shared_ptr<DuckLakePickedCommit> &commit, DuckLakeTableEntry &table, bool writes_rows,
                            bool keeps_order, bool removes_rows, const shared_ptr<DuckLakeResolvedRows> &resolved,
                            vector<unique_ptr<LogicalOperator>> &steps) {
	if (removes_rows) {
		// one delete per table, a second one would replace the delete files of the first
		steps.push_back(PlanStepResult(
		    binder, table, PlanPickedDelete(context, binder, transaction, *commit, table, writes_rows, resolved),
		    ROWS_DELETED_COLUMN));
	}
	if (removes_rows && writes_rows) {
		// the written versions follow the delete, which must not read them under the row ids it deletes
		auto update = make_uniq<DuckLakeLogicalCherryPickUpdate>(binder.GenerateTableIndex(), commit, table);
		update->SetChild(ScanWrittenRows(context, binder, transaction, *commit, table, true, true, resolved));
		steps.push_back(PlanStepResult(binder, table, std::move(update), ROWS_UPDATED_COLUMN));
	}
	if (writes_rows) {
		// the rows that are not updated get new row ids through the insert of the attached branch
		auto insert = make_uniq<LogicalInsert>(table, binder.GenerateTableIndex());
		auto rows = removes_rows
		                ? ScanWrittenRows(context, binder, transaction, *commit, table, false, keeps_order, nullptr)
		                : ScanPickedChanges(context, binder, transaction, *commit, table, WrittenScan(*commit), true,
		                                    keeps_order, false);
		// where a picked commit inlined its rows the new row ids follow the order of the old ones
		insert->children.push_back(keeps_order ? SortByRowId(binder, std::move(rows)) : std::move(rows));
		steps.push_back(PlanStepResult(binder, table, std::move(insert), ROWS_INSERTED_COLUMN));
	}
}

//! The ALTERs from one state of a table to another, its name aside, or none and the refusal of what they do not cover
static vector<unique_ptr<AlterInfo>> GetAlters(const DuckLakePickedCommit &commit, const DuckLakeTableEntry &from,
                                               const DuckLakeTableEntry &to, string &refusal) {
	auto refuse = [&](const string &change, const string &statement) {
		auto call = commit.revert ? "revert does not undo" + statement : "cherry pick does not take yet";
		refusal = StringUtil::Format("%s %s of table %s, which a %s", CommitText(commit), change, from.name, call);
		return vector<unique_ptr<AlterInfo>>();
	};
	auto field_text = [](const DuckLakeFieldId &field) {
		auto &column = field.TopLevelField();
		return StringUtil::Format(&field == &column ? "column %s" : "a field of column %s", column.Name());
	};
	auto gained = to.GetNewFields(from);
	if (!gained.empty()) {
		return refuse((commit.revert ? "dropped " : "added ") + field_text(*to.GetFieldId(*gained.begin())),
		              StringUtil::Format(", ADD COLUMN and an UPDATE from the table AT (VERSION => %d) write it again",
		                                 commit.snapshot.snapshot_id - 1));
	}
	auto lost = from.GetNewFields(to);
	if (!lost.empty()) {
		// no statement is named, a DROP COLUMN loses the values that the commit or a later one moved into the column
		return refuse((commit.revert ? "added " : "dropped ") + field_text(*from.GetFieldId(*lost.begin())), " yet");
	}
	if (!from.HasSameKeys(to)) {
		return refuse("changed the partition key, the sort key or the name of a column in the sort key",
		              " yet, ALTER TABLE does");
	}
	vector<unique_ptr<AlterInfo>> alters;
	AlterEntryData entry(from.ParentSchema().GetQualifiedName(from.name), OnEntryNotFound::THROW_EXCEPTION);
	auto not_null_from = from.GetNotNullFields();
	auto not_null_to = to.GetNotNullFields();
	auto default_text = [](const ColumnDefinition &column) {
		auto text = column.HasDefaultValue() ? column.DefaultValue().ToString() : string();
		// a default of NULL is stored as a cast of it for some types
		return text == "NULL" || StringUtil::StartsWith(text, "CAST(NULL AS ") ? string() : text;
	};
	// names, types and defaults are compared as they are written, equal ones can differ in the case of a name
	for (auto &new_column : to.GetColumns().Logical()) {
		auto &column = from.GetColumnByFieldId(to.GetFieldId(new_column.Physical()).GetFieldIndex());
		auto &new_name = new_column.Name();
		if (column.Type().ToString() != new_column.Type().ToString()) {
			return refuse(StringUtil::Format("changed the type or a field name of column %s", column.Name()),
			              ", ALTER TABLE .. RENAME COLUMN does for a field");
		}
		if (column.Name().GetIdentifierName() != new_name.GetIdentifierName()) {
			if (from.ColumnExists(new_name) && from.GetColumn(new_name).Logical() != column.Logical()) {
				return refuse(StringUtil::Format("gave another column the name of column %s", new_name),
				              " yet, ALTER TABLE .. RENAME COLUMN does");
			}
			alters.push_back(make_uniq<RenameColumnInfo>(entry, column.Name(), new_name));
		}
		vector<Identifier> path {new_name};
		bool was_not_null = not_null_from.count(column.Name()) > 0;
		bool is_not_null = not_null_to.count(new_name) > 0;
		if (is_not_null && !was_not_null) {
			alters.push_back(make_uniq<SetNotNullInfo>(entry, path));
		}
		if (was_not_null && !is_not_null) {
			alters.push_back(make_uniq<DropNotNullInfo>(entry, path));
		}
		if (default_text(column) != default_text(new_column)) {
			auto new_default = new_column.HasDefaultValue() ? new_column.DefaultValue().Copy() : nullptr;
			alters.push_back(make_uniq<SetDefaultInfo>(entry, path, std::move(new_default)));
		}
		if (!Value::NotDistinctFrom(column.Comment(), new_column.Comment())) {
			auto comment = make_uniq<SetColumnCommentInfo>(entry.qualified_name, new_name, new_column.Comment(),
			                                               entry.if_not_found);
			comment->catalog_entry_type = CatalogType::TABLE_ENTRY;
			alters.push_back(std::move(comment));
		}
	}
	if (!Value::NotDistinctFrom(from.comment, to.comment)) {
		alters.push_back(
		    make_uniq<SetCommentInfo>(CatalogType::TABLE_ENTRY, entry.qualified_name, to.comment, entry.if_not_found));
	}
	// a version that DuckDB 1.3 or 1.4 wrote can hold a column under each name it had
	auto count_names = [](const DuckLakeTableEntry &table, const DuckLakeTableEntry &other) {
		idx_t count = 0;
		for (auto &field : table.GetFieldData().GetFieldIds()) {
			count += other.GetFieldId(field->GetFieldIndex()) ? 1 : 0;
		}
		return count;
	};
	auto from_count = count_names(from, to);
	auto to_count = count_names(to, from);
	// a pick takes the first rename of a column, which adds a name to the version behind it
	if (from_count > to_count || (commit.revert && from_count < to_count)) {
		return refuse("altered a column with several names", ", ALTER TABLE does");
	}
	return alters;
}

//! The steps that run the ALTERs of the commit or undo them, fails unless their tables stand where the ALTERs begin
static vector<unique_ptr<LogicalOperator>> PlanAlters(Binder &binder, DuckLakeTransaction &transaction,
                                                      const DuckLakePickedCommit &commit,
                                                      const DuckLakeSnapshot &previous,
                                                      const set<TableIndex> &altered_tables) {
	auto &catalog = transaction.GetCatalog();
	auto &last = commit.Last().snapshot;
	// the schema cache of the attach holds the tables of its own chain alone
	auto tables_from = catalog.LoadSchemaForSnapshot(transaction, commit.revert ? last : previous, commit.chain);
	auto tables_to = catalog.LoadSchemaForSnapshot(transaction, commit.revert ? previous : last, commit.chain);
	string refusal;
	// an ALTER of any table that the call does not take is told ahead of how the attached branch stands
	vector<pair<const_reference<DuckLakeTableEntry>, vector<unique_ptr<AlterInfo>>>> table_alters;
	for (auto &table_id : altered_tables) {
		auto from = tables_from->GetEntryById(table_id);
		auto to = tables_to->GetEntryById(table_id);
		// an expiry of another connection can take the table between two reads of the call, the list can name a view
		if (!from || !to || from->type != CatalogType::TABLE_ENTRY) {
			DuckLakeTransaction::ThrowCannotCherryPick(
			    commit, StringUtil::Format("table %d does not exist at it or the snapshot before it", table_id.index));
		}
		auto alters = GetAlters(commit, from->Cast<DuckLakeTableEntry>(), to->Cast<DuckLakeTableEntry>(), refusal);
		if (from->name.GetIdentifierName() != to->name.GetIdentifierName()) {
			refusal = StringUtil::Format("%s renamed table %s, which a %s", CommitText(commit), from->name,
			                             commit.revert ? "revert does not undo yet, ALTER TABLE .. RENAME TO does"
			                                           : "cherry pick does not take yet");
		}
		if (!refusal.empty()) {
			DuckLakeTransaction::ThrowCannotCherryPick(commit, refusal);
		}
		// a table that the commit left as it was needs no ALTER
		if (!alters.empty()) {
			table_alters.emplace_back(from->Cast<DuckLakeTableEntry>(), std::move(alters));
		}
	}
	vector<unique_ptr<LogicalOperator>> steps;
	for (auto &entry : table_alters) {
		auto &from = entry.first.get();
		auto &table = GetAttachedTable(transaction, commit, from.GetTableId());
		auto other_alters = GetAlters(commit, table, from, refusal);
		// a pick finds the table by its id under any name, as its rows do
		bool renamed = commit.revert && table.name.GetIdentifierName() != from.name.GetIdentifierName();
		if (renamed || !other_alters.empty() || !refusal.empty()) {
			auto reason = commit.revert
			                  ? "table %s was altered since, undo that first or alter the table by a statement"
			                  : "the columns, keys or comments of table %s on the attached branch are not those it had "
			                    "before that snapshot";
			DuckLakeTransaction::ThrowCannotCherryPick(commit, StringUtil::Format(reason, table.name));
		}
		for (auto &alter : entry.second) {
			alter->SetQualifiedName(table.ParentSchema().GetQualifiedName(table.name));
			steps.push_back(
			    PlanStepResult(binder, table, make_uniq<LogicalAlter>(std::move(alter)), DConstants::INVALID_INDEX));
		}
		// an ALTER returns no row, the table has one in the answer all the same
		steps.push_back(PlanStepResult(binder, table, make_uniq<LogicalDummyScan>(binder.GenerateTableIndex()),
		                               DConstants::INVALID_INDEX));
	}
	return steps;
}

//! The changes a commit lists, fails for a change of another kind and in a range for none
static SnapshotChangeInformation GetPickedChanges(const DuckLakePickedCommit &commit, bool range) {
	if (range && commit.changes_made.empty()) {
		// DuckDB 1.3 listed no change for rows it inlined, a merge lists none for the creation of a branch it copies
		DuckLakeTransaction::ThrowCannotCherryPick(commit, "its change list is empty");
	}
	string other_change;
	if (SnapshotChangeInformation::FindChangeNotPicked(commit.changes_made, true, !commit.revert || !range,
	                                                   other_change)) {
		string reason = "only inserts, updates and deletes of rows are picked, and renamed columns, NOT NULL, "
		                "defaults and comments of tables";
		if (commit.revert && StringUtil::StartsWith(other_change, "dropped_table:")) {
			reason = StringUtil::Format("CREATE TABLE .. AS FROM .. AT (VERSION => %d) writes its rows again",
			                            commit.snapshot.snapshot_id - 1);
		} else if (commit.revert && range) {
			reason = "only inserts, updates and deletes of rows are reverted in a range";
		} else if (commit.revert) {
			reason = "only inserts, updates and deletes of rows, renamed columns, NOT NULL, defaults and comments of "
			         "tables are reverted";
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
	    SnapshotChangeInformation::FindChangeNotPicked(commit.changes_made, false, true, other_change)) {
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

//! Whether two rows of a table shared a row id where the lineage of a picked commit and the attached one part
static bool SharesRowIds(ClientContext &context, DuckLakeTransaction &transaction, const DuckLakePickedCommit &commit,
                         TableIndex table_id) {
	optional_idx shared_snapshot;
	return transaction.GetMetadataManager().CanRepeatRowIds() &&
	       DuckLakeBranchChain::SharedSnapshot(commit.chain, transaction.GetCatalog().AttachedChain(),
	                                           shared_snapshot) &&
	       shared_snapshot.IsValid() && transaction.HasRepeatedRowId(context, table_id, shared_snapshot.GetIndex());
}

//! The tables in which a revert can have given a row another row id since the two lineages of a pick part
static set<TableIndex> ReturnedTables(DuckLakeTransaction &transaction, const DuckLakePickedCommit &commit) {
	optional_idx shared_snapshot;
	if (!DuckLakeBranchChain::SharedSnapshot(commit.chain, transaction.GetCatalog().AttachedChain(), shared_snapshot) ||
	    !shared_snapshot.IsValid()) {
		return {};
	}
	auto tables = transaction.GetReturnedTables(shared_snapshot.GetIndex());
	tables.merge(transaction.GetMetadataManager().ReadReturnedTables(commit.chain, shared_snapshot.GetIndex(),
	                                                                 commit.snapshot.snapshot_id - 1));
	return tables;
}

//! Reads the bound commit, with an end its range, and plans the steps that write or undo the changes, or refuses it
static unique_ptr<LogicalOperator> PlanPickedCommit(ClientContext &context, Binder &binder,
                                                    DuckLakeTransaction &transaction,
                                                    const shared_ptr<DuckLakePickedCommit> &commit,
                                                    optional_idx end_snapshot_id) {
	transaction.ReadPickedCommit(*commit, end_snapshot_id);
	auto changes = GetPickedChanges(*commit, !commit->range.empty());
	vector<SnapshotChangeInformation> range_changes;
	for (auto &later : commit->range) {
		range_changes.push_back(GetPickedChanges(later, true));
		auto &altered_tables = range_changes.back().altered_tables;
		changes.altered_tables.insert(altered_tables.begin(), altered_tables.end());
	}
	// the state ahead of the commit is read by the number of its snapshot alone
	auto previous = commit->snapshot;
	previous.snapshot_id--;
	// what the commit did to its tables is told ahead of what holds back its rows
	vector<unique_ptr<LogicalOperator>> alter_steps;
	if (!changes.altered_tables.empty()) {
		alter_steps = PlanAlters(binder, transaction, *commit, previous, changes.altered_tables);
		commit->runs_alters = !alter_steps.empty();
	}
	// the tables of a range are those of its commits, in the order of their ids
	set<TableIndex> inserted_tables;
	set<TableIndex> tables_inserted_inlined;
	set<TableIndex> deleted_tables;
	AddPickedTables(transaction, *commit, changes, inserted_tables, tables_inserted_inlined, deleted_tables);
	for (idx_t i = 0; i < range_changes.size(); i++) {
		AddPickedTables(transaction, commit->range[i], range_changes[i], inserted_tables, tables_inserted_inlined,
		                deleted_tables);
		changes.tables_deleted_inlined.merge(range_changes[i].tables_deleted_inlined);
	}
	// each commit of a range needs a mark of its own
	for (auto id = commit->snapshot.snapshot_id; id <= commit->Last().snapshot.snapshot_id; id++) {
		CheckInlinedRowsKept(transaction, commit->At(id));
	}
	// a revert removes the rows the commit inserted and writes the rows it deleted
	auto &written_tables = commit->revert ? deleted_tables : inserted_tables;
	auto &removed_tables = commit->revert ? inserted_tables : deleted_tables;
	auto tables = inserted_tables;
	tables.insert(deleted_tables.begin(), deleted_tables.end());
	if (tables.empty() && alter_steps.empty()) {
		ThrowChangedNoRows(*commit);
	}
	for (auto &answer : commit->answers) {
		if (deleted_tables.count(answer.first) == 0) {
			DuckLakeTransaction::ThrowCannotCherryPick(
			    *commit,
			    StringUtil::Format("resolve_tables has an answer for table %d, of which it updates and deletes no row",
			                       answer.first.index));
		}
	}
	if (!commit->answers.empty() && transaction.GetMetadataManager().CanHaveOtherRowIds(*commit)) {
		DuckLakeTransaction::ThrowCannotCherryPick(
		    *commit, "no table can take an answer, DuckDB 1.5 or older can have given its rows other row ids");
	}
	for (auto &answer : commit->answers) {
		// an answer finds the row of the attached branch by its row id
		if (SharesRowIds(context, transaction, *commit, answer.first)) {
			DuckLakeTransaction::ThrowCannotCherryPick(
			    *commit,
			    StringUtil::Format("table %d can take no answer, rows of it share one row id", answer.first.index));
		}
	}
	set<TableIndex> returned_tables;
	if (!commit->answers.empty()) {
		returned_tables = ReturnedTables(transaction, *commit);
	}
	map<TableIndex, DuckLakeTableInserts> copies;
	if (!commit->revert) {
		transaction.GetMetadataManager().ReadPickedMove(*commit);
		copies = transaction.ReadPickedCopies(*commit);
	}
	// a table that is gone or has other columns is named ahead of one whose entry lacks an inlined data table
	vector<reference<DuckLakeTableEntry>> entries;
	for (auto &table_id : tables) {
		// the rows of a table that a pick alters are written to the columns it had ahead of the commit
		bool altered = !commit->revert && changes.altered_tables.count(table_id) > 0;
		entries.push_back(GetPickedTable(transaction, *commit, table_id, altered ? previous : commit->snapshot));
	}
	// a commit that removed rows, without an answer, or has a copy that no scan finds is refused behind a delete too
	auto can_pick_again = deleted_tables.empty();
	for (auto &table_copies : copies) {
		for (auto &copy : table_copies.second.held) {
			copy->finds_rows = !copy->local && ReadPickedSnapshot(transaction, *commit, copy->commit);
			can_pick_again = can_pick_again && copy->finds_rows;
		}
	}
	// the steps of a table run one after the other, as the members of an ordered union
	vector<unique_ptr<LogicalOperator>> steps;
	for (auto &entry : entries) {
		auto &table = entry.get();
		auto table_id = table.GetTableId();
		CheckNotCompacted(*commit, table);
		bool inserts_inlined = tables_inserted_inlined.count(table_id) > 0;
		auto &inserts = copies[table_id];
		// the scans of a branch attach take their inlined data tables from the catalog and not from the entry
		bool scans_entry = !inserts.held.empty() || commit->answers.count(table_id) > 0;
		if ((scans_entry && !transaction.GetCatalog().OnBranch()) ||
		    (commit->revert && (inserts_inlined || changes.tables_deleted_inlined.count(table_id) > 0))) {
			// the scans of a pick list the inlined data tables of its chain themselves, those of an answer do not
			CheckInlinedDataTables(transaction, *commit, table);
		}
		bool writes_rows = written_tables.count(table_id) > 0;
		bool removes_rows = removed_tables.count(table_id) > 0;
		shared_ptr<DuckLakeResolvedRows> resolved;
		auto plan_check = [&]() {
			steps.push_back(PlanStepResult(
			    binder, table, PlanPickedCheck(context, binder, transaction, commit, table, writes_rows, resolved),
			    ROWS_CHECKED_COLUMN));
		};
		auto answer = commit->answers.find(table_id);
		if (answer != commit->answers.end()) {
			resolved = make_shared_ptr<DuckLakeResolvedRows>(context, table.catalog, answer->second);
			resolved->rows_returned = returned_tables.count(table_id) > 0;
			// the rows that land are collected ahead of the look for a copy
			plan_check();
		}
		for (auto &copy : inserts.held) {
			PlanCopyCheck(context, binder, transaction, commit, table, inserts.called, copy, can_pick_again, resolved,
			              steps);
		}
		if (removes_rows && !resolved) {
			plan_check();
		}
		PlanPickedTable(context, binder, transaction, commit, table, writes_rows, !commit->revert && inserts_inlined,
		                removes_rows, resolved, steps);
	}
	// the rows are planned for the tables as they stand, so the ALTERs run behind them
	for (auto &alter_step : alter_steps) {
		steps.push_back(std::move(alter_step));
	}
	return binder.UnionOperators(std::move(steps), CherryPickStepTypes().size());
}

//! The answers a call gives by table id
static map<TableIndex, DuckLakePickAnswer> BindPickAnswers(const TableFunctionBindInput &input) {
	map<TableIndex, DuckLakePickAnswer> answers;
	Value option;
	if (!DuckLakeTableFunctionUtil::TryGetNonNullOption(input, "resolve_tables", "map", option)) {
		return answers;
	}
	for (auto &entry : MapValue::GetChildren(option)) {
		// the engine refuses a NULL key and a key that stands twice
		auto table_id = StructValue::GetChildren(entry)[0].GetValue<int64_t>();
		auto &word = StructValue::GetChildren(entry)[1];
		bool taken = false;
		for (auto answer : {DuckLakePickAnswer::PREFER_COMMIT, DuckLakePickAnswer::PREFER_ATTACHED}) {
			if (table_id >= 0 && !word.IsNull() &&
			    StringUtil::CIEquals(StringValue::Get(word), PickAnswerName(answer))) {
				answers[TableIndex(NumericCast<idx_t>(table_id))] = answer;
				taken = true;
			}
		}
		if (!taken) {
			throw BinderException("The resolve_tables option of a cherry pick must map table ids to 'prefer_commit' or "
			                      "'prefer_attached'");
		}
	}
	return answers;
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
	auto answers = BindPickAnswers(input);
	if (end_snapshot_id.IsValid() && !answers.empty()) {
		throw BinderException("ducklake_cherry_pick: specify either resolve_tables or end_snapshot, not both");
	}
	auto commit = transaction.BindPickedCommit(branch_name, snapshot_id, revert);
	commit->answers = std::move(answers);
	unique_ptr<LogicalOperator> child;
	try {
		child = PlanPickedCommit(context, *input.binder, transaction, commit, end_snapshot_id);
	} catch (InvalidInputException &) {
		// a refusal rests on rows read behind the source, a drop, a reset, a merge or an expiry since is told first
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
		// a file listing of the commit is several statements there, each reads the rows of its own moment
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
	GetSignature().WithTypedKwargs("options", [&](TypedKwargs &options) {
		options.Add("end_snapshot", LogicalType::BIGINT);
		options.Add("resolve_tables", LogicalType::MAP(LogicalType::BIGINT, LogicalType::VARCHAR));
	});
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
