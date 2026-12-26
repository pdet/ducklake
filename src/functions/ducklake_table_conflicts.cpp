#include "duckdb/catalog/default/default_macro_qualifier.hpp"
#include "duckdb/common/exception/transaction_exception.hpp"
#include "duckdb/function/table_macro_function.hpp"
#include "duckdb/main/attached_database.hpp"
#include "duckdb/parser/parser.hpp"
#include "duckdb/parser/statement/select_statement.hpp"
#include "duckdb/parser/tableref/subqueryref.hpp"
#include "duckdb/planner/tableref/bound_at_clause.hpp"
#include "duckdb/transaction/meta_transaction.hpp"
#include "functions/ducklake_table_functions.hpp"
#include "storage/ducklake_catalog.hpp"
#include "storage/ducklake_schema_entry.hpp"
#include "storage/ducklake_table_entry.hpp"
#include "storage/ducklake_transaction.hpp"

namespace duckdb {

//! The name that leads the open transaction to an attach, also when another connection renames the attach
static const string &NameInTransaction(ClientContext &context, DuckLakeTransaction &transaction) {
	auto &name = transaction.GetNameAtStart();
	auto database = MetaTransaction::Get(context).GetReferencedDatabase(name);
	if (database.get() != &transaction.GetCatalog().GetAttached()) {
		throw TransactionException(
		    "Database \"%s\" was renamed while this transaction used it: commit or roll back the "
		    "transaction to compare its rows",
		    name.GetIdentifierName());
	}
	return name.GetIdentifierName();
}

//! The rows that a branch changed since the snapshot it shares with another, each as it was there and as it is now
static string ChangedRowsQuery(ClientContext &context, DuckLakeTransaction &transaction,
                               const DuckLakeTableEntry &table, const string &base_branch) {
	// a column named like the row id of the changes would hide it, so the columns get names of their own
	vector<string> columns;
	vector<string> fields;
	for (auto &column : table.GetColumns().Logical()) {
		columns.push_back(StringUtil::Format("c%d", columns.size()));
		fields.push_back(StringUtil::Format("%s: %s", SQLString(column.GetName().GetIdentifierName()), columns.back()));
	}
	auto call =
	    StringUtil::Format("_since(%s, %s, %s, %s) AS changes(%s)", SQLString(NameInTransaction(context, transaction)),
	                       SQLString(table.schema.GetSchemaName()), SQLString(table.name.GetIdentifierName()),
	                       SQLString(base_branch), StringUtil::Join(columns, ", "));
	auto row_ends = DuckLakeTableInsertionsFunction::RowEndsQuery("{" + StringUtil::Join(fields, ", ") + "}", call);
	// any_value takes a nested value through a sort key, which has no negative zero
	return StringUtil::Format(R"(
SELECT rowid AS row_id, list_extract(list(image) FILTER (change_type = 'delete'), 1) AS first_image,
       list_extract(list(image) FILTER (change_type = 'insert'), 1) AS last_image
FROM (%s)
GROUP BY rowid)",
	                          row_ends);
}

//! Whether two values differ, list_unique tells them apart without the collation of the session
static string Differs(const string &left, const string &right) {
	return StringUtil::Format("list_unique([{'v': %s}, {'v': %s}]) = 2", left, right);
}

static string TryCast(const string &value, const LogicalType &type) {
	return StringUtil::Format("TRY_CAST(%s AS %s)", value, type.ToString());
}

//! Whether the base changed a column, one that it added since reads as its initial default in the shared row
static string BaseChanged(const string &name) {
	return Differs(StringUtil::Format("struct_extract(base_row, %s)", name),
	               StringUtil::Format("struct_extract(base_shared_row, %s)", name));
}

//! Whether the base has the nested fields of a column under their names, a cast matches the fields of a STRUCT by name
static bool HasNestedFields(const DuckLakeTableEntry &base_table, const DuckLakeFieldId &field) {
	for (auto &child : field.Children()) {
		auto base_child = base_table.GetFieldId(child->GetFieldIndex());
		if (!base_child || base_child->Name() != child->Name() || !HasNestedFields(base_table, *child)) {
			return false;
		}
	}
	return true;
}

//! Both sides are read as committed up to their heads, also through an attach at a snapshot
static BoundAtClause HeadClause(DuckLakeTransaction &transaction) {
	return BoundAtClause("version", Value::BIGINT(NumericCast<int64_t>(transaction.GetNewestVisibleSnapshotId())));
}

static unique_ptr<TableRef> TableConflictsBindReplace(ClientContext &context, TableFunctionBindInput &input) {
	auto &catalog = DuckLakeTableFunctionUtil::GetBranchCatalog(context, input);
	if (input.inputs[1].IsNull()) {
		throw BinderException("Schema cannot be NULL");
	}
	auto table_name = DuckLakeTableFunctionUtil::GetTableName(input.inputs[2]);
	auto base_branch = DuckLakeTableFunctionUtil::NameFromInput(input.inputs[3], "Branch");
	auto &transaction = DuckLakeTransaction::Get(context, catalog);
	auto branches = transaction.GetBranches();
	auto base = DuckLakeBranchChain::FindBranch(branches, base_branch);
	if (!base) {
		throw InvalidInputException("A branch with the name \"%s\" does not exist", base_branch);
	}
	auto base_attach = catalog.FindAttachOfBranch(transaction, base->branch_id);
	if (!base_attach) {
		throw BinderException("Branch \"%s\" is not attached: attach it with the metadata options of \"%s\" to compare "
		                      "its rows",
		                      base_branch, StringValue::Get(input.inputs[0]));
	}
	auto &base_catalog = base_attach->GetCatalog().Cast<DuckLakeCatalog>();
	auto &base_transaction = DuckLakeTransaction::Get(context, base_catalog);
	// the transactions of the two attaches can have begun on either side of a move of the attached branch
	catalog.VerifyAttachedBranch(base_transaction.GetBranches());
	auto head = HeadClause(transaction);
	EntryLookupInfo lookup(CatalogType::TABLE_ENTRY, QualifiedName(Identifier(table_name)), head, QueryErrorContext());
	auto &table =
	    DuckLakeBaseMetadataFunction::GetTableEntry(context, catalog, input.inputs[1].GetValue<string>(), lookup);
	auto base_head = HeadClause(base_transaction);
	auto base_entry =
	    base_catalog.GetEntryById(base_transaction, base_transaction.GetSnapshot(base_head), table.GetTableId());
	if (!base_entry) {
		throw InvalidInputException("Table \"%s\" does not exist at the head of branch \"%s\"", table_name,
		                            base_branch);
	}
	auto &base_table = base_entry->Cast<DuckLakeTableEntry>();
	vector<string> joined;
	vector<string> conflicts;
	for (auto &column : table.GetColumns().Logical()) {
		auto name = SQLString::ToString(column.GetName().GetIdentifierName());
		auto branch_value = StringUtil::Format("struct_extract(branch_row, %s)", name);
		// a column is the same one on both sides by its field id, main can have renamed it
		auto &field = table.GetFieldId(column.Physical());
		if (!base_table.GetFieldId(field.GetFieldIndex())) {
			joined.push_back(StringUtil::Format("%s: %s", name, branch_value));
			continue;
		}
		auto &base_column = base_table.GetColumnByFieldId(field.GetFieldIndex());
		auto base_column_name = SQLString::ToString(base_column.GetName().GetIdentifierName());
		auto base_value = StringUtil::Format("struct_extract(base_row, %s)", base_column_name);
		// the base can hold a value that the column of the branch cannot
		string loses_value = "false";
		if (!HasNestedFields(base_table, field)) {
			base_value = branch_value;
			loses_value = "true";
		} else if (base_column.Type() != column.Type()) {
			// a comparison of values of two types can round them, so the value is cast back
			auto cast_value = TryCast(base_value, column.Type());
			loses_value = Differs(TryCast(cast_value, base_column.Type()), base_value);
			base_value = cast_value;
		}
		auto branch_changed = Differs(branch_value, StringUtil::Format("struct_extract(shared_row, %s)", name));
		joined.push_back(StringUtil::Format("%s: CASE WHEN %s OR %s THEN %s ELSE %s END", name, branch_changed,
		                                    loses_value, branch_value, base_value));
		conflicts.push_back(StringUtil::Format("CASE WHEN %s AND (%s OR %s AND %s) THEN %s END",
		                                       BaseChanged(base_column_name), loses_value, branch_changed,
		                                       Differs(branch_value, base_value), name));
	}
	for (auto &column : base_table.GetColumns().Logical()) {
		if (!table.GetFieldId(base_table.GetFieldId(column.Physical()).GetFieldIndex())) {
			auto name = SQLString::ToString(column.GetName().GetIdentifierName());
			conflicts.push_back(StringUtil::Format("CASE WHEN %s THEN %s END", BaseChanged(name), name));
		}
	}
	auto base_rows = ChangedRowsQuery(context, base_transaction, base_table, catalog.BranchName());
	auto branch_rows = ChangedRowsQuery(context, transaction, table, base_branch);
	auto query =
	    StringUtil::Format(R"(
SELECT row_id AS rowid, shared_row, branch_row, base_row,
       CASE WHEN both_hold_it THEN {%s} END AS joined_row,
       CASE WHEN both_hold_it THEN list_filter([%s]::VARCHAR[], lambda name: name IS NOT NULL) END AS conflicting_columns
FROM (
    SELECT row_id, branch.first_image AS shared_row, base.first_image AS base_shared_row,
           branch.last_image AS branch_row, base.last_image AS base_row,
           branch_row IS NOT NULL AND base_row IS NOT NULL AS both_hold_it
    FROM (%s) AS base
    JOIN (%s) AS branch USING (row_id)
))",
	                       StringUtil::Join(joined, ", "), StringUtil::Join(conflicts, ", "), base_rows, branch_rows);
	// as in a built-in macro no function of the user takes the place of one that the query calls
	TableMacroFunction body(Parser::GetBuiltinParser().ParseSelectNode(query));
	DefaultMacroQualifier::Qualify(body, Identifier::DefaultSchema());
	auto statement = make_uniq<SelectStatement>();
	statement->node = std::move(body.query_node);
	return make_uniq<SubqueryRef>(std::move(statement));
}

DuckLakeTableConflictsFunction::DuckLakeTableConflictsFunction()
    : TableFunction("ducklake_table_conflicts",
                    FunctionSignature()
                        .AddPositionalOnly("catalog", LogicalType::VARCHAR)
                        .AddPositionalOnly("schema_name", LogicalType::VARCHAR)
                        .AddPositionalOnly("table_name", LogicalType::VARCHAR)
                        .AddPositionalOnly("base_branch", LogicalType::VARCHAR),
                    nullptr, nullptr) {
	bind_replace = TableConflictsBindReplace;
}

} // namespace duckdb
