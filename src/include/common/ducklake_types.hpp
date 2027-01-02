//===----------------------------------------------------------------------===//
//                         DuckDB
//
// common/ducklake_types.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/types.hpp"
#include "common/ducklake_version.hpp"
#include "duckdb/parser/column_list.hpp"

namespace duckdb {
struct DuckLakeColumnInfo;

class DuckLakeTypes {
public:
	static LogicalType FromString(const string &str);
	static LogicalType FromColumnInfo(const DuckLakeColumnInfo &col);
	//! Binds a DuckDB type string without catalog lookups, the types that are not built in are DuckLake types
	static LogicalType FromDuckDBString(const string &type);
	//! Binds a DuckDB type string in the context, child types it leaves unbound are DuckLake types
	static LogicalType FromDuckDBString(const string &type, ClientContext &context);
	static string ToString(const LogicalType &str);
	static void CheckSupportedType(const LogicalType &type, DuckLakeVersion version);
	//! A new name of a column or a field can be empty from version 2.0 on
	static void CheckNewName(const Identifier &name, DuckLakeVersion version);
	//! Checks a new type and the names of its fields
	static void CheckNewType(const LogicalType &type, DuckLakeVersion version);
	//! Checks a new column or a new field
	static void CheckNewColumn(const Identifier &name, const LogicalType &type, DuckLakeVersion version);
	static void CheckNewColumns(const ColumnList &columns, DuckLakeVersion version);

	//! VARCHAR and BLOB, whose values can be the text NULL
	static bool IsStringType(const LogicalType &type);
	//! Nested types other than VARIANT, which DuckLake stores without child types
	static bool IsNested(const LogicalType &type);
};

} // namespace duckdb
