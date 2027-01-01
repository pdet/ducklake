//===----------------------------------------------------------------------===//
//                         DuckDB
//
// common/ducklake_row_helpers.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/common.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/optional_idx.hpp"
#include "duckdb/common/types/blob.hpp"
#include "duckdb/main/query_result.hpp"

namespace duckdb {

using QueryResultRow = decltype(QueryResult::iterator::current_row);

inline idx_t AsIdx(const QueryResultRow &row, idx_t col) {
	return static_cast<idx_t>(row.GetValue<int64_t>(col));
}

//! Reads an id or a counter of the catalog that must be set, the name is the one an error gives it
inline idx_t RequiredIdx(const Value &value, const char *name) {
	if (value.IsNull()) {
		throw InvalidInputException("Corrupt DuckLake - %s is NULL", name);
	}
	return value.GetValue<idx_t>();
}

inline idx_t RequiredIdx(const QueryResultRow &row, idx_t col, const char *name) {
	return RequiredIdx(row.GetValue<Value>(col), name);
}

inline optional_idx OptIdx(const QueryResultRow &row, idx_t col) {
	if (row.IsNull(col)) {
		return optional_idx();
	}
	return optional_idx(AsIdx(row, col));
}

template <class T>
bool TryReadValue(const QueryResultRow &row, idx_t col, T &out) {
	if (row.IsNull(col)) {
		return false;
	}
	out = row.template GetValue<T>(col);
	return true;
}

inline bool OptBoolFalse(const QueryResultRow &row, idx_t col) {
	return !row.IsNull(col) && row.GetValue<bool>(col);
}

inline bool OptBoolTrue(const QueryResultRow &row, idx_t col) {
	return row.IsNull(col) || row.GetValue<bool>(col);
}

inline void ReadEncryptionKey(const QueryResultRow &row, idx_t col, string &out) {
	if (!row.IsNull(col)) {
		out = Blob::FromBase64(string_t(row.GetValue<string>(col)));
	}
}

} // namespace duckdb
