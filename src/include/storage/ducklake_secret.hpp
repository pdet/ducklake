//===----------------------------------------------------------------------===//
//                         DuckDB
//
// storage/ducklake_secret.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/main/secret/secret.hpp"
#include "duckdb/main/secret/secret_manager.hpp"

namespace duckdb {

class DuckLakeSecret {
public:
	static constexpr const char *DEFAULT_SECRET = "__default_ducklake";

public:
	static unique_ptr<BaseSecret> CreateDuckLakeSecretFunction(ClientContext &context, CreateSecretInput &input);
	static unique_ptr<SecretEntry> GetSecret(ClientContext &context, const string &secret_name);
	//! The scope and options of the secret of a metadata database without its password and token, empty without one
	static identifier_tree_t<string> GetMetadataSecret(DatabaseInstance &db, const string &metadata_type,
	                                                   const case_insensitive_map_t<Value> &metadata_parameters);

	static bool PathIsSecret(const string &path);

	static SecretType GetSecretType();
	static CreateSecretFunction GetFunction();
};

} // namespace duckdb
