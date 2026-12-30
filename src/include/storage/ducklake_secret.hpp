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
class DuckLakeCatalog;

class DuckLakeSecret {
public:
	static constexpr const char *DEFAULT_SECRET = "__default_ducklake";

public:
	static unique_ptr<BaseSecret> CreateDuckLakeSecretFunction(ClientContext &context, CreateSecretInput &input);
	static unique_ptr<SecretEntry> GetSecret(ClientContext &context, const string &secret_name);
	//! What the secret of the metadata database says about where it is, empty without one
	static identifier_tree_t<string> GetMetadataSecret(DuckLakeCatalog &catalog);

	static bool PathIsSecret(const string &path);

	static SecretType GetSecretType();
	static CreateSecretFunction GetFunction();
};

} // namespace duckdb
