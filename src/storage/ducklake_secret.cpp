#include "storage/ducklake_secret.hpp"
#include "duckdb/main/connection.hpp"

namespace duckdb {

unique_ptr<BaseSecret> DuckLakeSecret::CreateDuckLakeSecretFunction(ClientContext &context, CreateSecretInput &input) {
	// apply any overridden settings
	vector<string> prefix_paths;
	auto result = make_uniq<KeyValueSecret>(prefix_paths, "ducklake", "config", input.name);
	if (input.options.find("metadata_path") == input.options.end()) {
		throw InvalidInputException("metadata_path must be defined when creating a DuckLake secret");
	}
	for (const auto &named_param : input.options) {
		result->secret_map[Identifier(named_param.first)] = named_param.second;
	}
	return std::move(result);
}

bool DuckLakeSecret::PathIsSecret(const string &path) {
	// secret names can be alphanumeric and have underscores
	for (auto c : path) {
		if (StringUtil::CharacterIsAlphaNumeric(c)) {
			continue;
		}
		if (c == '_') {
			continue;
		}
		return false;
	}
	return true;
}

SecretType DuckLakeSecret::GetSecretType() {
	SecretType secret_type;
	secret_type.name = "ducklake";
	secret_type.deserializer = KeyValueSecret::Deserialize<KeyValueSecret>;
	secret_type.default_provider = "config";
	return secret_type;
}

CreateSecretFunction DuckLakeSecret::GetFunction() {
	CreateSecretFunction function = {"ducklake", "config", CreateDuckLakeSecretFunction};
	function.named_parameters["data_path"] = LogicalType::VARCHAR;
	function.named_parameters["metadata_schema"] = LogicalType::VARCHAR;
	function.named_parameters["metadata_catalog"] = LogicalType::VARCHAR;
	function.named_parameters["metadata_path"] = LogicalType::VARCHAR;
	function.named_parameters["metadata_parameters"] = LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR);
	function.named_parameters["encrypted"] = LogicalType::BOOLEAN;
	function.named_parameters["ducklake_version"] = LogicalType::VARCHAR;
	return function;
}

unique_ptr<SecretEntry> DuckLakeSecret::GetSecret(ClientContext &context, const string &secret_name) {
	auto &secret_manager = SecretManager::Get(context);
	auto transaction = CatalogTransaction::GetSystemCatalogTransaction(context);
	// omitting the storage searches all registered secret storages, including extension-registered ones
	auto secret_entry = secret_manager.GetSecretByName(transaction, secret_name);
	if (secret_entry && secret_entry->secret->GetType() == "ducklake") {
		return secret_entry;
	}
	return nullptr;
}

identifier_tree_t<string> DuckLakeSecret::GetMetadataSecret(DatabaseInstance &db, const string &metadata_type,
                                                            const case_insensitive_map_t<Value> &metadata_parameters) {
	identifier_tree_t<string> result;
	auto type = StringUtil::Replace(StringUtil::Lower(metadata_type), "_scanner", "");
	if (type.empty() || type == "duckdb" || type == "sqlite") {
		// a database file is attached without a secret
		return result;
	}
	auto parameter = metadata_parameters.find("secret");
	auto secret_name = parameter == metadata_parameters.end() ? string() : parameter->second.ToString();
	const bool unnamed = secret_name.empty();
	if (unnamed) {
		secret_name = "__default_" + type;
	}
	unique_ptr<SecretEntry> entry;
	// the connection that attaches the metadata database sees the committed secrets alone
	Connection connection(db);
	auto &context = *connection.context;
	try {
		context.RunFunctionInTransaction([&]() {
			auto &secrets = SecretManager::Get(context);
			auto transaction = CatalogTransaction::GetSystemCatalogTransaction(context);
			// a temporary secret goes ahead of a persistent one of its name
			entry = secrets.GetSecretByName(transaction, secret_name, SecretManager::TEMPORARY_STORAGE_NAME);
			if (!entry) {
				entry = secrets.GetSecretByName(transaction, secret_name);
			}
		});
	} catch (std::exception &) {
		// the attach of the metadata database reports it
	}
	auto secret = entry ? dynamic_cast<const KeyValueSecret *>(entry->secret.get()) : nullptr;
	if (!secret && !unnamed) {
		// a named secret that cannot be found is not the same as none
		result["secret"] = secret_name;
	}
	if (!secret || (unnamed && secret->GetType() != type)) {
		return result;
	}
	for (auto &scope : secret->GetScope()) {
		result["scope"] += Value(scope).ToSQLString() + ",";
	}
	for (auto &option : secret->secret_map) {
		// another password or token leads to the same database
		if (!option.second.IsNull() && option.first != "password" && option.first != "token") {
			result[option.first] = option.second.ToSQLString();
		}
	}
	return result;
}
} // namespace duckdb
