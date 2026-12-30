#include "storage/ducklake_secret.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/main/database_path_and_type.hpp"
#include "duckdb/main/extension_helper.hpp"
#include "storage/ducklake_catalog.hpp"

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

//! The server in the path of a Quack metadata database, empty if its secret names the server
static string GetQuackServer(DuckLakeCatalog &catalog) {
	auto server = StringUtil::Lower(catalog.MetadataPath());
	StringUtil::Trim(server);
	for (const string prefix : {"quack:", "//"}) {
		if (StringUtil::StartsWith(server, prefix)) {
			server = server.substr(prefix.size());
		}
	}
	auto &parameters = catalog.MetadataParameters();
	if (server.empty() && parameters.find("token") != parameters.end()) {
		// a token without a server is sent to the default server
		return "localhost:9494";
	}
	return server;
}

//! The secret that the Quack extension takes for a server when none is named
static unique_ptr<SecretEntry> FindQuackSecret(SecretManager &secrets, CatalogTransaction transaction,
                                               const string &server) {
	if (!server.empty()) {
		return std::move(secrets.LookupSecret(transaction, "quack:" + server, "quack").secret_entry);
	}
	// the secret of the default server or of all servers
	for (const string scope : {"quack:localhost:9494", "quack:localhost", "quack:"}) {
		auto match = secrets.LookupSecret(transaction, scope, "quack");
		if (match.HasMatch()) {
			auto &scopes = match.GetSecret().GetScope();
			if (std::find(scopes.begin(), scopes.end(), scope) != scopes.end()) {
				return std::move(match.secret_entry);
			}
		}
	}
	// else the only one there is
	unique_ptr<SecretEntry> result;
	for (auto &entry : secrets.AllSecrets(transaction)) {
		if (entry.secret->GetType() == "quack") {
			if (result) {
				return nullptr;
			}
			result = make_uniq<SecretEntry>(entry);
		}
	}
	return result;
}

//! The options that the path of a metadata database names
static unordered_set<string> GetPathOptions(string path) {
	unordered_set<string> result;
	string type;
	DBPathAndType::ExtractExtensionPrefix(path, type);
	if (path.find_first_of("'\\\t\n\v\f\r") != string::npos || StringUtil::Contains(path, " =") ||
	    StringUtil::Contains(path, "= ")) {
		// a value can hold the text of an option
		return result;
	}
	for (auto &option : StringUtil::Split(path, ' ')) {
		auto name_end = option.find('=');
		if (name_end != string::npos) {
			result.insert(option.substr(0, name_end));
		}
	}
	return result;
}

identifier_tree_t<string> DuckLakeSecret::GetMetadataSecret(DuckLakeCatalog &catalog) {
	identifier_tree_t<string> result;
	auto type = StringUtil::Replace(ExtensionHelper::ApplyExtensionAlias(catalog.MetadataType()), "_scanner", "");
	if (type.empty() || type == "duckdb" || type == "sqlite") {
		// a database file is attached without a secret
		return result;
	}
	const bool is_quack = type == "quack";
	const auto quack_server = is_quack ? GetQuackServer(catalog) : string();
	auto &parameters = catalog.MetadataParameters();
	auto parameter = parameters.find("secret");
	auto secret_name = parameter == parameters.end() ? string() : parameter->second.ToString();
	const bool unnamed = secret_name.empty();
	if (unnamed) {
		secret_name = "__default_" + type;
	}
	unique_ptr<SecretEntry> entry;
	bool lookup_failed = false;
	// the connection that attaches the metadata database sees the committed secrets alone
	Connection connection(catalog.GetDatabase());
	auto &context = *connection.context;
	try {
		context.RunFunctionInTransaction([&]() {
			auto &secrets = SecretManager::Get(context);
			auto transaction = CatalogTransaction::GetSystemCatalogTransaction(context);
			if (unnamed && is_quack) {
				entry = FindQuackSecret(secrets, transaction, quack_server);
				return;
			}
			// a temporary secret goes ahead of a persistent one of its name
			entry = secrets.GetSecretByName(transaction, secret_name, SecretManager::TEMPORARY_STORAGE_NAME);
			if (!entry) {
				entry = secrets.GetSecretByName(transaction, secret_name);
			}
		});
	} catch (std::exception &) {
		// the attach of the metadata database reports it
		lookup_failed = true;
	}
	auto secret = entry ? dynamic_cast<const KeyValueSecret *>(entry->secret.get()) : nullptr;
	if (!secret && (!unnamed || lookup_failed)) {
		// a secret that cannot be found is not the same as none
		result["secret"] = secret_name;
	}
	if (!secret || (unnamed && secret->GetType() != type)) {
		return result;
	}
	// an option of the path goes ahead of the one of the secret
	auto ignored_options = GetPathOptions(catalog.MetadataPath());
	// another password, token or application name leads to the same database
	ignored_options.insert({"password", "token", "application_name"});
	for (auto &option : secret->secret_map) {
		if (!option.second.IsNull() && !ignored_options.count(StringUtil::Lower(option.first.GetIdentifierName()))) {
			result[option.first] = option.second.ToSQLString();
		}
	}
	if (is_quack && quack_server.empty()) {
		for (auto &scope : secret->GetScope()) {
			if (scope != "quack:") {
				result["scope"] += Value(scope).ToSQLString() + ",";
			}
		}
	}
	return result;
}
} // namespace duckdb
