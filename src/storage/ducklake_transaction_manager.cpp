#include "storage/ducklake_transaction_manager.hpp"
#include "duckdb/main/attached_database.hpp"

#include "duckdb/main/database_manager.hpp"
#include "duckdb/main/settings.hpp"
#include "duckdb/transaction/meta_transaction.hpp"

namespace duckdb {

DuckLakeTransactionManager::DuckLakeTransactionManager(AttachedDatabase &db_p, DuckLakeCatalog &ducklake_catalog)
    : TransactionManager(db_p), ducklake_catalog(ducklake_catalog),
      open_transactions(make_shared_ptr<DuckLakeOpenTransactions>()) {
	instance_transactions = db_p.GetDatabase().GetObjectCache().GetOrCreate<DuckLakeInstanceTransactions>(
	    DuckLakeInstanceTransactions::ObjectType());
	lock_guard<mutex> guard(instance_transactions->lock);
	auto &entries = instance_transactions->open_transactions;
	entries.erase(std::remove_if(entries.begin(), entries.end(),
	                             [](const weak_ptr<DuckLakeOpenTransactions> &entry) { return entry.expired(); }),
	              entries.end());
	entries.push_back(open_transactions);
}

Transaction &DuckLakeTransactionManager::StartTransaction(Context &context, MetaTransaction &meta_transaction) {
	auto transaction = make_shared_ptr<DuckLakeTransaction>(ducklake_catalog, *this, context, meta_transaction);
	transaction->Start();
	if (Settings::Get<ImmediateTransactionModeSetting>(context) && get_snapshot && ducklake_catalog.IsInitialized() &&
	    !context.GetRegisteredState().Get<DuckLakeInternalConnectionState>(DuckLakeInternalConnectionState::KEY)) {
		get_snapshot = false;
		// no snapshot loaded yet for this transaction - load it
		transaction->GetSnapshot();
		get_snapshot = true;
	}
	// a name the transaction used for another database is refused before DuckDB records this transaction
	auto attached = db.shared_from_this();
	meta_transaction.UseDatabase(attached);
	auto &result = *transaction;
	lock_guard<mutex> l(open_transactions->lock);
	open_transactions->transactions[result] = std::move(transaction);
	return result;
}

shared_ptr<DuckLakeTransaction> DuckLakeTransactionManager::RemoveTransaction(Transaction &transaction) {
	lock_guard<mutex> l(open_transactions->lock);
	auto &transactions = open_transactions->transactions;
	auto entry = transactions.find(transaction);
	if (entry == transactions.end()) {
		return nullptr;
	}
	auto result = std::move(entry->second);
	transactions.erase(entry);
	return result;
}

//! Holds the DuckLakes that the ending transaction attached, only its end tells whether they stay attached
class DuckLakeAttachState : public ClientContextState {
public:
	static constexpr const char *KEY = "ducklake_attach";

	void TransactionCommit(MetaTransaction &, ClientContext &) override {
		attached.clear();
	}
	void TransactionRollback(MetaTransaction &, ClientContext &context) override {
		auto undone = std::move(attached);
		attached.clear();
		for (auto &entry : undone) {
			auto db = entry.lock();
			if (db && DatabaseManager::Get(context).GetDatabase(db->GetName()) != db) {
				// a transaction that reads the DuckLake keeps it, but not the name of its metadata database
				db->GetCatalog().Cast<DuckLakeCatalog>().UnregisterCatalog(true);
			}
		}
	}

	vector<weak_ptr<AttachedDatabase>> attached;
};

static void TrackAttach(ClientContext &context, DuckLakeTransaction &transaction) {
	if (!transaction.AttachesCatalog()) {
		return;
	}
	auto &states = context.GetContext().GetRegisteredState();
	auto state = states.GetOrCreate<DuckLakeAttachState>(DuckLakeAttachState::KEY);
	state->attached.push_back(transaction.manager.GetDB().shared_from_this());
}

ErrorData DuckLakeTransactionManager::CommitTransaction(ClientContext &context, Transaction &transaction) {
	auto &ducklake_transaction = transaction.Cast<DuckLakeTransaction>();
	TrackAttach(context, ducklake_transaction);
	ErrorData error;
	try {
		ducklake_transaction.Commit(context);
	} catch (std::exception &ex) {
		error = ErrorData(ex);
	} catch (...) {
		RemoveTransaction(transaction);
		throw;
	}
	// the caller does not roll back a failed commit, so it is released here without removing its files
	RemoveTransaction(transaction);
	return error;
}

vector<shared_ptr<DuckLakeOpenTransactions>> DuckLakeTransactionManager::GetOpenTransactions() {
	vector<shared_ptr<DuckLakeOpenTransactions>> result;
	lock_guard<mutex> guard(instance_transactions->lock);
	for (auto &entry : instance_transactions->open_transactions) {
		auto transactions = entry.lock();
		if (transactions) {
			result.push_back(std::move(transactions));
		}
	}
	return result;
}

vector<shared_ptr<DuckLakeTransaction>>
DuckLakeTransactionManager::GetTransactionsOf(const MetaTransaction &meta_transaction) {
	vector<shared_ptr<DuckLakeTransaction>> result;
	for (auto &transactions : GetOpenTransactions()) {
		lock_guard<mutex> l(transactions->lock);
		for (auto &entry : transactions->transactions) {
			if (entry.second->BelongsTo(meta_transaction)) {
				result.push_back(entry.second);
			}
		}
	}
	return result;
}

unique_lock<mutex> DuckLakeTransactionManager::LockLoads() {
	return unique_lock<mutex>(instance_transactions->load_lock);
}

void DuckLakeTransactionManager::GetWrittenFiles(vector<string> &result) {
	// read outside every lock, a transaction can wait for its manager while it holds its local changes
	vector<shared_ptr<AttachedDatabase>> databases;
	vector<shared_ptr<DuckLakeTransaction>> open;
	for (auto &transactions : GetOpenTransactions()) {
		lock_guard<mutex> l(transactions->lock);
		for (auto &entry : transactions->transactions) {
			databases.push_back(entry.second->manager.GetDB().shared_from_this());
			open.push_back(entry.second);
		}
	}
	for (auto &transaction : open) {
		transaction->GetWrittenFiles(result);
		transaction.reset();
	}
}

void DuckLakeTransactionManager::RollbackTransaction(ClientContext &context, Transaction &transaction) {
	auto &ducklake_transaction = transaction.Cast<DuckLakeTransaction>();
	TrackAttach(context, ducklake_transaction);
	try {
		ducklake_transaction.Rollback();
	} catch (...) {
		// the caller counts it as rolled back either way
		RemoveTransaction(transaction);
		throw;
	}
	RemoveTransaction(transaction);
}

} // namespace duckdb
