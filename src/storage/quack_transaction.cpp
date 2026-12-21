#include "storage/quack_transaction.hpp"

#include "duckdb/common/printer.hpp"
#include "duckdb/main/client_context.hpp"
#include "storage/quack_catalog.hpp"

namespace duckdb {

QuackTransaction::QuackTransaction(QuackCatalog &quack_catalog_p, TransactionManager &manager_p, Context &context_p)
    : Transaction(manager_p, context_p), quack_catalog(quack_catalog_p),
      transaction_state(QuackTransactionState::TRANSACTION_NOT_YET_STARTED),
      start_version(quack_catalog_p.InvalidatedVersion()) {
}

QuackTransaction::~QuackTransaction() {
}

void QuackTransaction::Start() {
	transaction_state = QuackTransactionState::TRANSACTION_NOT_YET_STARTED;
}

void QuackTransaction::ForceStart(ClientContext &context) {
	if (transaction_state == QuackTransactionState::TRANSACTION_NOT_YET_STARTED) {
		transaction_state = QuackTransactionState::TRANSACTION_STARTED;
		Query(context, "BEGIN TRANSACTION");
	}
}

void QuackTransaction::Commit(ClientContext &context) {
	if (transaction_state == QuackTransactionState::TRANSACTION_STARTED) {
		transaction_state = QuackTransactionState::TRANSACTION_FINISHED;
		Query(context, "COMMIT");
	}
}

void QuackTransaction::Rollback(ClientContext &context) {
	if (transaction_state == QuackTransactionState::TRANSACTION_STARTED) {
		transaction_state = QuackTransactionState::TRANSACTION_FINISHED;
		Query(context, "ROLLBACK");
	}
}

void QuackTransaction::Retain(shared_ptr<QuackSchemaSet> snapshot) {
	lock_guard<mutex> guard(retained_lock);
	if (retained_snapshots.empty() || retained_snapshots.back() != snapshot) {
		retained_snapshots.push_back(std::move(snapshot));
	}
}

optional_ptr<CatalogEntry> QuackTransaction::Retain(unique_ptr<CatalogEntry> entry) {
	lock_guard<mutex> guard(retained_lock);
	retained_entries.push_back(std::move(entry));
	return retained_entries.back().get();
}

QuackTransaction &QuackTransaction::Get(ClientContext &context, Catalog &catalog) {
	return Transaction::Get(context, catalog).Cast<QuackTransaction>();
}

QuackTransaction &QuackTransaction::Get(CatalogTransaction transaction) {
	if (!transaction.transaction) {
		throw InternalException("No transaction!?");
	}
	return transaction.transaction->Cast<QuackTransaction>();
}

unique_ptr<ColumnDataCollection> QuackTransaction::Query(ClientContext &context, const string &query) {
	ForceStart(context);
	return quack_catalog.ExecuteCommandInternal(context, query);
}

} // namespace duckdb
