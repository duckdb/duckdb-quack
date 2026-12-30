#include "quack_cancel.hpp"
#include "duckdb.hpp"
#include "quack_client.hpp"
#include "quack_message.hpp"
#include "storage/quack_catalog.hpp"

namespace duckdb {

struct QuackCancelBindData : FunctionData {
	string target_connection_id;
	string server_uri;
	bool cancelled = false;
	bool finished = false;

	explicit QuackCancelBindData(string connection_id_p, bool cancelled_p)
	    : target_connection_id(std::move(connection_id_p)), cancelled(cancelled_p) {
	}

	unique_ptr<FunctionData> Copy() const override {
		auto result = make_uniq<QuackCancelBindData>(target_connection_id, cancelled);
		result->finished = finished;
		return result;
	}
	bool Equals(const FunctionData &other_p) const override {
		return target_connection_id == other_p.Cast<QuackCancelBindData>().target_connection_id;
	}
};

static unique_ptr<FunctionData> QuackCancelBind(ClientContext &context, TableFunctionBindInput &input,
                                                vector<LogicalType> &return_types, vector<Identifier> &names) {
	if (input.inputs[0].IsNull() || input.inputs[1].IsNull()) {
		throw BinderException("quack_cancel arguments cannot be NULL");
	}

	auto target_connection_id = input.inputs[1].GetValue<string>();

	return_types = {LogicalType::VARCHAR, LogicalType::BOOLEAN};
	names = {"connection_id", "cancelled"};

	// get the quack catalog
	auto &catalog = QuackCatalog::GetQuackCatalog(context, input.inputs[0]);
	auto client_connection = catalog.Cast<QuackCatalog>().GetClientConnection();

	auto client = client_connection->Checkout(context);

	// Target connection goes in the header; zero UUID = cancel whatever is running.
	// The answer comes when the statement has stopped. The user asked for that, so wait for it as for a statement.
	auto response = client.Request<SuccessResponse>(
	    context, make_uniq<CancelRequestMessage>(target_connection_id, hugeint_t {0, 0}));
	return make_uniq<QuackCancelBindData>(std::move(target_connection_id), true);
}

static void QuackCancelScan(ClientContext &, TableFunctionInput &input, DataChunk &output) {
	auto &data = input.bind_data->CastNoConst<QuackCancelBindData>();
	if (data.finished) {
		return;
	}
	data.finished = true;
	output.data[0].SetValue(0, data.target_connection_id);
	output.data[1].SetValue(0, Value::BOOLEAN(data.cancelled));
	output.SetChildCardinality(1);
}

TableFunction QuackCancelFunction::GetFunction() {
	return TableFunction("quack_cancel",
	                     FunctionSignature()
	                         .AddPositionalOnly("catalog", LogicalType::VARCHAR)
	                         .AddPositionalOnly("connection_id", LogicalType::VARCHAR),
	                     QuackCancelScan, QuackCancelBind);
}

} // namespace duckdb
