#include "common/quack_common_functions.hpp"

#include "common/quack_address.hpp"
#include "common/quack_namegen.hpp"
#include "duckdb/common/random_engine.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/execution/expression_executor_state.hpp"
#include "duckdb/function/scalar_function.hpp"
#include "duckdb/main/extension/extension_loader.hpp"

namespace duckdb {

namespace {
//===--------------------------------------------------------------------===//
// UriParser
//===--------------------------------------------------------------------===//
void UriParser(const DataChunk &args, ExpressionState &, Vector &result) {
	if (!args.AllConstant()) {
		throw InvalidInputException("quack_uri_parser expects all arguments to be constant");
	}
	QuackAddress address(args.GetValue(0, 0).GetValue<string>());
	auto ssl = args.GetValue(1, 0).GetValue<bool>();

	result.SetValue(0, Value::STRUCT({{"host", Value(address.Host())},
	                                  {"port", Value::USMALLINT(address.Port())},
	                                  {"ipv6", Value::BOOLEAN(address.IPv6())},
	                                  {"ssl", Value::BOOLEAN(ssl)},
	                                  {"url", Value(address.HttpUrl(ssl) + address.Prefix())},
	                                  {"prefix", Value(address.Prefix())},
	                                  {"endpoint", Value(address.HttpUrl(ssl) + address.EndpointPath())}}));
	result.SetVectorType(VectorType::CONSTANT_VECTOR);
}

//===--------------------------------------------------------------------===//
// WhoamiRandomName
//===--------------------------------------------------------------------===//
struct WhoamiRandomNameLocalState : public FunctionLocalState {
	RandomEngine engine;
};

unique_ptr<FunctionLocalState> WhoamiRandomNameInitLocalState(ExpressionState &, const BoundFunctionExpression &,
                                                              optional_ptr<const FunctionData>) {
	return make_uniq<WhoamiRandomNameLocalState>();
}

void WhoamiRandomName(const DataChunk &args, ExpressionState &state, Vector &result) {
	auto &lstate = ExecuteFunctionState::GetFunctionState(state)->Cast<WhoamiRandomNameLocalState>();

	result.SetVectorType(VectorType::FLAT_VECTOR);
	auto names = FlatVector::Writer<string_t>(result, args.size());
	for (idx_t i = 0; i < args.size(); i++) {
		names.WriteValue(string_t(QuackNodeName(lstate.engine.NextRandomInteger())));
	}
}

//===--------------------------------------------------------------------===//
// Function creation
//===--------------------------------------------------------------------===//
ScalarFunction ParseUriFunction() {
	ScalarFunction function("quack_uri_parser", {LogicalType::VARCHAR, LogicalType::BOOLEAN},
	                        LogicalType::STRUCT({{"host", LogicalType::VARCHAR},
	                                             {"port", LogicalType::USMALLINT},
	                                             {"ipv6", LogicalType::BOOLEAN},
	                                             {"ssl", LogicalType::BOOLEAN},
	                                             {"url", LogicalType::VARCHAR},
	                                             {"prefix", LogicalType::VARCHAR},
	                                             {"endpoint", LogicalType::VARCHAR}}),
	                        UriParser);
	function.SetFallible();
	return function;
}

ScalarFunction WhoamiRandomNameFunction() {
	ScalarFunction function("whoami_random_name", {}, LogicalType::VARCHAR, WhoamiRandomName, nullptr, nullptr,
	                        WhoamiRandomNameInitLocalState);
	function.SetStability(FunctionStability::VOLATILE);
	return function;
}
} // namespace

void QuackCommonFunctions::Register(ExtensionLoader &loader) {
	loader.RegisterFunction(ParseUriFunction());
	loader.RegisterFunction(WhoamiRandomNameFunction());
}

} // namespace duckdb
