
#include "common/quack_address.hpp"
#include "duckdb/common/exception.hpp"
#include "duckdb/common/file_system.hpp"
#include "duckdb/common/helper.hpp"
#include "duckdb/common/identifier.hpp"
#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/typedefs.hpp"
#include "duckdb/common/types.hpp"
#include "duckdb/common/unique_ptr.hpp"
#include "duckdb/function/function_set.hpp"
#include "duckdb/function/scalar_function.hpp"
#include "duckdb/function/table_function.hpp"

#include "duckdb/main/client_context.hpp"
#include "duckdb/main/extension/extension_loader.hpp"
#include "duckdb/main/secret/secret_manager.hpp"
#include "quack_random.hpp"
#include "quack_secret.hpp"
#include "quack_storage.hpp"
#include "server/quack_listen_options.hpp"
#include "server/quack_server_tls.hpp"
#include <filesystem>
#include <utility>
#include "server/quack_server_functions.hpp"

namespace duckdb {

namespace {

struct RunOnceGlobalState : GlobalTableFunctionState {
	bool done = false;
};

unique_ptr<GlobalTableFunctionState> RunOnceInitGlobal(ClientContext &context, TableFunctionInitInput &input) {
	return make_uniq<RunOnceGlobalState>();
}

//===--------------------------------------------------------------------===//
// Serve
//===--------------------------------------------------------------------===//
struct ServeInfo {
	void ParseServeParameters(Identifier &key, Value &val) {
		if (val.IsNull()) {
			return;
		}
		if (key == "disable_ssl") {
			disable_ssl = val.GetValue<bool>();
		}
		if (key == "ssl_cert_file") {
			ssl_cert_file = val.GetValue<string>();
		}
		if (key == "ssl_key_file") {
			ssl_key_file = val.GetValue<string>();
		}
		if (key == "allow_other_hostname") {
			allow_other_hostname = val.GetValue<bool>();
		}
		if (key == "token") {
			token = val.GetValue<string>();
		}
		if (key == "secret") {
			secret = &val;
		}
		if (key == "create_secret_if_not_exists") {
			create_secret_if_not_exists = val.GetValue<bool>();
		}
	}

	//!
	bool allow_other_hostname = false;
	//!
	optional<bool> disable_ssl;
	//!
	string ssl_cert_file;
	//!
	string ssl_key_file;
	//!
	optional<string> token;
	//!
	optional_ptr<const Value> secret;
	//!
	bool create_secret_if_not_exists = false;
};

struct ServeBindData : TableFunctionData {
	explicit ServeBindData(QuackListenOptions options_p, bool create_secret)
	    : options(std::move(options_p)), create_secret(create_secret) {
	}

	QuackListenOptions options;
	bool create_secret;
};

//! Returns the secret that supplies either/and the token and the address.
unique_ptr<SecretEntry> FetchSecret(ClientContext &context, const ServeInfo &info,
                                    const optional<QuackAddress> &address) {
	if (info.token && info.secret) {
		throw InvalidInputException("Cannot specify both token and secret.");
	}
	if (address) {
		return QuackSecret::Find(context, info.secret, address->ToString());
	}
	// without an address the secret decides where we listen, if there is not more than one secret.
	return QuackSecret::Find(context, info.secret, QuackAddress::DEFAULT_URI,
	                         QuackSecret::DefaultLookup::ALLOW_SINGLE_SECRET);
}

//! Determine if we use the address from user input, a secret, or the default.
QuackAddress ListenAddress(const optional<QuackAddress> &address, optional_ptr<const SecretEntry> secret) {
	if (address) {
		return *address;
	}

	string endpoint;
	if (secret && QuackSecret::TryGetEndpoint(*secret, endpoint)) {
		return QuackAddress(endpoint);
	}

	return QuackAddress(QuackAddress::DEFAULT_URI);
}

QuackServerTlsConfig ServeTls(ClientContext &context, const ServeInfo &info, const QuackAddress &address) {
	if (info.ssl_cert_file.empty() != info.ssl_key_file.empty()) {
		throw InvalidInputException("ssl_cert_file and ssl_key_file must be specified together");
	}
	if (!info.ssl_cert_file.empty()) {
		if (info.disable_ssl && *info.disable_ssl) {
			throw InvalidInputException("ssl_cert_file and ssl_key_file serve over HTTPS and cannot be combined "
			                            "with disable_ssl");
		}
		auto &fs = FileSystem::GetFileSystem(context);
		return QuackServerTlsConfig::Certificate(fs, info.ssl_cert_file, info.ssl_key_file);
	}

	auto ssl = info.disable_ssl ? !*info.disable_ssl : !address.IsLocal();
	return ssl ? QuackServerTlsConfig::DefaultCertificate() : QuackServerTlsConfig::Disabled();
}

string ResolveToken(ClientContext &context, const ServeInfo &info, optional_ptr<const SecretEntry> secret) {
	if (info.token) {
		return *info.token;
	}
	if (secret) {
		return QuackSecret::GetToken(*secret);
	}
	return QuackRandomToken(*context.db);
}

unique_ptr<FunctionData> ServeBind(ClientContext &context, TableFunctionBindInput &input,
                                   vector<LogicalType> &return_types, vector<Identifier> &names) {
#ifdef __EMSCRIPTEN__
	throw NotImplementedException("quack_serve is currently not implemented for the wasm platform, consider connecting "
	                              "to already available endpoint");
#endif
	names = {"listen_uri", "listen_url", "auth_token"};
	return_types = {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR};

	optional<QuackAddress> address;
	if (!input.inputs.empty()) {
		auto &uri = input.inputs[0];
		if (uri.IsNull() || uri.GetValue<string>().empty()) {
			throw InvalidInputException("Invalid listen string specified");
		}
		address = QuackAddress(uri.GetValue<string>());
	}

	ServeInfo info;
	for (auto &[key, value] : input.named_parameters) {
		info.ParseServeParameters(key, value);
	}

	auto secret = FetchSecret(context, info, address);
	address = ListenAddress(address, secret.get());
	auto tls = ServeTls(context, info, *address);
	auto token = ResolveToken(context, info, secret.get());

	QuackListenOptions options(std::move(*address), std::move(token), std::move(tls), info.allow_other_hostname);
	auto create_secret = info.create_secret_if_not_exists && !info.secret && !secret;
	return make_uniq<ServeBindData>(std::move(options), create_secret);
}

void Serve(ClientContext &context, TableFunctionInput &input, DataChunk &output) {
	auto &global = input.global_state->Cast<RunOnceGlobalState>();
	if (global.done) {
		return;
	}

	auto &bind_data = input.bind_data->Cast<ServeBindData>();
	auto &server = QuackStorageExtensionInfo::GetState(*context.db).CreateServer(context, bind_data.options);
	if (bind_data.create_secret) {
		// only once the server is actually up: a token that never made it onto a socket is not worth persisting
		QuackSecret::CreateDefault(context, bind_data.options.Token());
	}

	auto &address = server.ListenAddress();
	output.data[0].Append(Value(address.ToString()));
	output.data[1].Append(Value(address.HttpUrl(server.TlsEnabled())));
	output.data[2].Append(Value(bind_data.options.Token()));

	global.done = true;
}

//===--------------------------------------------------------------------===//
// Stop
//===--------------------------------------------------------------------===//
struct StopBindData : TableFunctionData {
	explicit StopBindData(QuackAddress listen_address_p) : listen_address(std::move(listen_address_p)) {
	}

	const QuackAddress listen_address;
};

unique_ptr<FunctionData> StopBind(ClientContext &context, TableFunctionBindInput &input,
                                  vector<LogicalType> &return_types, vector<Identifier> &names) {
	auto &uri_value = input.inputs[0];
	auto listen_uri = uri_value.IsNull() ? string() : uri_value.GetValue<string>();
	if (listen_uri.empty()) {
		throw InvalidInputException("Invalid listen string specified");
	}

	names = {"status"};
	return_types = {LogicalType::VARCHAR};

	return make_uniq<StopBindData>(QuackAddress(listen_uri));
}

void Stop(ClientContext &context, TableFunctionInput &input, DataChunk &output) {
	auto &global = input.global_state->Cast<RunOnceGlobalState>();
	auto &bind_data = input.bind_data->Cast<StopBindData>();
	if (global.done) {
		return;
	}

	auto &listen_address = bind_data.listen_address;
	const auto stopped = QuackStorageExtensionInfo::GetState(*context.db).StopServer(listen_address);
	const auto message = stopped ? "Stopped listening on %s" : "No server found listening on %s";
	output.data[0].Append(Value(StringUtil::Format(message, listen_address.ToString())));

	global.done = true;
}

//===--------------------------------------------------------------------===//
// ServerList
//===--------------------------------------------------------------------===//
struct ServerListGlobalState : GlobalTableFunctionState {
	vector<QuackStorageExtensionInfo::ServerSnapshot> servers;
	idx_t offset = 0;
};

unique_ptr<FunctionData> ServerListBind(ClientContext &context, TableFunctionBindInput &input,
                                        vector<LogicalType> &return_types, vector<Identifier> &names) {
	names = {"listen_uri", "listen_url", "host", "port", "active_connections", "info"};
	return_types = {LogicalType::VARCHAR, LogicalType::VARCHAR,
	                LogicalType::VARCHAR, LogicalType::USMALLINT,
	                LogicalType::UBIGINT, LogicalType::MAP(LogicalType::VARCHAR, LogicalType::VARCHAR)};
	return nullptr;
}

unique_ptr<GlobalTableFunctionState> ServerListInitGlobal(ClientContext &context, TableFunctionInitInput &input) {
	auto state = make_uniq<ServerListGlobalState>();
	state->servers = QuackStorageExtensionInfo::GetState(*context.db).ListServers();
	return std::move(state);
}

void ServerList(ClientContext &context, TableFunctionInput &input, DataChunk &output) {
	auto &global = input.global_state->Cast<ServerListGlobalState>();
	auto &servers = global.servers;

	for (idx_t count = 0; global.offset < servers.size() && count < STANDARD_VECTOR_SIZE; global.offset++, count++) {
		auto &server = servers[global.offset];
		output.data[0].Append(Value(server.listen_uri));
		output.data[1].Append(Value(server.listen_url));
		output.data[2].Append(Value(server.host));
		output.data[3].Append(Value::USMALLINT(server.port));
		output.data[4].Append(Value::UBIGINT(server.active_connections));
		output.data[5].Append(Value::MAP(server.info));
	}
}

//===--------------------------------------------------------------------===//
// ActiveConnections
//===--------------------------------------------------------------------===//
struct ActiveConnectionsGlobalState : GlobalTableFunctionState {
	vector<QuackConnectionSnapshot> connections;
	idx_t offset = 0;
};

string QueryStateToString(QuackQueryState state) {
	switch (state) {
	case QuackQueryState::IDLE:
		return "idle";
	case QuackQueryState::ACTIVE:
		return "active";
	case QuackQueryState::FINISHED:
		return "finished";
	case QuackQueryState::CANCELLED:
		return "cancelled";
	default:
		return "unknown";
	}
}

unique_ptr<FunctionData> ActiveConnectionsBind(ClientContext &context, TableFunctionBindInput &input,
                                               vector<LogicalType> &return_types, vector<Identifier> &names) {
	names = {"server_id", "connection_id", "query", "state", "client_id_hash", "cached_rows", "query_started_at"};
	return_types = {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR,  LogicalType::VARCHAR,
	                LogicalType::VARCHAR, LogicalType::BIGINT,  LogicalType::TIMESTAMP};
	return nullptr;
}

unique_ptr<GlobalTableFunctionState> ActiveConnectionsInitGlobal(ClientContext &context,
                                                                 TableFunctionInitInput &input) {
	auto state = make_uniq<ActiveConnectionsGlobalState>();
	state->connections = QuackStorageExtensionInfo::GetState(*context.db).GetActiveConnectionSnaps();
	return std::move(state);
}

void ActiveConnections(ClientContext &context, TableFunctionInput &input, DataChunk &output) {
	auto &global = input.global_state->Cast<ActiveConnectionsGlobalState>();
	auto &connections = global.connections;

	for (idx_t count = 0; global.offset < connections.size() && count < STANDARD_VECTOR_SIZE;
	     global.offset++, count++) {
		auto &connection = connections[global.offset];
		auto idle = connection.query_state == QuackQueryState::IDLE;
		output.data[0].Append(Value(connection.server_id));
		output.data[1].Append(Value(connection.connection_id));
		output.data[2].Append(Value(connection.sql_query));
		output.data[3].Append(Value(QueryStateToString(connection.query_state)));
		output.data[4].Append(connection.client_id_hash.empty() ? Value(LogicalType::VARCHAR)
		                                                        : Value(connection.client_id_hash));
		output.data[5].Append(connection.cached_rows.IsValid()
		                          ? Value::BIGINT(NumericCast<int64_t>(connection.cached_rows.GetIndex()))
								  : Value(LogicalType::BIGINT));
		output.data[6].Append(idle ? Value(LogicalType::TIMESTAMP) : Value::TIMESTAMP(connection.query_started_at));
	}
}

//===--------------------------------------------------------------------===//
// GenerateKeys
//===--------------------------------------------------------------------===//
struct GenerateKeysBindData : TableFunctionData {
	explicit GenerateKeysBindData(string directory_p) : directory(std::move(directory_p)) {
	}

	const string directory;
};

unique_ptr<FunctionData> GenerateKeysBind(ClientContext &context, TableFunctionBindInput &input,
                                          vector<LogicalType> &return_types, vector<Identifier> &names) {
	names = {"cert_file", "key_file", "fingerprint", "status"};
	return_types = {LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR, LogicalType::VARCHAR};

	string directory;
	for (auto &[key, value] : input.named_parameters) {
		if (key == "directory" && !value.IsNull()) {
			directory = value.GetValue<string>();
			if (directory.empty()) {
				throw InvalidInputException("Invalid certificate directory specified");
			}
		}
	}

	return make_uniq<GenerateKeysBindData>(std::move(directory));
}

void GenerateKeys(ClientContext &context, TableFunctionInput &input, DataChunk &output) {
	auto &global = input.global_state->Cast<RunOnceGlobalState>();
	auto &bind_data = input.bind_data->Cast<GenerateKeysBindData>();
	if (global.done) {
		return;
	}

	bool generated;
	auto &fs = FileSystem::GetFileSystem(context);
	auto cert = QuackServerCertificate::GetOrGenerate(fs, bind_data.directory, generated);

	output.data[0].Append(Value(cert.cert_file));
	output.data[1].Append(Value(cert.key_file));
	output.data[2].Append(Value(cert.Fingerprint()));

	auto directory = StringUtil::GetFilePath(cert.cert_file);
	auto status = generated ? "Key files generated in %s" : "Key file(s) exist in %s - remove to recreate them";
	output.data[3].Append(Value(StringUtil::Format(status, directory)));

	global.done = true;
}

//===--------------------------------------------------------------------===//
// Default authentication and authorization
//===--------------------------------------------------------------------===//
//! Compares without stopping at the first difference to prevent exposing a timing oracle.
bool TimingSafeEqual(const string &a, const string &b) {
	if (a.size() != b.size()) {
		return false;
	}
	volatile unsigned char result = 0;
	for (size_t i = 0; i < a.size(); i++) {
		result |= static_cast<unsigned char>(a[i]) ^ static_cast<unsigned char>(b[i]);
	}
	return result == 0;
}

//! The default quack_authentication_function: whether the client sent the token of the server.
void CheckToken(const DataChunk &args, ExpressionState &state, Vector &result) {
	auto client_token = args.GetValue(1, 0).GetValue<string>();
	auto server_token = args.GetValue(2, 0).GetValue<string>();

	result.SetValue(0, Value::BOOLEAN(TimingSafeEqual(client_token, server_token)));
}

//! The default quack_authorization_function: every query runs as it was sent.
void NopAuthorization(const DataChunk &args, ExpressionState &, Vector &result) {
	result.SetValue(0, args.GetValue(1, 0));
}

//===--------------------------------------------------------------------===//
// Function creation
//===--------------------------------------------------------------------===//
TableFunctionSet ServeFunction() {
	TableFunctionSet set("quack_serve");
	auto add_options = [](FunctionSignature &signature) -> FunctionSignature & {
		return signature.WithTypedKwargs("options", [&](TypedKwargs &options) {
			options.Add("disable_ssl", LogicalType::BOOLEAN)
			    .Add("ssl_cert_file", LogicalType::VARCHAR)
			    .Add("ssl_key_file", LogicalType::VARCHAR)
			    .Add("allow_other_hostname", LogicalType::BOOLEAN)
			    .Add("token", LogicalType::VARCHAR)
			    .Add("secret", LogicalType::VARCHAR)
			    .Add("create_secret_if_not_exists", LogicalType::BOOLEAN);
		});
	};

	// the listening URI is optional - ServeBind defaults it when the overload without it is chosen
	FunctionSignature with_uri;
	add_options(with_uri.AddParameter("listen_uri", LogicalType::VARCHAR));
	set.AddFunction(TableFunction("quack_serve", std::move(with_uri), Serve, ServeBind, RunOnceInitGlobal));

	FunctionSignature without_uri;
	add_options(without_uri);
	set.AddFunction(TableFunction("quack_serve", std::move(without_uri), Serve, ServeBind, RunOnceInitGlobal));

	return set;
}

TableFunction StopFunction() {
	FunctionSignature signature;
	signature.AddParameter("listen_uri", LogicalType::VARCHAR);
	return TableFunction("quack_stop", std::move(signature), Stop, StopBind, RunOnceInitGlobal);
}

TableFunction ServerListFunction() {
	return TableFunction("quack_server_list", {}, ServerList, ServerListBind, ServerListInitGlobal);
}

TableFunction ActiveConnectionsFunction() {
	return TableFunction("quack_active_connections", {}, ActiveConnections, ActiveConnectionsBind,
	                     ActiveConnectionsInitGlobal);
}

TableFunction GenerateKeysFunction() {
	FunctionSignature signature;
	signature.WithTypedKwargs("options", [&](TypedKwargs &options) { options.Add("directory", LogicalType::VARCHAR); });
	return TableFunction("quack_generate_keys", std::move(signature), GenerateKeys, GenerateKeysBind,
	                     RunOnceInitGlobal);
}

ScalarFunction CheckTokenFunction() {
	ScalarFunction function("quack_check_token",
	                        {/* connection id */ LogicalType::VARCHAR, /* auth string */ LogicalType::VARCHAR,
	                         /* token */ LogicalType::VARCHAR},
	                        LogicalType::BOOLEAN, CheckToken);
	function.SetVolatile();
	return function;
}

ScalarFunction NopAuthorizationFunction() {
	ScalarFunction function("quack_nop_authorization",
	                        {/* connection id */ LogicalType::VARCHAR, /* query string */ LogicalType::VARCHAR},
	                        LogicalType::VARCHAR, NopAuthorization);
	function.SetVolatile();
	return function;
}

} // namespace

void QuackServerFunctions::Register(ExtensionLoader &loader) {
	loader.RegisterFunction(ServeFunction());
	loader.RegisterFunction(StopFunction());
	loader.RegisterFunction(ServerListFunction());
	loader.RegisterFunction(ActiveConnectionsFunction());
	loader.RegisterFunction(GenerateKeysFunction());
	loader.RegisterFunction(CheckTokenFunction());
	loader.RegisterFunction(NopAuthorizationFunction());
}

} // namespace duckdb
