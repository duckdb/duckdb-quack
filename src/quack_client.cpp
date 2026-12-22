#include "duckdb/common/types/value.hpp"
#include "duckdb/main/client_context.hpp"
#include "duckdb/common/random_engine.hpp"
#include "duckdb/main/database.hpp"
#include "duckdb/main/extension_helper.hpp"
#include "duckdb/parallel/task_scheduler.hpp"

#include "client/quack_http_util_transport.hpp"
#include "client/quack_pinned_transport.hpp"
#include "quack_client.hpp"
#include "quack_session_state.hpp"

namespace duckdb {

static milliseconds HeartbeatInterval(idx_t heartbeat_timeout_seconds, RandomEngine &random) {
	auto interval_ms = heartbeat_timeout_seconds * 1000 / 3;
	return milliseconds(static_cast<int64_t>(interval_ms * random.NextRandom(0.8, 1.2)));
}

void QuackClientConnection::CancelQuery(hugeint_t query_uuid) {
	lock_guard<mutex> guard(lock);
	if (cached_clients.empty()) {
		return;
	}
	// get a cached client, if any
	auto &client = cached_clients.back();
	client->Request<SuccessResponse>(nullptr, make_uniq<CancelRequestMessage>(connection_id, query_uuid));
}

QuackClient::QuackClient(DatabaseInstance &db_p, const QuackClientEndpoint &endpoint_p,
                         unique_ptr<QuackTransport> transport_p)
    : db(db_p), endpoint(endpoint_p), transport(std::move(transport_p)) {
	D_ASSERT(transport);
}

QuackClient::~QuackClient() {
}

optional_idx QuackActiveClientQueryId(ClientContext &context) {
	if (!context.transaction.HasActiveTransaction()) {
		return optional_idx();
	}
	auto raw_query_id = context.transaction.GetActiveQuery();
	if (raw_query_id == DConstants::INVALID_INDEX) {
		return optional_idx();
	}
	return optional_idx(raw_query_id);
}

void QuackClient::EncodeRequest(optional_ptr<ClientContext> context, QuackMessage &message, MemoryStream &out) {
	if (context) {
		// Inject client_query_id from the active query so client and server logs correlate.
		auto client_query_id = QuackActiveClientQueryId(*context);
		if (client_query_id.IsValid()) {
			message.SetClientQueryId(client_query_id);
		}
	}
	message.ToMemoryStream(out);
}

unique_ptr<QuackMessage> QuackClient::DecodeResponse(const string &response_body) {
	MemoryStream read_stream((data_ptr_t)response_body.data(), response_body.size());
	return QuackMessage::FromMemoryStream(read_stream);
}

Logger &QuackClient::GetRequestLogger(optional_ptr<ClientContext> context) {
	return context ? Logger::Get(*context) : Logger::Get(db);
}

void QuackClient::SetRequestLogger(shared_ptr<Logger> logger) {
	request_logger = std::move(logger);
}

void QuackClient::LogRequest(Logger &logger, MessageType request_type, const string &connection_id,
                             optional_idx client_query_id, const string &query, int64_t duration_ms,
                             MessageType response_type, const string &error) {
	if (!logger.ShouldLog(QuackLogType::NAME, QuackLogType::LEVEL)) {
		return;
	}
	// client_id_hash and client_address are server-side fields, so they are empty here.
	auto msg = QuackLogType::ConstructLogMessage(request_type, connection_id, string(), client_query_id, query,
	                                             endpoint.HttpUrl(), duration_ms, response_type, error, string());
	logger.WriteLog(QuackLogType::NAME, QuackLogType::LEVEL, msg);
}

//! How long a request of this type waits for the server, see the constants in QuackClient.
static idx_t ResponseTimeout(MessageType request_type) {
	switch (request_type) {
	case MessageType::HEARTBEAT_REQUEST:
	case MessageType::CANCEL_REQUEST:
		return QuackClient::CONTROL_TIMEOUT_SECONDS;
	case MessageType::CONNECTION_REQUEST:
		return QuackClient::CONNECTION_TIMEOUT_SECONDS;
	case MessageType::DISCONNECT_MESSAGE:
		return QuackClient::TEARDOWN_TIMEOUT_SECONDS;
	default:
		return QuackClient::REQUEST_TIMEOUT_SECONDS;
	}
}

string QuackClient::PostRawLocked(optional_ptr<ClientContext> context, const_data_ptr_t data, idx_t size,
                                  idx_t timeout_seconds) {
	// Every request passes here, whatever the transport: what has to hold for all of them is decided here.
	// A request logs under the query that has this client checked out. The connection request is sent before
	// there is a checkout, so it logs under the context it is sent for.
	auto logger = request_logger;
	if (!logger && context) {
		logger = context->GetContext().GetLoggerPtr();
	}
	QuackTransportRequest request {data, size, std::move(logger), timeout_seconds};
	return transport->Post(request);
}

string QuackClient::PostRaw(optional_ptr<ClientContext> context, const_data_ptr_t data, idx_t size) {
	lock_guard<mutex> guard(request_mutex);
	return PostRawLocked(context, data, size, REQUEST_TIMEOUT_SECONDS);
}

unique_ptr<QuackMessage> QuackClient::RequestInternal(optional_ptr<ClientContext> context,
                                                      unique_ptr<QuackMessage> request_message) {
	D_ASSERT(request_message);

	lock_guard<mutex> guard(request_mutex);

	auto start_time = QuackNowMillis();
	EncodeRequest(context, *request_message, write_stream);
	auto response_body = PostRawLocked(context, write_stream.GetData(), write_stream.GetPosition(),
	                                   ResponseTimeout(request_message->Type()));
	auto response_message = DecodeResponse(response_body);
	auto duration_ms = QuackNowMillis() - start_time;

	string error;
	if (response_message->Type() == MessageType::ERROR_RESPONSE) {
		error = response_message->Cast<ErrorResponse>().ErrorMessage();
	}
	LogRequest(GetRequestLogger(context), request_message->Type(), request_message->ConnectionId(),
	           request_message->ClientQueryId(), request_message->LoggableQuery(), duration_ms,
	           response_message->Type(), error);

	return response_message;
}

static unique_ptr<QuackClient> MakeClient(DatabaseInstance &db, optional_ptr<ClientContext> context,
                                          const QuackClientEndpoint &endpoint) {
	if (!endpoint.SslFingerprint().empty()) {
		// pinned: our own TLS client, nothing from httpfs is involved
		return make_uniq<QuackClient>(db, endpoint, make_uniq<QuackPinnedTransport>(db, endpoint));
	}
	ExtensionHelper::AutoLoadExtension(db, "httpfs");
	if (!db.ExtensionIsLoaded("httpfs")) {
		throw MissingExtensionException("The quack extension requires the httpfs extension to be loaded!");
	}

	return make_uniq<QuackClient>(db, endpoint, make_uniq<QuackHttpUtilTransport>(db, context, endpoint));
}

unique_ptr<QuackClient> QuackClient::GetClient(DatabaseInstance &db, const QuackClientEndpoint &endpoint) {
	return MakeClient(db, nullptr, endpoint);
}

unique_ptr<QuackClient> QuackClient::GetClient(ClientContext &context, const QuackClientEndpoint &endpoint) {
	return MakeClient(*context.db, context, endpoint);
}

QuackClientConnection::QuackClientConnection(DatabaseInstance &db_p, unique_ptr<QuackClient> client_p,
                                             QuackClientEndpoint endpoint_p, string connection_id_p,
                                             idx_t heartbeat_timeout_seconds_p, idx_t max_connections_cached_p)
    : db(db_p), endpoint(std::move(endpoint_p)), connection_id(std::move(connection_id_p)),
      heartbeat_timeout_seconds(heartbeat_timeout_seconds_p), max_connections_cached(max_connections_cached_p) {
	if (client_p) {
		StoreClient(std::move(client_p));
	}
}

QuackClientConnection::~QuackClientConnection() {
	heartbeat.Stop();
	if (!cached_clients.empty()) {
		try {
			auto &client = cached_clients.back();
			// Best effort: a server that is gone does not hold this up, see TEARDOWN_TIMEOUT_SECONDS.
			client->Request<SuccessResponse>(nullptr, make_uniq<DisconnectMessage>(connection_id));
		} catch (...) {
		}
	}
}

void QuackClientConnection::StartHeartbeat() {
	auto random = make_shared_ptr<RandomEngine>();
	heartbeat.Start([this, random] { return HeartbeatInterval(heartbeat_timeout_seconds, *random); },
	                [this] { SendHeartbeat(); });
}

//! A failed attempt is not terminal: the worker swallows the throw and retries next interval.
void QuackClientConnection::SendHeartbeat() {
	auto client = TakeClient(nullptr);
	client->Request<SuccessResponse>(nullptr, make_uniq<HeartbeatRequestMessage>(connection_id));
	StoreClient(std::move(client));
}

void QuackClient::ValidateClientId(const string &client_id) {
	// An empty client_id means "no client_id" (opt-out); anything non-empty must carry a little entropy,
	// mirroring the >= 4 minimum the server enforces on its token.
	if (!client_id.empty() && client_id.size() < 4) {
		throw InvalidInputException("client_id must be at least 4 characters long");
	}
}

string QuackClient::ResolveClientId(ClientContext &context, optional_ptr<const Value> explicit_value) {
	if (explicit_value) {
		if (explicit_value->IsNull()) {
			throw InvalidInputException("client_id cannot be null");
		}
		return explicit_value->GetValue<string>();
	}
	// No explicit value -> fall back to the precomputed default (set from $QUACK_CLIENT_ID or a random
	// per-instance id at load time). An empty setting means the deployment opted out of a default.
	Value setting_val;
	if (context.TryGetCurrentSetting("quack_default_client_id", setting_val) && !setting_val.IsNull()) {
		return setting_val.GetValue<string>();
	}
	return string();
}

void QuackClient::ValidateHeartbeatTimeout(idx_t heartbeat_timeout_seconds) {
	if (heartbeat_timeout_seconds == 0) {
		throw InvalidInputException("heartbeat_timeout must be greater than zero");
	}
	if (heartbeat_timeout_seconds > MAX_HEARTBEAT_TIMEOUT_SECONDS) {
		throw InvalidInputException("heartbeat_timeout is too large");
	}
}

idx_t QuackClient::ResolveHeartbeatTimeout(ClientContext &context, optional_ptr<const Value> explicit_value) {
	Value timeout_value;
	if (explicit_value) {
		if (explicit_value->IsNull()) {
			throw InvalidInputException("heartbeat_timeout cannot be null");
		}
		timeout_value = *explicit_value;
	} else if (!context.TryGetCurrentSetting("quack_default_heartbeat_timeout", timeout_value) ||
	           timeout_value.IsNull()) {
		throw InternalException("quack_default_heartbeat_timeout is not registered");
	}
	auto timeout_seconds = timeout_value.GetValue<idx_t>();
	ValidateHeartbeatTimeout(timeout_seconds);
	return timeout_seconds;
}

shared_ptr<QuackClientConnection> QuackClient::ConnectToServer(ClientContext &context,
                                                               const QuackClientEndpoint &endpoint, string token,
                                                               string client_id, idx_t heartbeat_timeout_seconds) {
	// Single choke point for every connection path (ATTACH + quack_query), so a malformed client_id is
	// rejected here regardless of where it came from.
	ValidateClientId(client_id);
	ValidateHeartbeatTimeout(heartbeat_timeout_seconds);
	if (token.empty()) {
		throw InvalidInputException("Could not find a Quack authentication token");
	}

	// open a HTTP client to the server
	auto client = QuackClient::GetClient(context, endpoint);

	// submit the connection request
	auto connection_request_response = client->Request<ConnectionResponseMessage>(
	    context, make_uniq<ConnectionRequestMessage>(token, std::move(client_id), heartbeat_timeout_seconds));
	// Validate the server's selected protocol version before trusting the connection (client speaks QUACK_VERSION).
	if (connection_request_response->QuackVersion() != QUACK_VERSION) {
		throw IOException("Incompatible Quack protocol version: server uses %llu, client supports %llu",
		                  connection_request_response->QuackVersion(), QUACK_VERSION);
	}
	auto accepted_heartbeat_timeout_seconds = connection_request_response->HeartbeatTimeoutSeconds();
	ValidateHeartbeatTimeout(accepted_heartbeat_timeout_seconds);
	// success! we got a connection id
	auto connection_id = connection_request_response->ConnectionId();
	// Cache at most one client per async send slot: pending SEND_DATA tasks can check out far more
	// clients than ever POST concurrently, and each cached client pins a server connection slot.
	idx_t pool_size = MaxValue<idx_t>(1, (idx_t)TaskScheduler::GetScheduler(context).NumberOfAsyncThreads());
	auto connection =
	    make_shared_ptr<QuackClientConnection>(*context.db, std::move(client), endpoint, std::move(connection_id),
	                                           accepted_heartbeat_timeout_seconds, pool_size);
	connection->StartHeartbeat();
	return connection;
}

unique_ptr<QuackClient> QuackClientConnection::TakeClient(optional_ptr<ClientContext> context) const {
	unique_ptr<QuackClient> result;
	{
		lock_guard<mutex> guard(lock);
		if (!cached_clients.empty()) {
			result = std::move(cached_clients.back());
			cached_clients.pop_back();
		}
	}
	if (!result) {
		// for the context that needs it, if there is one: see QuackClient::GetClient
		result = context ? QuackClient::GetClient(*context, endpoint) : QuackClient::GetClient(db, endpoint);
	}
	result->SetRequestLogger(context ? context->GetContext().GetLoggerPtr() : nullptr);
	return result;
}

unique_ptr<QuackClientWrapper> QuackClientConnection::GetClient(ClientContext &context) const {
	if (server_invalidated) {
		throw InvalidInputException(
		    "The Quack server at %s invalidated its database, so this attached database is gone with it. The "
		    "server has to be restarted; DETACH and ATTACH again to use it afterwards.",
		    endpoint.Address().ToString());
	}
	// An in-process server shares the attached catalogs with its clients. A statement it runs for connection X
	// must not send a request over X: it would supersede itself and hang.
	if (auto session_state = QuackSessionState::Get(context)) {
		if (session_state->ConnectionId() == connection_id) {
			throw InvalidInputException("A statement cannot route back through its own connection (database %s is "
			                            "attached through the connection this statement runs for)",
			                            endpoint.Address().ToString());
		}
	}
	auto result = TakeClient(context);
	return make_uniq<QuackClientWrapper>(std::move(result), shared_from_this());
}

void QuackClient::NoteError(const ErrorResponse &error_response) {
	if (error_response.MustInvalidate() && owner_connection) {
		owner_connection->MarkServerInvalidated();
	}
}

void QuackClientConnection::MarkServerInvalidated() const {
	server_invalidated = true;
}

void QuackClientConnection::StoreClient(unique_ptr<QuackClient> client_p) const {
	lock_guard<mutex> guard(lock);
	if (cached_clients.size() >= max_connections_cached) {
		// Beyond the cap, drop the client: destroying it closes its persistent socket, freeing the
		// server-side connection slot instead of retaining an idle keep-alive the server must carry.
		return;
	}
	// A pooled client has no owning query; drop the stamp so later teardown doesn't log under it.
	client_p->SetRequestLogger(nullptr);
	cached_clients.push_back(std::move(client_p));
}

QuackClientWrapper::QuackClientWrapper(unique_ptr<QuackClient> client_p,
                                       shared_ptr<const QuackClientConnection> client_connection_p)
    : client(std::move(client_p)), client_connection(std::move(client_connection_p)) {
	// while checked out, the client knows which attachment it serves, so an error that kills the server can
	// mark that attachment dead (see QuackClient::NoteError)
	client->SetOwnerConnection(client_connection.get());
}

QuackClientWrapper::~QuackClientWrapper() {
	client->SetOwnerConnection(nullptr);
	client_connection->StoreClient(std::move(client));
}

QuackClient &QuackClientWrapper::GetClient() {
	return *client;
}

} // namespace duckdb
