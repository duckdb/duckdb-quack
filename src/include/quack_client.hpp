#pragma once

#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/logging/logger.hpp"
#include "duckdb/common/serializer/memory_stream.hpp"

#include "client/quack_client_endpoint.hpp"
#include "quack_message.hpp"
#include "quack_log.hpp"
#include "quack_periodic_worker.hpp"

namespace duckdb {
class QuackClientConnection;
class QuackTransport;
struct QuackClientWrapper;

//! The active query's id, for log correlation. Invalid when no query runs (e.g. transaction start).
optional_idx QuackActiveClientQueryId(ClientContext &context);

//! Sends Quack messages to one endpoint and returns the responses. How the bytes travel is the transport's
//! business (see QuackTransport); everything else about a request happens here, once.
class QuackClient {
public:
	//! How long a request waits for the server depends on what it asks for, see ResponseTimeout in
	//! quack_client.cpp.
	//!
	//! A statement, a fetch and a batch of data wait this long, because a server that is still computing or
	//! that holds a sender back sends nothing. Nothing else bounds them: a failed heartbeat does not abort a
	//! request that is waiting, so against a server that is gone they wait this long too.
	static constexpr idx_t REQUEST_TIMEOUT_SECONDS = 86400;
	//! The connection request: the server runs its authentication query before it answers.
	static constexpr idx_t CONNECTION_TIMEOUT_SECONDS = 30;
	//! A heartbeat and a cancel. The server answers these without running a statement, so a silence means it
	//! is gone. Both are sent from places that must not wait: the heartbeat thread is joined on DETACH, and
	//! a cancel is sent from a destructor with the connection locked.
	static constexpr idx_t CONTROL_TIMEOUT_SECONDS = 5;
	//! The final, best-effort DisconnectMessage: a server that is gone must not hold up the destructor.
	static constexpr idx_t TEARDOWN_TIMEOUT_SECONDS = 2;

public:
	QuackClient(DatabaseInstance &db_p, const QuackClientEndpoint &endpoint_p, unique_ptr<QuackTransport> transport_p);
	~QuackClient();

	template <class TARGET>
	unique_ptr<TARGET> Request(optional_ptr<ClientContext> context, unique_ptr<QuackMessage> request_message) {
		auto response_message = RequestInternal(context, std::move(request_message));
		if (response_message->Type() != TARGET::TYPE) {
			if (response_message->Type() == MessageType::ERROR_RESPONSE) {
				// if we get an error throw it immediately
				NoteError(response_message->Cast<ErrorResponse>());
				response_message->Cast<ErrorResponse>().Error().Throw();
			}
			throw IOException("Expected %s message, got %s instead", MessageTypeToString(TARGET::TYPE),
			                  MessageTypeToString(response_message->Type()));
		}
		return unique_ptr_cast<QuackMessage, TARGET>(std::move(response_message));
	}

	//! Invalidate the owning connection if the error says the server's database died. Call before rethrowing.
	void NoteError(const ErrorResponse &error_response);

	//! The connection this client is checked out from - set by QuackClientWrapper. Null for the initial connect
	//! and for a one-shot quack_query.
	void SetOwnerConnection(optional_ptr<const QuackClientConnection> owner_connection_p) {
		owner_connection = owner_connection_p;
	}

	//! POST already-serialized request bytes and return the raw response body, throwing on transport failure.
	//! Lets an async sender serialize on a producer thread and perform the blocking POST from the ASYNC pool;
	//! pass context=nullptr when called off the execution thread.
	//! The bytes say nothing about the message, so this waits REQUEST_TIMEOUT_SECONDS: it is for the fetches
	//! and the batches of data, which need that.
	string PostRaw(optional_ptr<ClientContext> context, const_data_ptr_t data, idx_t size);

	//! Encode a request (inject client_query_id when a query is active, then serialize) into `out`.
	//! Protocol-level and lock-free; the caller owns `out` and any locking around it.
	static void EncodeRequest(optional_ptr<ClientContext> context, QuackMessage &message, MemoryStream &out);

	//! Decode a response body (owned bytes) into a message. Protocol-level and lock-free.
	static unique_ptr<QuackMessage> DecodeResponse(const string &response_body);

	//! Emit a Quack request log entry through `logger`. Pass the query's context logger for per-query
	//! attribution (connection/transaction/query id columns); the db logger only fits context-less
	//! teardown. Safe from an async pool thread when handed a captured context logger.
	void LogRequest(Logger &logger, MessageType request_type, const string &connection_id, optional_idx client_query_id,
	                const string &query, int64_t duration_ms, MessageType response_type, const string &error);

	//! Stamp the logger for this client's HTTP transport-log entries. Set at checkout so a pooled client
	//! (incl. an async send whose pool thread has no ClientContext) logs under the checking-out query.
	void SetRequestLogger(shared_ptr<Logger> logger);

	//! A client for the endpoint. The settings of the context that decide how it reaches the endpoint are read
	//! here, so call this on the thread of that context. It connects on its first request.
	static unique_ptr<QuackClient> GetClient(ClientContext &context, const QuackClientEndpoint &endpoint);

	//! Connects to a resolved endpoint; see QuackClientEndpoint::Resolve for where it and the token come from.
	static shared_ptr<QuackClientConnection> ConnectToServer(ClientContext &context,
	                                                         const QuackClientEndpoint &endpoint, string token,
	                                                         string client_id, idx_t heartbeat_timeout_seconds);

	//! Resolve the effective client_id for a new connection
	static string ResolveClientId(ClientContext &context, optional_ptr<const Value> explicit_value);
	//! Resolve the requested heartbeat lease timeout for a new connection
	static idx_t ResolveHeartbeatTimeout(ClientContext &context, optional_ptr<const Value> explicit_value);

	//! Throw unless `client_id` is either empty ("no client_id") or >= 4 characters
	static void ValidateClientId(const string &client_id);
	//! Heartbeat leases must have a positive timeout.
	static void ValidateHeartbeatTimeout(idx_t heartbeat_timeout_seconds);

private:
	unique_ptr<QuackMessage> RequestInternal(optional_ptr<ClientContext> context,
	                                         unique_ptr<QuackMessage> request_message);
	//! POST bytes and wait `timeout_seconds` for the server, assuming request_mutex is already held.
	string PostRawLocked(optional_ptr<ClientContext> context, const_data_ptr_t data, idx_t size, idx_t timeout_seconds);
	//! Resolve the logger for a request: the context (per-query) logger when available, else the db logger.
	Logger &GetRequestLogger(optional_ptr<ClientContext> context);

private:
	mutex request_mutex;
	MemoryStream write_stream;
	DatabaseInstance &db;
	QuackClientEndpoint endpoint;
	//! HTTP transport-log logger, stamped at checkout (see SetRequestLogger).
	shared_ptr<Logger> request_logger;
	//! See SetOwnerConnection
	optional_ptr<const QuackClientConnection> owner_connection;
	//! Carries the bytes; used with request_mutex held.
	unique_ptr<QuackTransport> transport;
};

class QuackClientConnection : public enable_shared_from_this<QuackClientConnection> {
public:
	QuackClientConnection(unique_ptr<QuackClient> client_p, unique_ptr<QuackClient> heartbeat_client_p,
	                      QuackClientEndpoint endpoint_p, string connection_id_p, idx_t heartbeat_timeout_seconds_p,
	                      idx_t max_connections_cached_p);
	~QuackClientConnection();

	void CancelQuery(hugeint_t query_uuid);

	const string &ConnectionId() const {
		return connection_id;
	}
	//! Where and how this connection reaches its server.
	const QuackClientEndpoint &Endpoint() const {
		return endpoint;
	}
	idx_t HeartbeatTimeoutSeconds() const {
		return heartbeat_timeout_seconds;
	}

	//! Get a client (either a cached one, or open a new one if required).
	//! Throws once the server has told us its database is gone - see MarkServerInvalidated.
	unique_ptr<QuackClientWrapper> GetClient(ClientContext &context) const;
	//! Return a client back to the cache
	void StoreClient(unique_ptr<QuackClient> client_p) const;

	//! The server's database is invalidated, so this connection is a dead end - fail fast on it. Reconnecting
	//! would be worse than useless: an invalidated server cannot run its authentication query either, so it
	//! rejects every reconnect with a misleading "Authentication failed".
	void MarkServerInvalidated() const;
	bool ServerInvalidated() const {
		return server_invalidated;
	}

private:
	friend class QuackClient;

	void StartHeartbeat();
	void SendHeartbeat();
	unique_ptr<QuackClient> TakeClient(ClientContext &context) const;

	QuackClientEndpoint endpoint;
	string connection_id;
	//! Lease timeout accepted by the server during the connection handshake.
	idx_t heartbeat_timeout_seconds;
	mutable mutex lock;
	mutable atomic<bool> server_invalidated {false};
	//! Bounds cached_clients: each cached client holds a persistent socket that pins a server
	//! connection slot, so an unbounded cache would let one attach starve the server's budget.
	idx_t max_connections_cached;
	mutable vector<unique_ptr<QuackClient>> cached_clients;

	//! Only for the heartbeats, and only used on their thread. A heartbeat must get through while statements have
	//! every pooled client checked out, and it must not take one from them.
	unique_ptr<QuackClient> heartbeat_client;
	QuackPeriodicWorker heartbeat;
};

struct QuackClientWrapper {
	QuackClientWrapper(unique_ptr<QuackClient> client, shared_ptr<const QuackClientConnection> client_connection);
	~QuackClientWrapper();

	QuackClient &GetClient();

private:
	unique_ptr<QuackClient> client;
	shared_ptr<const QuackClientConnection> client_connection;
};

} // namespace duckdb
