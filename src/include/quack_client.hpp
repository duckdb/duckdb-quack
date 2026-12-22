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
class QuackClientWrapper;

//! The active query's id, for log correlation. Invalid when no query runs (e.g. transaction start).
optional_idx QuackActiveClientQueryId(ClientContext &context);

//! A request that is serialized before it is sent: built on a thread that has a context, sent from one that has
//! none. Nothing changes it after that, so sending it again sends the same bytes.
struct QuackEncodedRequest {
	//! What the bytes say. Its type decides the deadline, and it is what the Quack log shows. Not serialized again.
	shared_ptr<const QuackMessage> message;
	shared_ptr<MemoryStream> payload;
	//! Where the request starts in the payload, and how long it is.
	idx_t body_start = 0;
	idx_t body_size = 0;
};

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
		return ExpectResponse<TARGET>(RequestInternal(context, std::move(request_message)));
	}

	//! The same for a request that is already encoded. Needs no context, so an ASYNC-pool thread can call it.
	template <class TARGET>
	unique_ptr<TARGET> Request(const QuackEncodedRequest &request) {
		return ExpectResponse<TARGET>(RequestInternal(request));
	}

	//! Encode a message now, to send it later with Request.
	static QuackEncodedRequest Encode(ClientContext &context, unique_ptr<QuackMessage> message);

	//! The connection this client is checked out from - set by QuackClientWrapper. Null for the initial connect
	//! and for a one-shot quack_query.
	void SetOwnerConnection(optional_ptr<const QuackClientConnection> owner_connection_p) {
		owner_connection = owner_connection_p;
	}

	//! The logger for the requests of this client: that of the query that has it checked out, so that a request
	//! sent from a pool thread, which has no ClientContext, logs under that query too. Null when no query has it
	//! (a heartbeat, the teardown): the Quack log then uses the database's logger, and HTTP is not logged.
	void SetRequestLogger(shared_ptr<Logger> logger);

	//! A client for the endpoint. The settings of the context that decide how it reaches the endpoint are read
	//! here, so call this on the thread of that context. It connects on its first request.
	static unique_ptr<QuackClient> Create(ClientContext &context, const QuackClientEndpoint &endpoint);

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
	unique_ptr<QuackMessage> RequestInternal(const QuackEncodedRequest &request);
	//! Every request goes through here: send its bytes, decode the response, log the two. `message` is what the
	//! bytes say. Assumes request_mutex is held.
	unique_ptr<QuackMessage> SendLocked(const QuackMessage &message, const_data_ptr_t data, idx_t size);

	template <class TARGET>
	unique_ptr<TARGET> ExpectResponse(unique_ptr<QuackMessage> response) {
		if (response->Type() != TARGET::TYPE) {
			ThrowUnexpectedResponse(*response, TARGET::TYPE);
		}
		return unique_ptr_cast<QuackMessage, TARGET>(std::move(response));
	}
	//! Throws the error the server answered with, or says that the response is of the wrong type.
	[[noreturn]] void ThrowUnexpectedResponse(const QuackMessage &response, MessageType expected);

	//! Serialize a message into `out`, with the client_query_id of the active query if there is one.
	static void EncodeRequest(optional_ptr<ClientContext> context, QuackMessage &message, MemoryStream &out);
	//! Write a request and its response to the Quack log, see SetRequestLogger.
	void LogRequest(const QuackMessage &request, const QuackMessage &response, int64_t duration_ms);

private:
	mutex request_mutex;
	MemoryStream write_stream;
	DatabaseInstance &db;
	QuackClientEndpoint endpoint;
	//! See SetRequestLogger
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

	//! Check out a client: a cached one, or a new one if there is none. It goes back when the result is destroyed.
	//! Throws once the server has told us its database is gone - see MarkServerInvalidated.
	QuackClientWrapper Checkout(ClientContext &context) const;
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

//! A client that is checked out from a connection. It goes back when this is destroyed.
class QuackClientWrapper {
public:
	//! Holds no client, like one that is moved from.
	QuackClientWrapper() = default;
	QuackClientWrapper(unique_ptr<QuackClient> client, shared_ptr<const QuackClientConnection> client_connection);
	~QuackClientWrapper();
	QuackClientWrapper(QuackClientWrapper &&other) noexcept = default;
	QuackClientWrapper &operator=(QuackClientWrapper &&other) noexcept {
		// what this one held goes back when `other` is destroyed
		std::swap(client, other.client);
		std::swap(client_connection, other.client_connection);
		return *this;
	}

	explicit operator bool() const {
		return client != nullptr;
	}
	QuackClient *operator->() const {
		D_ASSERT(client);
		return client.get();
	}

private:
	unique_ptr<QuackClient> client;
	shared_ptr<const QuackClientConnection> client_connection;
};

} // namespace duckdb
