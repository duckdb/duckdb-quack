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
class QuackLeasedClient;
class QuackTransport;
struct QuackEncodedRequest;

//! The active query's id, for log correlation. Invalid when no query runs (e.g. transaction start).
optional_idx QuackActiveClientQueryId(ClientContext &context);

//! Exchanges Quack messages with one endpoint, over one transport, one at a time. How the bytes travel is the
//! transport's business (see QuackTransport). What an answer means for the session, and for the query that asked,
//! is QuackClientConnection's: a client knows neither, and keeps nothing between two requests.
//!
//! Not thread-safe: a client has one user at a time. That is whoever leased it, the heartbeat thread for its own
//! client, or the connection for a client in the pool, which it uses with its lock held or in its destructor.
class QuackClient {
public:
	//! How long a request waits for the server is up to who sends it: the same message can be worth waiting for
	//! in one place and not in another.
	//!
	//! The default. A statement, a fetch and a batch of data wait this long, because a server that is still
	//! computing or that holds a sender back sends nothing. So does a cancel that a user asks for: the server
	//! answers it when the statement has stopped, and not every statement stops at once. Nothing else bounds
	//! them: a failed heartbeat does not abort a request that is waiting, so against a server that is gone they
	//! wait this long too.
	static constexpr idx_t REQUEST_TIMEOUT_SECONDS = 86400;
	//! The connection request: the server runs its authentication query before it answers.
	static constexpr idx_t CONNECTION_TIMEOUT_SECONDS = 30;
	//! A heartbeat, and the cancel of a statement that its own client gives up. Both are sent from places that
	//! must not wait: the heartbeat thread is joined on DETACH, and such a cancel is sent from a destructor. It
	//! is best effort: when the statement takes longer than this to stop, the server has the cancel all the same.
	static constexpr idx_t CONTROL_TIMEOUT_SECONDS = 5;
	//! The final, best-effort DisconnectMessage: a server that is gone must not hold up the destructor.
	static constexpr idx_t TEARDOWN_TIMEOUT_SECONDS = 2;

public:
	QuackClient(DatabaseInstance &db_p, const QuackClientEndpoint &endpoint_p, unique_ptr<QuackTransport> transport_p);
	~QuackClient();

	//! A client for the endpoint. The settings of the context that decide how it reaches the endpoint are read
	//! here, so call this on the thread of that context. It connects on its first request.
	static unique_ptr<QuackClient> Create(ClientContext &context, const QuackClientEndpoint &endpoint);

	//! Encode a message, to send it now or later. It gets the client_query_id of the active query of `context`, if
	//! there is one. `timeout_seconds` is how long it is going to wait for the server.
	static QuackEncodedRequest Encode(optional_ptr<ClientContext> context, unique_ptr<QuackMessage> message,
	                                  idx_t timeout_seconds = REQUEST_TIMEOUT_SECONDS);

	//! Send a request and return the response, also when that is an error of the server. Throws when there is none.
	//! Needs no context, so an ASYNC-pool thread can call it.
	//!
	//! `logger` is that of the query the request is sent for. Null when it is sent for none (a heartbeat, the
	//! teardown): the Quack log then uses the database's logger, and HTTP is not logged.
	unique_ptr<QuackMessage> Exchange(const QuackEncodedRequest &request, const shared_ptr<Logger> &logger);

	//! Resolve the effective client_id for a new connection
	static string ResolveClientId(ClientContext &context, optional_ptr<const Value> explicit_value);
	//! Resolve the requested heartbeat lease timeout for a new connection
	static idx_t ResolveHeartbeatTimeout(ClientContext &context, optional_ptr<const Value> explicit_value);

	//! Throw unless `client_id` is either empty ("no client_id") or >= 4 characters
	static void ValidateClientId(const string &client_id);
	//! Heartbeat leases must have a positive timeout.
	static void ValidateHeartbeatTimeout(idx_t heartbeat_timeout_seconds);

private:
	//! Write a request and its response to the Quack log.
	void LogRequest(Logger &logger, const QuackMessage &request, const QuackMessage &response, int64_t duration_ms);

private:
	DatabaseInstance &db;
	QuackClientEndpoint endpoint;
	unique_ptr<QuackTransport> transport;
};

//! A request that is serialized before it is sent: built on a thread that has a context, sent from one that has
//! none. Nothing changes it after that, so sending it again sends the same bytes.
struct QuackEncodedRequest {
	//! What the bytes say, for the Quack log. Not serialized again.
	shared_ptr<const QuackMessage> message;
	shared_ptr<MemoryStream> payload;
	//! Where the request starts in the payload, and how long it is.
	idx_t body_start = 0;
	idx_t body_size = 0;
	//! How long it waits for the server, see the constants in QuackClient.
	idx_t timeout_seconds = QuackClient::REQUEST_TIMEOUT_SECONDS;
};

//! Gives a leased client back to its connection, and keeps that connection alive until then.
struct ReturnLeasedClient {
	shared_ptr<const QuackClientConnection> connection;

	void operator()(QuackClient *client) const;
};

//! A session on a Quack server, and the clients that carry its requests. Every response passes here, so this is
//! where it is decided what one means for the session.
class QuackClientConnection : public enable_shared_from_this<QuackClientConnection> {
public:
	QuackClientConnection(unique_ptr<QuackClient> client_p, unique_ptr<QuackClient> heartbeat_client_p,
	                      QuackClientEndpoint endpoint_p, string connection_id_p, idx_t heartbeat_timeout_seconds_p,
	                      idx_t max_connections_cached_p);
	~QuackClientConnection();

	//! Connects to a resolved endpoint; see QuackClientEndpoint::Resolve for where it and the token come from.
	static shared_ptr<QuackClientConnection> Connect(ClientContext &context, const QuackClientEndpoint &endpoint,
	                                                 string token, string client_id, idx_t heartbeat_timeout_seconds);

	void CancelQuery(hugeint_t query_uuid);

	const string &ConnectionId() const {
		return connection_id;
	}
	//! Where and how this connection reaches its server.
	const QuackClientEndpoint &Endpoint() const {
		return endpoint;
	}

	//! Check out a client: a cached one, or a new one if there is none. It goes back when the result is destroyed.
	//! Until then its requests log under the query of `context`.
	//! Throws once the server has told us its database is gone - see server_invalidated.
	QuackLeasedClient Checkout(ClientContext &context) const;

private:
	friend class QuackLeasedClient;
	friend struct ReturnLeasedClient;

	//! Send a request of this session over one of its clients. Throws the error if the server answers with one.
	template <class TARGET>
	unique_ptr<TARGET> Request(QuackClient &client, const QuackEncodedRequest &request,
	                           const shared_ptr<Logger> &logger) const {
		auto response = client.Exchange(request, logger);
		NoteResponse(*response);
		return ExpectResponse<TARGET>(std::move(response));
	}
	//! Take from a response what it says about the session.
	void NoteResponse(const QuackMessage &response) const;

	template <class TARGET>
	static unique_ptr<TARGET> ExpectResponse(unique_ptr<QuackMessage> response) {
		if (response->Type() != TARGET::TYPE) {
			ThrowUnexpectedResponse(*response, TARGET::TYPE);
		}
		return unique_ptr_cast<QuackMessage, TARGET>(std::move(response));
	}
	//! Throws the error the server answered with, or says that the response is of the wrong type.
	[[noreturn]] static void ThrowUnexpectedResponse(const QuackMessage &response, MessageType expected);

	void StartHeartbeat();
	void SendHeartbeat();
	//! Put a client in the cache, or drop it when the cache is full.
	void StoreClient(unique_ptr<QuackClient> client_p) const;

	QuackClientEndpoint endpoint;
	string connection_id;
	//! Lease timeout accepted by the server during the connection handshake.
	idx_t heartbeat_timeout_seconds;
	mutable mutex lock;
	//! The server's database is invalidated, so this connection is a dead end - fail fast on it. Reconnecting
	//! would be worse than useless: an invalidated server cannot run its authentication query either, so it
	//! rejects every reconnect with a misleading "Authentication failed".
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

//! A client that is checked out from a connection for a query: what that query sends its requests with. Destroying
//! it gives the client back.
class QuackLeasedClient {
public:
	//! Holds no client, like one that is moved from.
	QuackLeasedClient() = default;
	QuackLeasedClient(unique_ptr<QuackClient> client, shared_ptr<const QuackClientConnection> connection,
	                  shared_ptr<Logger> logger);

	//! Send a request and wait for the response. Throws the error if the server answers with one.
	template <class TARGET>
	unique_ptr<TARGET> Request(ClientContext &context, unique_ptr<QuackMessage> message,
	                           idx_t timeout_seconds = QuackClient::REQUEST_TIMEOUT_SECONDS) {
		return Request<TARGET>(QuackClient::Encode(context, std::move(message), timeout_seconds));
	}
	//! The same for a request that is already encoded. Needs no context, so an ASYNC-pool thread can call it.
	template <class TARGET>
	unique_ptr<TARGET> Request(const QuackEncodedRequest &request) {
		auto &leased = *client;
		return client.get_deleter().connection->Request<TARGET>(leased, request, logger);
	}

private:
	unique_ptr<QuackClient, ReturnLeasedClient> client;
	//! That of the query. A pool thread has no context to take it from.
	shared_ptr<Logger> logger;
};

} // namespace duckdb
