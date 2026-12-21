//===----------------------------------------------------------------------===//
//
//
// client/quack_transport.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/optional_ptr.hpp"
#include "duckdb/common/shared_ptr.hpp"
#include "duckdb/common/string.hpp"
#include "duckdb/common/typedefs.hpp"

namespace duckdb {

class ClientContext;
class Logger;

//! One request as a transport sees it: bytes to send, and what the client knows about the call.
struct QuackTransportRequest {
	//! The serialized request message.
	const_data_ptr_t data;
	idx_t size;
	//! The context the request is sent for. Null off the execution thread and at teardown: the transport then
	//! falls back to the database.
	optional_ptr<ClientContext> context;
	//! Where the transport logs this request, see QuackClient::SetRequestLogger. Null when no query has the
	//! client checked out.
	shared_ptr<Logger> logger;
	//! The request is the final, best-effort DisconnectMessage, see QuackClient::PrepareTeardownRequest. The
	//! transport has to bound it, so that a gone or half-open peer cannot block the caller for the full request
	//! timeout.
	bool teardown;
};

//! How the bytes of a request reach the server. A transport knows HTTP and nothing about Quack messages:
//! encoding, decoding, the Quack log and the locking are QuackClient's.
class QuackTransport {
public:
	//! The media type of a serialized Quack message. Every request carries it as its Content-Type.
	static constexpr const char *CONTENT_TYPE = "application/vnd.duckdb";

public:
	virtual ~QuackTransport() = default;

	//! POST the bytes to the endpoint and return the response body. Throws on failure. Not thread-safe:
	//! QuackClient sends one request at a time.
	virtual string Post(const QuackTransportRequest &request) = 0;
};

} // namespace duckdb
