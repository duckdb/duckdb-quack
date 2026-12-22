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
	//! How long the transport waits for the peer whenever it sends or receives, in seconds. It bounds a
	//! silence, not the request as a whole. QuackClient picks it by the type of the message. Opening a
	//! connection never takes longer than this; a transport may bound that further.
	idx_t timeout_seconds;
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
