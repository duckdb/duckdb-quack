//===----------------------------------------------------------------------===//
//
//
// client/quack_http_util_transport.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "client/quack_client_endpoint.hpp"
#include "client/quack_transport.hpp"
#include "duckdb/common/http_util.hpp"

namespace duckdb {

class ClientContext;
class DatabaseInstance;

//! Sends requests through DuckDB's HTTPUtil, which the httpfs extension implements. Used unless the endpoint
//! pins a certificate.
class QuackHttpUtilTransport : public QuackTransport {
public:
	//! `context` is the one this transport is made for. What its HTTP settings and the HTTP secrets say about
	//! reaching the endpoint (proxy, certificates, ...) is read here, once: the requests come later, and from
	//! threads that have no context. Without an active transaction the settings of the database apply.
	QuackHttpUtilTransport(ClientContext &context, const QuackClientEndpoint &endpoint_p);
	~QuackHttpUtilTransport() override;

	string Post(const QuackTransportRequest &request) override;

private:
	//! Set what holds for one request only: its logger and its timeout. HTTPParams has no separate timeout for
	//! opening a connection.
	void ApplyRequestSettings(const QuackTransportRequest &request);

private:
	DatabaseInstance &db;
	QuackClientEndpoint endpoint;
	//! How to reach the endpoint, as read when the transport was made. HTTPUtil has no place for the logger and
	//! the timeout of a single request, so those two are set in here before each one.
	unique_ptr<HTTPParams> http_params;
	//! Sent with every request: the content type and the extra HTTP headers of the endpoint.
	HTTPHeaders headers;
	//! Persistent keep-alive HTTP client: reused across requests so the TCP connection (and its
	//! warm congestion window) survives between POSTs. Reconnects by itself when the server closed it.
	unique_ptr<HTTPClient> http_client;
};

} // namespace duckdb
