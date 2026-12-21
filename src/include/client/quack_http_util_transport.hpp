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

class DatabaseInstance;

//! Sends requests through DuckDB's HTTPUtil, which the httpfs extension implements. Used unless the endpoint
//! pins a certificate.
class QuackHttpUtilTransport : public QuackTransport {
public:
	QuackHttpUtilTransport(DatabaseInstance &db, const QuackClientEndpoint &endpoint_p);
	~QuackHttpUtilTransport() override;

	string Post(const QuackTransportRequest &request) override;

private:
	//! Lazily initialise http_params (context-aware), then set what holds for this request: its logger and
	//! its timeout. Quack owns both the timeout and the retries, so the HTTP settings for them do not apply.
	void EnsureHttpParams(const QuackTransportRequest &request);

private:
	DatabaseInstance &db;
	QuackClientEndpoint endpoint;
	unique_ptr<HTTPParams> http_params;
	//! Sent with every request: the content type and the extra HTTP headers of the endpoint.
	HTTPHeaders headers;
	//! Persistent keep-alive HTTP client: reused across requests so the TCP connection (and its
	//! warm congestion window) survives between POSTs; replaced by the retry path on dead sockets.
	unique_ptr<HTTPClient> http_client;
};

} // namespace duckdb
