//===----------------------------------------------------------------------===//
//
//
// common/quack_namegen.hpp
//
//
//===----------------------------------------------------------------------===//

#pragma once

#include "duckdb/common/string.hpp"

#include <cstdint>

namespace duckdb {

//! A readable node name of the form `adjective-duck-xxxx`, with `xxxx` four hex digits, e.g. `plucky-mallard-3f9c`.
string QuackNodeName(uint32_t random_bits);

} // namespace duckdb
