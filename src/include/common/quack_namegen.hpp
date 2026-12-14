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

//! A readable node name of the form `adjective-duck-xx`, with `xx` two hex digits, e.g. `plucky-mallard-3f`.
//! It tells nodes apart at a glance. It is not unique and not a secret. It holds only lower-case letters, digits
//! and hyphens, so it is a valid DNS label.
//! `random_bits` selects the name, and equal bits give equal names. The caller supplies the randomness, so the
//! generator depends on no random source.
string QuackNodeName(uint32_t random_bits);

} // namespace duckdb
