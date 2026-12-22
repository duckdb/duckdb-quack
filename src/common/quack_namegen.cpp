#include "common/quack_namegen.hpp"

namespace duckdb {

namespace {

constexpr const char *ADJECTIVES[] = {"brave",   "bold",   "swift",  "sleek",  "gentle", "jolly",  "merry", "plucky",
                                      "scrappy", "hardy",  "sturdy", "witty",  "clever", "quick",  "sharp", "eager",
                                      "glossy",  "downy",  "dapper", "jaunty", "cheery", "mellow", "snug",  "crisp",
                                      "golden",  "silver", "copper", "sunny",  "sleepy", "dreamy", "zesty", "bright"};

constexpr const char *DUCKS[] = {
    "mallard",   "pintail",    "wigeon",    "teal",      "shoveler", "gadwall",  "canvasback", "scaup",
    "goldeneye", "bufflehead", "merganser", "eider",     "mandarin", "muscovy",  "pochard",    "smew",
    "garganey",  "ringneck",   "redhead",   "harlequin", "shelduck", "whistler", "steamer",    "torrent",
    "drake",     "rouen",      "cayuga",    "aylesbury", "nivis",    "eatoni",   "andium",     "variegata"};

constexpr const char *HEX_DIGITS = "0123456789abcdef";

constexpr uint32_t ADJECTIVE_COUNT = sizeof(ADJECTIVES) / sizeof(ADJECTIVES[0]);
constexpr uint32_t DUCK_COUNT = sizeof(DUCKS) / sizeof(DUCKS[0]);

// The words take the low part of the 32 random bits, and the suffix needs 16 of the bits that remain
static_assert(ADJECTIVE_COUNT * DUCK_COUNT <= (1U << 16U), "the word lists leave too few random bits for the suffix");

} // namespace

string QuackNodeName(uint32_t random_bits) {
	// each part consumes its own bits, so the parts are independent
	string name = ADJECTIVES[random_bits % ADJECTIVE_COUNT];
	random_bits /= ADJECTIVE_COUNT;
	name += '-';
	name += DUCKS[random_bits % DUCK_COUNT];
	random_bits /= DUCK_COUNT;
	name += '-';
	name += HEX_DIGITS[(random_bits >> 12U) & 0xFU];
	name += HEX_DIGITS[(random_bits >> 8U) & 0xFU];
	name += HEX_DIGITS[(random_bits >> 4U) & 0xFU];
	name += HEX_DIGITS[random_bits & 0xFU];
	return name;
}

} // namespace duckdb
