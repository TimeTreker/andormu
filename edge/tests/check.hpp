#pragma once

#include "andormu/edge/graph.hpp"
#include <cstdlib>
#include <iostream>

// Checks must still execute in release builds.
#define CHECK(condition) do { \
    if (!(condition)) { \
        std::cerr << __FILE__ << ':' << __LINE__ << " failed: " #condition << '\n'; \
        std::exit(EXIT_FAILURE); \
    } \
} while (false)

template<class T>
bool failed(const andormu::edge::Result<T>& result, andormu::edge::Error expected) {
    auto* error = std::get_if<andormu::edge::Diagnostic>(&result);
    return error && error->code == expected;
}
