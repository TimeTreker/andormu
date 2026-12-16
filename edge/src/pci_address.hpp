#pragma once

#include <string_view>

namespace andormu::edge::detail {
inline bool valid_bdf(std::string_view bdf) {
    if (bdf.size()!=12 || bdf[4]!=':' || bdf[7]!=':' || bdf[10]!='.' ||
        bdf[8]>'1' || bdf[11]>'7') return false;
    for (unsigned i : {0u,1u,2u,3u,5u,6u,8u,9u,11u}) {
        const char c = bdf[i];
        if (!(c>='0' && c<='9') && !(c>='a' && c<='f')) return false;
    }
    return true;
}
}  // namespace andormu::edge::detail
