#pragma once

#include <charconv>
#include <filesystem>
#include <fstream>
#include <string>

namespace andormu::edge::detail {
inline std::string attribute(const std::filesystem::path& path) {
    std::ifstream in(path);
    std::string value;
    if (!std::getline(in,value) || in.peek()!=EOF || in.bad()) return {};
    return value;
}
template<class Unsigned>
bool number(const std::string& text,Unsigned& out,int base=10) {
    const auto* begin = text.data();
    const auto* end = begin+text.size();
    if (base==16 && text.compare(0,2,"0x")==0) begin+=2;
    const auto read = std::from_chars(begin,end,out,base);
    return read.ec==std::errc{} && read.ptr==end;
}
}  // namespace andormu::edge::detail
