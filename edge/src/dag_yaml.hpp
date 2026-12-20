#pragma once

#include "andormu/edge/graph.hpp"
#include <yaml-cpp/yaml.h>
#include <string_view>

namespace andormu::edge::yaml_detail {
std::string name(const YAML::Node& value);
void fields(const YAML::Node& node, std::initializer_list<std::string_view> allowed = {});
Time integer(const YAML::Node& value, const char* key, Time minimum);
Time number(const YAML::Node& node, const char* key, Time minimum = 0);
YAML::Node document(std::istream& in, const std::string& kind);
}  // namespace andormu::edge::yaml_detail
