#include "andormu/edge/dag.hpp"
#include <yaml-cpp/yaml.h>

#include <algorithm>
#include <charconv>
#include <ostream>
#include <set>
#include <stdexcept>
#include <string_view>

namespace andormu::edge {
namespace {
using YAML::Node;

std::string name(const Node& value) {
    if (!value.IsScalar()) throw std::invalid_argument("expected identifier");
    const auto& id = value.Scalar();
    if (id.empty() || id.size()>128 ||
        id.find_first_not_of("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_.-")
            != std::string::npos)
        throw std::invalid_argument("invalid identifier: "+id);
    return id;
}

void fields(const Node& node, std::initializer_list<std::string_view> allowed = {}) {
    if (!node.IsMap() || !node.size()) throw std::invalid_argument("expected nonempty mapping");
    std::set<std::string> seen;
    for (const auto& item : node) {
        auto key = name(item.first);
        if (!seen.insert(key).second) throw std::invalid_argument("duplicate key: "+key);
        if (allowed.size() && std::find(allowed.begin(),allowed.end(),key)==allowed.end())
            throw std::invalid_argument("unknown field: "+key);
    }
}

Time number(const Node& node, const char* key, Time minimum = 0) {
    const auto value = node[key];
    if (value.IsScalar()) {
        const auto& s = value.Scalar();
        Time n = 0;
        const auto end = s.data()+s.size();
        auto result = std::from_chars(s.data(),end,n);
        if (result.ec==std::errc{} && result.ptr==end && n>=minimum) return n;
    }
    throw std::invalid_argument(std::string("invalid or missing integer: ")+key);
}

Node document(std::istream& in, const std::string& kind) {
    auto docs = YAML::LoadAll(in);
    if (docs.size()!=1) throw std::invalid_argument("expected one "+kind+" document");
    const auto& doc = docs.front();
    fields(doc,{"apiVersion","kind","name","revision","spec"});
    if (!doc["apiVersion"].IsScalar() || doc["apiVersion"].Scalar()!="andormu.edge/v1" ||
        name(doc["kind"])!=kind)
        throw std::invalid_argument("expected andormu.edge/v1 "+kind);
    return doc;
}

PeriodicInput input(const std::string& port, const Node& spec) {
    fields(spec,{"from","type","transfer","max_age","timing"});
    Binding b{port,name(spec["from"]),name(spec["type"]),
              spec["transfer"] ? number(spec,"transfer") : 0,{},number(spec,"max_age")};
    if (const auto t = spec["timing"]) {
        fields(t,{"cutoff","visible","guard"});
        b.timing = Timing{number(t,"cutoff"),number(t,"visible"),number(t,"guard",1)};
    }
    return {std::move(b)};
}
}  // namespace

Result<Dag> load_dag(std::istream& topology, std::istream& deployment) {
    std::string path;
    try {
        const auto doc = document(topology,"DAG");
        const auto target = document(deployment,"Deployment");
        const auto id = name(doc["name"]);
        const auto rev = name(doc["revision"]);
        if (id!=name(target["name"]) || rev!=name(target["revision"]))
            throw std::invalid_argument("deployment name or revision mismatch");
        fields(doc["spec"],{"nodes"});
        const auto nodes = doc["spec"]["nodes"];
        const auto spec = target["spec"];
        fields(spec,{"lanes","window_us","clock_epoch","calibration"});
        const auto lanes = spec["lanes"];
        fields(nodes);
        fields(lanes);
        if (nodes.size()!=lanes.size()) throw std::invalid_argument("expected one lane per node");
        const SourceClock clock{static_cast<std::uint64_t>(number(spec,"clock_epoch",1)),
                                static_cast<std::uint64_t>(number(spec,"calibration",1))};
        Dag dag{{id+"@"+rev,{}},{},number(spec,"window_us",1)};
        for (const auto& item : nodes) {
            path = name(item.first);
            const Node n = item.second;
            fields(n,{"operator","source","period","phase","budget","deadline","output",
                      "inputs","first_tick","max_skew"});
            if (!lanes[path]) throw std::invalid_argument("missing lane");
            PeriodicTask t{path,name(lanes[path]),number(n,"period",1),
                           n["phase"] ? number(n,"phase") : 0,number(n,"budget",1),
                           number(n,"deadline",1),name(n["output"]),{},{}};
            if (n["first_tick"]) t.first_tick = number(n,"first_tick");
            if (n["source"]) {
                if (name(n["source"])!="true" || n["inputs"] || n["max_skew"])
                    throw std::invalid_argument("source requires true and no inputs or skew");
                t.source = clock;
            } else {
                const auto inputs = n["inputs"];
                fields(inputs);
                for (const auto& edge : inputs)
                    t.inputs.push_back(input(name(edge.first),edge.second));
                if (n["max_skew"]) t.max_skew = number(n,"max_skew");
            }
            if (t.phase>=t.period || t.phase>=dag.window_us ||
                t.first_tick>(dag.window_us-1-t.phase)/t.period)
                throw std::invalid_argument("invalid phase or no release in first window");
            dag.operators.emplace(path,name(n["operator"]));
            dag.graph.tasks.push_back(std::move(t));
        }
        auto graph = expand(dag.graph,{0,dag.window_us});
        if (auto* issue = std::get_if<Diagnostic>(&graph)) return *issue;
        return dag;
    } catch (const YAML::Exception& ex) {
        return Diagnostic{Error::InvalidGraph,path,ex.what()};
    } catch (const std::invalid_argument& ex) {
        return Diagnostic{Error::InvalidGraph,path,ex.what()};
    }
}

void write_mermaid(const Dag& dag, std::ostream& out) {
    out << "flowchart TD\n";
    std::map<std::string,std::size_t> indices;
    for (const auto& t : dag.graph.tasks) {
        const auto index = indices.size();
        indices.emplace(t.path,index);
        out << "    n" << index << (t.source ? "([\"" : "[\"") << t.path << "<br/>";
        if (1000000%t.period) out << t.period << " us";
        else out << 1000000/t.period << " Hz";
        out << (t.source ? "\"])" : "\"]") << '\n';
    }
    for (const auto& t : dag.graph.tasks)
        for (const auto& i : t.inputs)
            out << "    n" << indices.at(i.edge.producer) << " -->|" << i.edge.port << "| n"
                << indices.at(t.path) << '\n';
}
}  // namespace andormu::edge
