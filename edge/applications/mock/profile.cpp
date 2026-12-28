#include "andormu/edge/mock.hpp"
#include "andormu/edge/yaml.hpp"
#include <charconv>
#include <set>
#include <stdexcept>
#include <utility>

namespace andormu::edge {
using namespace yaml;
using YAML::Node;
namespace {
struct MockField {
    std::string port, field;
    std::vector<std::int64_t> samples;
};

using MockFields = std::map<std::string,MockField>;

struct MockTemplate {
    std::shared_ptr<const MockFields> fields;

    std::any storage() const {
        std::any value(std::in_place_type<MockData>);
        auto& output = std::any_cast<MockData&>(value);
        for (const auto& field : *fields) output.emplace_hint(output.end(),field.first,0);
        return value;
    }

    std::any fill(std::any value,std::int64_t tick,const CpuCall& call) const {
        // Both ordered maps have identical keys by construction. Only the
        // shape was prepared earlier. Read inputs from this exact snapshot.
        auto out = std::any_cast<MockData&>(value).begin();
        for (const auto& field : *fields) {
            const auto& f = field.second;
            if (!f.port.empty()) {
                const auto& input = std::any_cast<const MockData&>(*call.inputs.at(f.port));
                out->second = input.at(f.field);
            } else if (!f.samples.empty()) {
                out->second = f.samples[static_cast<std::uint64_t>(tick)%f.samples.size()];
            } else out->second = tick;
            ++out;
        }
        return value;
    }

    std::any operator()(const CpuCall& call) const {
        const auto& id = call.slot.task.id;
        return fill(storage(),std::stoll(id.substr(id.rfind('/')+1)),call);
    }
};

std::int64_t sample(const Node& n) {
    if (n.IsScalar()) {
        const auto& s = n.Scalar();
        std::int64_t value = 0;
        const auto end = s.data()+s.size();
        auto result = std::from_chars(s.data(),end,value);
        if (result.ec==std::errc{} && result.ptr==end) return value;
    }
    throw std::invalid_argument("expected integer mock sample");
}

MockField mock_field(const Node& value) {
    MockField f;
    if (value.IsSequence()) {
        if (!value.size()) throw std::invalid_argument("empty mock cycle");
        for (const auto& n : value) f.samples.push_back(sample(n));
    } else if (value.IsScalar() && value.Scalar().find('.')!=std::string::npos) {
        const auto& ref = value.Scalar();
        const auto dot = ref.rfind('.');
        f.port = ref.substr(0,dot);
        f.field = ref.substr(dot+1);
        if (f.port.empty() || f.field.empty()) throw std::invalid_argument("invalid mock reference");
    } else if (!value.IsScalar() || value.Scalar()!="tick") {
        f.samples.push_back(sample(value));
    }
    return f;
}
}  // namespace

Result<MockOperators> load_mocks(const Dag& dag, std::istream& profile) {
    std::string path;
    try {
        const auto doc = document(profile,"Mock");
        if (name(doc["name"])+"@"+name(doc["revision"])!=dag.graph.revision)
            throw std::invalid_argument("mock name or revision mismatch");
        fields(doc["spec"],{"operators"});
        const auto ops = doc["spec"]["operators"];
        fields(ops);
        std::map<std::string,MockFields> templates;
        for (const auto& op : ops) {
            path = name(op.first);
            fields(op.second);
            for (const auto& entry : op.second) {
                auto key = name(entry.first);
                if (key.find('.')!=std::string::npos)
                    throw std::invalid_argument("dot in mock field name");
                templates[path].emplace(key,mock_field(entry.second));
            }
        }
        std::set<std::string> used;
        MockOperators result;
        for (const auto& t : dag.graph.tasks) {
            path = t.path;
            const auto& op = dag.operators.at(path);
            if (!templates.count(op)) throw std::invalid_argument("missing mock: "+op);
            used.insert(op);
            std::map<std::string,std::string> ports;
            for (const auto& input : t.inputs)
                ports.emplace(input.edge.port,dag.operators.at(input.edge.producer));
            std::set<std::string> read;
            for (const auto& [key,f] : templates.at(op)) {
                if (f.port.empty()) continue;
                auto source = ports.find(f.port);
                if (source==ports.end() || !templates.count(source->second) ||
                    !templates.at(source->second).count(f.field))
                    throw std::invalid_argument("unknown mock input for "+key+": "+f.port+"."+f.field);
                read.insert(f.port);
            }
            if (read.size()!=ports.size()) throw std::invalid_argument("unused mock input port");
            result.emplace(path,MockTemplate{std::make_shared<const MockFields>(templates.at(op))});
        }
        if (used.size()!=templates.size()) throw std::invalid_argument("unused mock operator");
        return result;
    } catch (const YAML::Exception& ex) {
        return Diagnostic{Error::InvalidProgram,path,ex.what()};
    } catch (const std::invalid_argument& ex) {
        return Diagnostic{Error::InvalidProgram,path,ex.what()};
    }
}

CpuCallback bind_mock(const MockOperators& operators,const std::string& task) {
    const auto slash = task.rfind('/');
    if (slash==std::string::npos) throw std::invalid_argument("missing mock tick");
    const auto end = task.data()+task.size();
    std::int64_t tick = 0;
    const auto parsed = std::from_chars(task.data()+slash+1,end,tick);
    if (parsed.ec!=std::errc{} || parsed.ptr!=end || tick<0)
        throw std::invalid_argument("invalid mock tick");
    const auto& op = operators.at(task.substr(0,slash));
    const auto* mock = op.target<MockTemplate>();
    if (!mock) return op;
    return [task,tick,spec=*mock,value=mock->storage()](const CpuCall& call) mutable -> std::any {
        if (call.slot.task.id!=task || !value.has_value()) return {};
        return spec.fill(std::exchange(value,std::any{}),tick,call);
    };
}
}  // namespace andormu::edge
