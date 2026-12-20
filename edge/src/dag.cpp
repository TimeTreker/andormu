#include "andormu/edge/dag.hpp"
#include "andormu/edge/mock.hpp"
#include "dag_yaml.hpp"

#include <algorithm>
#include <charconv>
#include <ostream>
#include <set>
#include <stdexcept>
#include <string_view>
#include <utility>

namespace andormu::edge {
namespace yaml_detail {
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

void fields(const Node& node, std::initializer_list<std::string_view> allowed) {
    if (!node.IsMap() || !node.size()) throw std::invalid_argument("expected nonempty mapping");
    std::set<std::string> seen;
    for (const auto& item : node) {
        auto key = name(item.first);
        if (!seen.insert(key).second) throw std::invalid_argument("duplicate key: "+key);
        if (allowed.size() && std::find(allowed.begin(),allowed.end(),key)==allowed.end())
            throw std::invalid_argument("unknown field: "+key);
    }
}

Time number(const Node& node, const char* key, Time minimum) {
    return integer(node[key],key,minimum);
}

Time integer(const Node& value, const char* key, Time minimum) {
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

}  // namespace yaml_detail

using namespace yaml_detail;
namespace {
ThreadSchedule thread_schedule(const Node& n) {
    fields(n,{"cpu","policy","priority"});
    ThreadSchedule t;
    if (n["cpu"]) {
        const auto cpu = number(n,"cpu");
        if (cpu>=1024) throw std::invalid_argument("CPU index outside 0..1023");
        t.cpu = static_cast<int>(cpu);
    }
    if (n["policy"]) {
        const auto key = name(n["policy"]);
        const auto it = std::find(cpu_policy_names.begin(),cpu_policy_names.end(),key);
        if (it==cpu_policy_names.end()) throw std::invalid_argument("unknown CPU policy: "+key);
        t.policy = static_cast<CpuPolicy>(it-cpu_policy_names.begin());
    }
    if (n["priority"]) {
        const auto priority = number(n,"priority");
        if (priority>99) throw std::invalid_argument("CPU priority outside 0..99");
        t.priority = static_cast<int>(priority);
    }
    if (!t.valid()) throw std::invalid_argument("expected priority 0 for other, 1..99 for fifo or rr");
    return t;
}

CpuSchedule schedule(const Node& n) {
    fields(n,{"dispatcher","workers","timer_slack_ns","adaptive_wait","admission"});
    CpuSchedule cpu;
    if (const auto limits = n["admission"]) {
        fields(limits,{"max_in_flight","reserve_cpus"});
        const auto cap = number(limits,"max_in_flight",1);
        const auto reserve = number(limits,"reserve_cpus",0);
        if (cap>1024 || reserve>1024-cap)
            throw std::invalid_argument("CPU admission exceeds 1024 logical CPUs");
        cpu.admission = CpuAdmission{static_cast<int>(cap),static_cast<int>(reserve)};
    }
    if (const auto wait = n["adaptive_wait"]) {
        fields(wait,{"min_us","max_us","max_polling_workers","worker_lead","pressure","poll_policy",
                     "initial_release_only","window_release_only"});
        const auto low = number(wait,"min_us",1);
        const auto high = number(wait,"max_us",1);
        const auto workers = number(wait,"max_polling_workers",0);
        if (low>high || high>1000 || workers>1024)
            throw std::invalid_argument("adaptive_wait needs 1..1000 us and 0..1024 polling workers");
        cpu.adaptive_wait = AdaptiveWait{static_cast<int>(low),static_cast<int>(high),
                                         static_cast<int>(workers)};
        auto enabled = [&](const char* key) {
            const auto setting = wait[key];
            if (!setting) return false;
            const auto flag = name(setting);
            if (flag!="true" && flag!="false")
                throw std::invalid_argument(std::string(key)+" needs true or false");
            return flag=="true";
        };
        cpu.adaptive_wait->initial_release_only = enabled("initial_release_only");
        cpu.adaptive_wait->window_release_only = enabled("window_release_only");
        if (cpu.adaptive_wait->initial_release_only && cpu.adaptive_wait->window_release_only)
            throw std::invalid_argument("choose one adaptive wait release scope");
        if (const auto policy = wait["poll_policy"]) {
            const auto value = name(policy);
            const auto it = std::find(poll_policy_names.begin(),poll_policy_names.end(),value);
            if (it==poll_policy_names.end())
                throw std::invalid_argument("unknown poll_policy: "+value);
            cpu.adaptive_wait->poll_policy = static_cast<PollPolicy>(it-poll_policy_names.begin());
            if (!cpu.adaptive_wait->valid())
                throw std::invalid_argument("fair_share needs a polling worker");
        }
        if (const auto lead = wait["worker_lead"]) {
            fields(lead,{"min_us","max_us"});
            const auto first = number(lead,"min_us",1);
            const auto last = number(lead,"max_us",1);
            if (!workers || first>last || last>1000)
                throw std::invalid_argument("worker_lead needs 1..1000 us and a polling worker");
            cpu.adaptive_wait->worker_lead = WorkerLead{static_cast<int>(first),static_cast<int>(last)};
        }
        if (const auto p = wait["pressure"]) {
            fields(p,{"window","late_us","enter","exit","dispatcher_min_us","worker_max_us",
                      "normal_polling_workers"});
            cpu.adaptive_wait->pressure = WakePressure{
                number(p,"window",1),number(p,"late_us",1),number(p,"enter",1),number(p,"exit",0),
                number(p,"dispatcher_min_us",1),number(p,"worker_max_us",1)};
            if (p["normal_polling_workers"])
                cpu.adaptive_wait->pressure->normal_polling_workers = number(p,"normal_polling_workers",1);
            if (!cpu.adaptive_wait->valid())
                throw std::invalid_argument("invalid pressure thresholds, polling quota or lead");
        }
    }
    if (n["dispatcher"]) cpu.dispatcher = thread_schedule(n["dispatcher"]);
    if (const auto workers = n["workers"]) {
        fields(workers);
        for (const auto& item : workers)
            cpu.workers.emplace(name(item.first),thread_schedule(item.second));
    }
    if (n["timer_slack_ns"]) {
        const auto slack = number(n,"timer_slack_ns",1);
        if (slack>1000000) throw std::invalid_argument("timer_slack_ns outside 1..1000000");
        cpu.timer_slack_ns = static_cast<int>(slack);
    }
    return cpu;
}

TimeoutPolicy policy(const Node& spec, TimeoutPolicy base = {}) {
    const auto rules = spec["timeout_policy"];
    if (!rules) return base;
    fields(rules);
    for (const auto& item : rules) {
        const auto key = name(item.first), value = name(item.second);
        const auto limit = std::find(timing_names.begin(),timing_names.end(),key);
        const auto action = std::find(action_names.begin(),action_names.end(),value);
        if (limit==timing_names.end() || action==action_names.end())
            throw std::invalid_argument("unknown timeout rule: "+key+"="+value);
        base[static_cast<TimingLimit>(limit-timing_names.begin())] =
            static_cast<TimeoutAction>(action-action_names.begin());
    }
    if (!base.valid()) throw std::invalid_argument("only budget permits warn");
    return base;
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

Result<Dag> load_dag(std::istream& topology, std::istream& deployment) {
    std::string path;
    try {
        const auto doc = document(topology,"DAG");
        const auto target = document(deployment,"Deployment");
        const auto id = name(doc["name"]);
        const auto rev = name(doc["revision"]);
        if (id!=name(target["name"]) || rev!=name(target["revision"]))
            throw std::invalid_argument("deployment name or revision mismatch");
        fields(doc["spec"],{"nodes","timeout_policy"});
        const auto defaults = policy(doc["spec"]);
        const auto nodes = doc["spec"]["nodes"];
        const auto spec = target["spec"];
        fields(spec,{"lanes","window_us","clock_epoch","calibration","cpu"});
        const auto lanes = spec["lanes"];
        fields(nodes);
        fields(lanes);
        if (nodes.size()!=lanes.size()) throw std::invalid_argument("expected one lane per node");
        const SourceClock clock{static_cast<std::uint64_t>(number(spec,"clock_epoch",1)),
                                static_cast<std::uint64_t>(number(spec,"calibration",1))};
        Dag dag{{id+"@"+rev,{}},{},number(spec,"window_us",1)};
        if (spec["cpu"]) dag.graph.cpu = schedule(spec["cpu"]);
        for (const auto& item : nodes) {
            path = name(item.first);
            const Node n = item.second;
            fields(n,{"operator","source","period","phase","budget","deadline","output",
                      "inputs","first_tick","max_skew","timeout_policy","skip_on_degrade","end_to_end_us",
                      "min_execution_us"});
            if (!lanes[path]) throw std::invalid_argument("missing lane");
            PeriodicTask t{path,name(lanes[path]),number(n,"period",1),
                           n["phase"] ? number(n,"phase") : 0,number(n,"budget",1),
                           number(n,"deadline",1),name(n["output"]),{},{}};
            t.timeout = policy(n,defaults);
            if (n["min_execution_us"]) t.min_execution_us = number(n,"min_execution_us",1);
            if (n["end_to_end_us"]) t.end_to_end_us = number(n,"end_to_end_us",1);
            if (n["skip_on_degrade"]) {
                const auto flag = name(n["skip_on_degrade"]);
                if (flag!="true" && flag!="false")
                    throw std::invalid_argument("skip_on_degrade requires true or false");
                t.timeout.skip_on_degrade = flag=="true";
            }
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
