#include "hash.hpp"

namespace andormu::edge {
std::uint64_t fingerprint(const Plan& plan) {
    detail::Hash h;
    const auto& b = plan.boundary();
    h.add(plan.revision()); h.add(b.revision); h.add(b.at);
    h.add(b.available.size());
    for (const auto& [lane,at] : b.available) { h.add(lane); h.add(at); }
    h.add(b.outputs.size());
    for (const auto& [id,o] : b.outputs) {
        h.add(id); h.add(o.type); h.add(o.finish); h.add(o.stamp);
    }
    if (!b.remote.empty()) {
        h.add(std::string("remote-v1"));
        h.add(b.remote.size());
        for (const auto& [id,o] : b.remote) {
            h.add(id); h.add(o.type); h.add(o.finish); h.add(o.stamp);
        }
    }
    h.add(plan.slots().size());
    for (const auto& slot : plan.slots()) {
        const auto& t = slot.task;
        h.add(t.id); h.add(t.lane); h.add(t.order); h.add(t.release);
        h.add(t.budget); h.add(t.deadline); h.add(t.output_type);
        h.byte(t.source.has_value());
        if (t.source) h.add(*t.source);
        h.optional(t.max_skew);
        h.add(t.inputs.size());
        for (const auto& input : t.inputs) {
            h.add(input.port); h.add(input.producer); h.add(input.type); h.add(input.transfer);
            h.byte(input.timing.has_value());
            if (input.timing) {
                h.add(input.timing->cutoff); h.add(input.timing->visible); h.add(input.timing->guard);
            }
            h.optional(input.max_age);
        }
        h.add(slot.sequence); h.add(slot.start); h.add(slot.finish); h.add(slot.latest_start);
    }
    // Preserve the stored identities of older plans with default behavior.
    for (const auto& slot : plan.slots()) {
        const auto& policy = slot.task.timeout;
        if (slot.task.min_execution_us!=1) {
            h.add("cpu-entry-v1");
            h.add(slot.task.id);
            h.add(slot.task.min_execution_us);
        }
        if (slot.end_to_end_deadline || policy[TimingLimit::EndToEnd]!=TimeoutAction::Drop) {
            h.add("end-to-end-v1");
            h.add(slot.task.id);
            h.optional(slot.task.end_to_end_us);
            h.optional(slot.end_to_end_deadline);
            h.byte(static_cast<unsigned char>(policy[TimingLimit::EndToEnd]));
        }
        auto legacy = policy;
        legacy[TimingLimit::EndToEnd] = TimeoutAction::Drop;
        if (legacy==TimeoutPolicy{}) continue;
        h.add("timeout-v1");
        h.add(slot.task.id);
        for (std::size_t i=0; i<static_cast<std::size_t>(TimingLimit::EndToEnd); ++i)
            h.byte(static_cast<unsigned char>(policy.actions[i]));
        h.byte(policy.skip_on_degrade);
    }
    const auto& cpu = plan.cpu();
    if (!cpu.empty()) {
        h.add("cpu-v1");
        auto thread = [&](const ThreadSchedule& t) {
            h.optional(t.cpu);
            h.byte(static_cast<unsigned char>(t.policy));
            h.add(static_cast<std::uint64_t>(t.priority));
            if (t.fair_slice_us) {
                h.add("fair-slice-us-v1");
                h.add(*t.fair_slice_us);
            }
            if (t.rtkit_nice) {
                h.add("rtkit-nice-v1");
                h.add(static_cast<std::uint64_t>(*t.rtkit_nice));
            }
        };
        h.optional(cpu.timer_slack_ns);
        h.byte(cpu.dispatcher.has_value());
        if (cpu.dispatcher) thread(*cpu.dispatcher);
        h.add(cpu.workers.size());
        for (const auto& [lane,t] : cpu.workers) { h.add(lane); thread(t); }
        if (const auto& admission = cpu.admission) {
            h.add("cpu-admission-v1");
            h.add(admission->max_in_flight);
            h.add(admission->reserve_cpus);
        }
        if (const auto& wait = cpu.adaptive_wait) {
            h.add("adaptive-wait-v1");
            h.add(wait->min_us);
            h.add(wait->max_us);
            h.add(wait->max_polling_workers);
            if (wait->initial_release_only) h.add("initial-release-only-v1");
            if (wait->window_release_only) h.add("window-release-only-v1");
            if (wait->poll_policy==PollPolicy::FairShare) h.add("poll-fair-share-v1");
            if (const auto& lead = wait->worker_lead) {
                h.add("worker-lead-v1");
                h.add(lead->min_us);
                h.add(lead->max_us);
            }
            if (const auto& p = wait->pressure) {
                h.add("wake-pressure-v2");
                h.add(p->window); h.add(p->late_us); h.add(p->enter); h.add(p->exit);
                h.add(p->dispatcher_min_us); h.add(p->worker_max_us);
                if (p->normal_polling_workers) {
                    h.add("pressure-polling-v1");
                    h.add(*p->normal_polling_workers);
                }
            }
        }
    }
    return h.value;
}
}  // namespace andormu::edge
