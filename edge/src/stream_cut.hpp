#pragma once

#include "durable.hpp"
#include "exchange.hpp"

namespace andormu::edge::detail {
// Wait around a predicted stream exchange. Every packet, including an
// early arrival, must still pass the channel's credential checks.
ipc::Status receive_with_poll(const ipc::Channel&,pid_t,ipc::Packet&,
                               std::chrono::steady_clock::time_point deadline,Time at,Time budget);

// Owned by the standby Master. Only the immutable run identity is known
// before promotion. The leased image supplies the entire state exactly once.
class RestoreFrame {
    RunId run;
    ipc::wire::Writer frame;
    bool ready = false;
public:
    explicit RestoreFrame(RunId);
    bool fill(ipc::wire::Blob,const std::set<std::string>&);
    const ipc::Packet* packet(RunId id) const {
        return ready && id==run ? &frame.bytes : nullptr;
    }
};

// Only the owner can advance the durable cut. Children inherit the lease
// and the validated initial state until the entire process group exits.
class StreamCut {
    std::unique_ptr<DurableFile> file;
    std::string identity;
    std::uint64_t signature = 0;
    bool guarded = false;
    bool direct_4k = false;
    bool precreate = false, sealed = false, prelink_intent = false;
    bool paired_intent_prewrite = false, direct_intent_prewrite = false;
    bool rewrite_primary_intent = false;
    bool defer_marker_reclaim = false;
    bool defer_checkpoint_reclaim = false;
    std::size_t body_bytes = DurableFile::window_bytes;
    Time poll_us = 0, restore_poll_us = 0, restore_reply_poll_us = 0;
    ipc::Packet load_buffer;
    // One expected marker, built before publication for both owner paths.
    std::optional<std::pair<RunId,ipc::wire::Writer>> prepared_intent;
    bool standby = false;
    bool presync_page = false, rewrite_page = false;
    // An exact wire prefix per carried generation. Build once while the
    // primary runs, then compare against the leased image in canonical order.
    struct Carry {
        std::string id;
        ipc::Packet prefix;
    };
    Time expected_boundary = 0;
    std::vector<Carry> expected;
    std::map<std::string,std::set<std::string>> nodes_by_process;
    std::map<std::string,ipc::Packet> states; // cold recovery before fork
    std::map<std::string,RestoreFrame> frames; // hot recovery after fork
    bool recover(const StreamCheckpoint&,const Dag&,const ProcessLayout&,RunId,const Rings&,
                 BoundaryState&,std::map<std::string,Time>&,Exchange&,const StreamStandby*,
                 TakeoverTrace* = nullptr);

public:
    Time origin = 0;
    bool open(const StreamCheckpoint&,const Dag&,const ProcessLayout&,RunId,const Rings&,
              BoundaryState&,std::map<std::string,Time>& expires,Exchange&,const StreamStandby*);
    ipc::Packet preview(RunId,Time,const BoundaryState&,const std::map<std::string,Time>&) const;
    SyncPartner* sync_partner = nullptr; // borrowed while the standby planner is alive
    bool sync_standby(SyncTimes*);
    static void record_presync(TakeoverTrace&,const SyncTimes&);
    bool presync_directory(TakeoverTrace*);
    bool promote(const StreamHooks&,const Dag&,const ProcessLayout&,RunId,const Rings&,Exchange&);
    bool waiting() const { return standby; }
    bool receive_restore(const ipc::Channel&,pid_t,ipc::Packet&,std::chrono::milliseconds) const;
    bool apply_restore(const ipc::Channel&,const ipc::Packet&,RunId,const OperatorRegistry::Nodes&) const;
    bool distribute(const DeploymentReport&,const std::vector<ipc::Channel>&,RunId,
                    std::chrono::milliseconds,TakeoverTrace*) const;
    bool prepare(const std::string& process,const OperatorRegistry::Nodes&) const;
    bool reply(const ipc::Channel&,RunId,const OperatorRegistry::Nodes&) const;
    bool stage_intent(RunId);
    bool release_retired() { return !standby && file && file->release_retired(); }
    bool stage_next_intent(RunId,StageTimes*,bool allow_following);
    bool reserve_window(RunId,StageTimes*);
    bool begin(RunId,SyncTimes* = nullptr);
    bool commit(const DeploymentReport&,const std::vector<ipc::Channel>&,RunId,Time,
                const BoundaryState&,const std::map<std::string,Time>& expires,
                const Exchange&,std::chrono::milliseconds timeout,CommitTrace*,const DurableFile::SealHint&);
};
}  // namespace andormu::edge::detail
