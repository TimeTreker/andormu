#include "witness_tls.hpp"
#include "witness_wire.hpp"

#include <arpa/inet.h>
#include <cerrno>
#include <netinet/tcp.h>
#include <openssl/err.h>
#include <openssl/pem.h>
#include <openssl/rand.h>
#include <openssl/ssl.h>
#include <poll.h>
#include <unistd.h>

namespace andormu::edge {
namespace {
using Clock = std::chrono::steady_clock;
using ipc::Packet;
using WireReader = ipc::wire::Reader;
using ipc::wire::Writer;
constexpr unsigned magic = 0x47575001; // GWP v1
constexpr unsigned storage_magic = 0x53575401; // SWT v1
constexpr unsigned query_op = 1, record_op = 2;
constexpr std::size_t max_frame = 1024;
constexpr int stream = SOCK_STREAM|SOCK_CLOEXEC;

struct Socket {
    explicit Socket(int value) : fd(value) {}
    Socket(const Socket&) = delete;
    ~Socket() { if (fd>=0) close(fd); }
    int fd;
};

// A socket BIO with MSG_NOSIGNAL keeps peer disconnects local to this call.
// Never alter the application's process-wide or thread-local signal policy.
int transfer(BIO* bio,void* data,int length,bool writing) {
    BIO_clear_retry_flags(bio);
    const auto fd = *static_cast<const int*>(BIO_get_data(bio));
    const auto n = writing ? send(fd,data,static_cast<std::size_t>(length),MSG_NOSIGNAL)
                           : recv(fd,data,static_cast<std::size_t>(length),0);
    if (n<0 && (errno==EINTR || errno==EAGAIN || errno==EWOULDBLOCK)) {
        if (writing) BIO_set_retry_write(bio);
        else BIO_set_retry_read(bio);
    }
    return static_cast<int>(n);
}

BIO_METHOD* socket_method() {
    static const auto method = []{
        std::unique_ptr<BIO_METHOD,decltype(&BIO_meth_free)> m(
            BIO_meth_new(BIO_TYPE_SOURCE_SINK|BIO_get_new_index(),"Edge witness"),BIO_meth_free);
        if (m && (!BIO_meth_set_read(m.get(),[](BIO* b,char* p,int n){
                      return transfer(b,p,n,false);
                  }) ||
                  !BIO_meth_set_write(m.get(),[](BIO* b,const char* p,int n){
                      return transfer(b,const_cast<char*>(p),n,true);
                  }) ||
                  !BIO_meth_set_ctrl(m.get(),[](BIO*,int cmd,long,void*) -> long {
                      return cmd==BIO_CTRL_FLUSH;
                  }))) m.reset();
        return m;
    }();
    return method.get();
}

struct Tls {
    std::unique_ptr<SSL_CTX,decltype(&SSL_CTX_free)> context{nullptr,SSL_CTX_free};
    std::unique_ptr<X509,decltype(&X509_free)> peer{nullptr,X509_free};
    sockaddr_in address{};
    std::chrono::milliseconds timeout{};
    bool configure(const GpuWitnessEndpoint& ep,bool server) {
        using namespace std::chrono_literals;
        if ((!server && !ep.port) || ep.timeout<=0ms || ep.timeout>60s) return false;
        for (const auto* path : {&ep.address,&ep.ca,&ep.certificate,&ep.private_key,&ep.peer_certificate})
            if (path->empty() || path->find('\0')!=std::string::npos) return false;
        timeout = ep.timeout;
        address.sin_family = AF_INET;
        address.sin_port = htons(ep.port);
        if (inet_pton(AF_INET,ep.address.c_str(),&address.sin_addr)!=1 ||
            address.sin_addr.s_addr==INADDR_ANY) return false;
        context.reset(SSL_CTX_new(server ? TLS_server_method() : TLS_client_method()));
        auto* ctx = context.get();
        if (!ctx || !SSL_CTX_set_min_proto_version(ctx,TLS1_3_VERSION) ||
            !X509_VERIFY_PARAM_set_flags(SSL_CTX_get0_param(ctx),X509_V_FLAG_X509_STRICT)) return false;
        SSL_CTX_set_verify(ctx,SSL_VERIFY_PEER|SSL_VERIFY_FAIL_IF_NO_PEER_CERT,nullptr);
        SSL_CTX_set_session_cache_mode(ctx,SSL_SESS_CACHE_OFF);
        if (server && !SSL_CTX_set_num_tickets(ctx,0)) return false;
        SSL_CTX_set_default_passwd_cb(ctx,[](char*,int,int,void*){ return 0; });
        if (!SSL_CTX_load_verify_locations(ctx,ep.ca.c_str(),nullptr) ||
            !SSL_CTX_use_certificate_chain_file(ctx,ep.certificate.c_str()) ||
            !SSL_CTX_use_PrivateKey_file(ctx,ep.private_key.c_str(),SSL_FILETYPE_PEM) ||
            !SSL_CTX_check_private_key(ctx)) return false;
        std::unique_ptr<BIO,decltype(&BIO_free)> pin(BIO_new_file(ep.peer_certificate.c_str(),"r"),BIO_free);
        if (pin) peer.reset(PEM_read_bio_X509(pin.get(),nullptr,nullptr,nullptr));
        return peer && X509_cmp(peer.get(),SSL_CTX_get0_certificate(ctx))!=0 &&
            (server || X509_VERIFY_PARAM_set1_ip_asc(SSL_CTX_get0_param(ctx),ep.address.c_str())==1);
    }
};

struct Connection {
    Socket socket;
    Clock::time_point deadline;
    std::unique_ptr<SSL,decltype(&SSL_free)> ssl{nullptr,SSL_free};

    Connection(int fd,const Tls& tls) : socket(fd),deadline(Clock::now()+tls.timeout) {
        const int one = 1;
        if (fd<0 || setsockopt(fd,IPPROTO_TCP,TCP_NODELAY,&one,sizeof(one))) return;
        ssl.reset(SSL_new(tls.context.get()));
    }
    bool wait(short events) const {
        pollfd item{socket.fd,events,0};
        for (;;) {
            const auto remaining = std::chrono::ceil<std::chrono::milliseconds>(deadline-Clock::now());
            if (remaining.count()<=0) return false;
            const int rc = poll(&item,1,static_cast<int>(remaining.count()));
            if (rc<0 && errno==EINTR) continue;
            return rc>0 && (item.revents&events) && Clock::now()<deadline;
        }
    }
    bool connect_to(const Tls& tls) const {
        if (!ssl) return false;
        if (!connect(socket.fd,reinterpret_cast<const sockaddr*>(&tls.address),sizeof(tls.address)))
            return true;
        if (errno!=EINPROGRESS || !wait(POLLOUT)) return false;
        int error = 0;
        socklen_t size = sizeof(error);
        return !getsockopt(socket.fd,SOL_SOCKET,SO_ERROR,&error,&size) && !error;
    }
    template<class Operation>
    bool perform(Operation op) {
        while (Clock::now()<deadline) {
            ERR_clear_error();
            const int rc = op();
            if (rc==1) return Clock::now()<deadline;
            const int err = SSL_get_error(ssl.get(),rc);
            if (err!=SSL_ERROR_WANT_READ && err!=SSL_ERROR_WANT_WRITE) return false;
            if (!wait(err==SSL_ERROR_WANT_READ ? POLLIN : POLLOUT)) return false;
        }
        return false;
    }
    bool authenticate(const Tls& tls,bool server) {
        if (!ssl || !socket_method()) return false;
        auto* bio = BIO_new(socket_method());
        if (!bio) return false;
        BIO_set_data(bio,&socket.fd);
        BIO_set_init(bio,1);
        SSL_set_bio(ssl.get(),bio,bio);
        if (!perform([&]{return server ? SSL_accept(ssl.get()) : SSL_connect(ssl.get());}))
            return false;
        const auto* cert = SSL_get0_peer_certificate(ssl.get());
        return cert && SSL_get_verify_result(ssl.get())==X509_V_OK &&
               X509_cmp(tls.peer.get(),cert)==0;
    }
    bool write(const Packet& bytes) {
        if (bytes.empty() || bytes.size()>max_frame) return false;
        Writer frame(max_frame+2);
        frame.put(bytes.size(),2);
        frame.bytes.insert(frame.bytes.end(),bytes.begin(),bytes.end());
        std::size_t sent = 0;
        return perform([&]{return SSL_write_ex(ssl.get(),frame.bytes.data(),frame.bytes.size(),&sent);})
            && sent==frame.bytes.size();
    }
    bool read_exact(Packet& bytes) {
        std::size_t offset = 0;
        while (offset<bytes.size()) {
            std::size_t n = 0;
            if (!perform([&]{return SSL_read_ex(ssl.get(),bytes.data()+offset,bytes.size()-offset,&n);})
                || !n) return false;
            offset += n;
        }
        return true;
    }
    Packet read() {
        Packet bytes(2);
        if (!read_exact(bytes)) return {};
        const auto count = WireReader{bytes}.get(2);
        if (!count || count>max_frame) return {};
        bytes.resize(count);
        if (!read_exact(bytes)) return {};
        return bytes;
    }
};

void request(Connection& connection,GpuWitnessLedger& ledger) {
    const auto bytes = connection.read();
    WireReader r{bytes};
    if (r.get(4)!=magic) return;
    const auto op = r.get(1);
    if (op!=query_op && op!=record_op) return;
    r.get(); r.get(); // 128-bit request nonce, echoed with the complete request
    const auto scope = detail::get_scope(r);
    if (!(scope==ledger.scope())) return;
    if (op==record_op) {
        GpuJournalReceipt receipt{scope.pool,scope.lane,r.string(),scope.plan_digest,r.get(),r.get()};
        if (!r.done() || !ledger.acknowledge(receipt)) return;
    } else if (!r.done()) return;
    const auto floor = ledger.floor();
    if (!floor) return;
    Writer reply(max_frame);
    reply.blob(bytes);
    detail::put_floor(reply,*floor);
    if (reply.valid) connection.write(reply.bytes);
}

void request(Connection& connection,detail::StorageLedger& ledger) {
    const auto bytes = connection.read();
    WireReader r{bytes};
    if (r.get(4)!=storage_magic) return;
    r.get(); r.get(); // request nonce
    Writer expected(max_frame);
    ledger.scope().encode(expected);
    if (!expected.valid || r.blob(max_frame)!=expected.bytes) return;
    const auto generation = static_cast<unsigned>(r.get(4));
    if (!r.done() || (generation && !ledger.acknowledge(ledger.scope().receipt(generation)))) return;
    const auto floor = ledger.floor();
    if (!floor) return;
    Writer reply(max_frame);
    reply.blob(bytes);
    reply.put(*floor,4);
    if (reply.valid) connection.write(reply.bytes);
}
}  // namespace

detail::StorageExchange detail::storage_client(StorageScope scope,const GpuWitnessEndpoint& ep) {
    auto tls = std::make_shared<Tls>();
    if (!scope.valid() || !tls->configure(ep,false)) return {};
    Writer encoded(max_frame);
    scope.encode(encoded);
    if (!encoded.valid) return {};
    return [owner=getpid(),tls,count=scope.count,identity=std::move(encoded.bytes)]
           (unsigned generation) -> std::optional<unsigned> {
        if (owner!=getpid() || generation>count) return {};
        Connection connection(socket(AF_INET,stream|SOCK_NONBLOCK,0),*tls);
        if (!connection.connect_to(*tls) || !connection.authenticate(*tls,false)) return {};
        Writer w(max_frame);
        w.put(storage_magic,4);
        unsigned char nonce[16];
        if (RAND_bytes(nonce,sizeof(nonce))!=1) return {};
        for (auto byte : nonce) w.put(byte,1);
        w.blob(identity);
        w.put(generation,4);
        if (!w.valid || !connection.write(w.bytes)) return {};
        const auto bytes = connection.read();
        WireReader r{bytes};
        if (r.blob(max_frame)!=w.bytes) return {};
        const auto floor = static_cast<unsigned>(r.get(4));
        if (!r.done() || floor>count || (generation && floor!=generation)) return {};
        return floor;
    };
}

struct GpuWitnessClient::State {
    GpuWitnessScope scope;
    Tls tls;
    pid_t owner = getpid();

    std::optional<GpuWitnessFloor> exchange(const GpuJournalReceipt* receipt) const {
        if (owner!=getpid() || (receipt && (!scope.matches(*receipt) || !receipt->revision ||
            !detail::boot_id(receipt->boot)))) return {};
        Connection connection(socket(AF_INET,stream|SOCK_NONBLOCK,0),tls);
        if (!connection.connect_to(tls) || !connection.authenticate(tls,false)) return {};
        // A migration preflight must not fill in a missing old revision.
        // The authenticated query already returns both boot identities.
        const bool record = receipt && (receipt->required_boot.empty() ||
                                        receipt->required_boot==receipt->boot);
        Writer w(max_frame);
        w.put(magic,4); w.put(record ? record_op : query_op,1);
        unsigned char nonce[16];
        if (RAND_bytes(nonce,sizeof(nonce))!=1) return {};
        for (auto byte : nonce) w.put(byte,1);
        detail::put_scope(w,scope);
        if (record) {
            w.string(receipt->boot); w.put(receipt->revision); w.put(receipt->image_digest);
        }
        if (!w.valid || !connection.write(w.bytes)) return {};
        const auto bytes = connection.read();
        WireReader r{bytes};
        if (r.blob(max_frame)!=w.bytes) return {};
        const auto floor = detail::get_floor(r);
        if (!r.done() || !detail::boot_id(floor.boot) || !detail::boot_id(floor.authorized_boot) ||
            (!floor.revision && (floor.image_digest || floor.authorized_boot!=floor.boot))) return {};
        if (receipt && (floor.boot!=receipt->boot || floor.revision!=receipt->revision ||
                        floor.image_digest!=receipt->image_digest ||
                        (!receipt->required_boot.empty() &&
                         floor.authorized_boot!=receipt->required_boot))) return {};
        return floor;
    }
};

std::optional<GpuWitnessClient> GpuWitnessClient::create(GpuWitnessScope scope,GpuWitnessEndpoint ep) {
    auto state = std::make_shared<State>();
    if (!scope.valid() || !state->tls.configure(ep,false)) return {};
    state->scope = std::move(scope);
    return GpuWitnessClient(std::move(state));
}

std::optional<GpuWitnessFloor> GpuWitnessClient::query() const {
    return state_->exchange(nullptr);
}
GpuJournalWitness GpuWitnessClient::callback() const {
    return [state=state_](const GpuJournalReceipt& r){ return state->exchange(&r).has_value(); };
}

namespace {
template<class Ledger>
void serve(Ledger& ledger,const GpuWitnessEndpoint& ep,
           const std::function<void(std::uint16_t)>& ready) {
    Tls tls;
    if (!ledger.floor() || !tls.configure(ep,true)) return;
    Socket listener(socket(AF_INET,stream,0));
    auto* address = reinterpret_cast<sockaddr*>(&tls.address);
    socklen_t size = sizeof(tls.address);
    const int one = 1;
    if (listener.fd<0 || setsockopt(listener.fd,SOL_SOCKET,SO_REUSEADDR,&one,sizeof(one)) ||
        bind(listener.fd,address,size) || listen(listener.fd,8) ||
        getsockname(listener.fd,address,&size)) return;
    ready(ntohs(tls.address.sin_port));
    while (ledger.floor()) {
        const int fd = accept4(listener.fd,nullptr,nullptr,SOCK_NONBLOCK|SOCK_CLOEXEC);
        if (fd<0 && (errno==EINTR || errno==ECONNABORTED)) continue;
        if (fd<0) return;
        Connection connection(fd,tls);
        if (connection.authenticate(tls,true)) request(connection,ledger);
    }
}
}  // namespace

void detail::serve_gpu_witness(GpuWitnessLedger& ledger,const GpuWitnessEndpoint& ep,
                               const std::function<void(std::uint16_t)>& ready) {
    serve(ledger,ep,ready);
}
void detail::serve_storage_witness(StorageLedger& ledger,const GpuWitnessEndpoint& ep,
                                  const std::function<void(std::uint16_t)>& ready) {
    serve(ledger,ep,ready);
}
}  // namespace andormu::edge
