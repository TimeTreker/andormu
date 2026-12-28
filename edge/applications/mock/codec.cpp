#include "andormu/edge/mock.hpp"
#include <cstring>

namespace andormu::edge {
PayloadCodec mock_codec() {
    return {
        [](const std::string&,const std::any& value,void* out,std::size_t limit) -> std::size_t {
            const auto& fields = std::any_cast<const MockData&>(value);
            auto* buf = static_cast<unsigned char*>(out);
            std::size_t used = 0;
            for (const auto& [key,v] : fields) {
                if (key.empty() || key.size()>128 || limit-used<1+key.size()+sizeof(v)) return 0;
                buf[used++] = static_cast<unsigned char>(key.size());
                std::memcpy(buf+used,key.data(),key.size());
                used += key.size();
                std::memcpy(buf+used,&v,sizeof(v));
                used += sizeof(v);
            }
            return used;
        },
        [](const std::string&,const void* data,std::size_t size) -> std::any {
            auto* buf = static_cast<const unsigned char*>(data);
            MockData fields;
            for (std::size_t pos=0; pos<size;) {
                std::int64_t v;
                const auto n = buf[pos++];
                if (!n || n>128 || size-pos<n+sizeof(v)) return {};
                std::string key(reinterpret_cast<const char*>(buf+pos),n);
                pos += n;
                std::memcpy(&v,buf+pos,sizeof(v));
                pos += sizeof(v);
                if (!fields.emplace(std::move(key),v).second) return {};
            }
            if (fields.empty()) return {};
            return fields;
        }
    };
}
}  // namespace andormu::edge
