#pragma once

#include "check.hpp"
#include "../src/hash.hpp"
#include <filesystem>
#include <fstream>
#include <unistd.h>
#include <sys/wait.h>

namespace {
constexpr char prior_boot[] = "12123123-4567-489a-bcde-f0123456789a";
struct Directory {
    std::string path;
    explicit Directory(const std::string& parent="/tmp") {
        path = parent+"/andormu-edge-XXXXXX";
        CHECK(mkdtemp(path.data()));
    }
    ~Directory() { std::filesystem::remove_all(path); }
    // Simulate a checksummed EDG image created under another Linux boot.
    // Only fixtures are rewritten. Production reads boot_id from the kernel.
    void previous(const std::string& boot=prior_boot) const {
        std::ifstream in(path+"/image",std::ios::binary);
        std::string bytes{std::istreambuf_iterator<char>(in),{}};
        CHECK(bytes.size()>58 && boot.size()==36 && bytes.substr(6,36)!=boot);
        bytes.replace(6,36,boot);
        andormu::edge::detail::Hash h;
        for (std::size_t i=0; i<bytes.size()-8; ++i) h.byte(static_cast<unsigned char>(bytes[i]));
        for (int i=0; i<8; ++i)
            bytes[bytes.size()-1-i] = static_cast<char>(h.value>>(i*8));
        std::ofstream out(path+"/image",std::ios::binary);
        out << bytes;
        CHECK(out.good());
    }
    void corrupt() const {
        std::fstream file(path+"/image",std::ios::in|std::ios::out|std::ios::binary);
        file.seekg(-1,std::ios::end);
        const int byte = file.get();
        CHECK(byte>=0);
        file.seekp(-1,std::ios::end);
        file.put(static_cast<char>(byte^1));
        CHECK(file.good());
    }
};
void joined(pid_t child) {
    int status = 0;
    CHECK(waitpid(child,&status,0)==child && WIFEXITED(status) && WEXITSTATUS(status)==0);
}
}  // namespace
