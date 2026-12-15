#pragma once

#include "check.hpp"
#include <filesystem>
#include <fstream>
#include <unistd.h>
#include <sys/wait.h>

namespace {
struct Directory {
    std::string path;
    Directory() {
        char name[] = "/tmp/andormu-edge-XXXXXX";
        CHECK(mkdtemp(name));
        path = name;
    }
    ~Directory() { std::filesystem::remove_all(path); }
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
