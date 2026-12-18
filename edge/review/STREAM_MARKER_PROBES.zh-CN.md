# 两个独立计时探针的源码

[复核报告](STREAM_MARKER.zh-CN.md)中的额外试验使用下列临时探针。保留当时编译的源码，便于核对数据中的 SHA-256。它们不参与运行时构建。代码块以一个换行结尾。

## 旧文件引用

在 9820071 版 Edge 上编译为独立程序。使用 C++17、优化级别 O3，保留断言，包含 include 和 src，链接 libandormu_edge.a，使用链接器选项 `--wrap=linkat --wrap=close --wrap=renameat`。唯一参数是本次专用的空测试目录。输出列顺序见[原始记录](stream-marker-metadata.json)。

```cpp
#include "durable.hpp"
#include <array>
#include <iostream>
#include <filesystem>
#include <fcntl.h>
#include <unistd.h>
#include <cassert>
using namespace andormu::edge;
using namespace std::chrono;
long now() {return duration_cast<nanoseconds>(steady_clock::now().time_since_epoch()).count();}
static std::array<long,3> stamps;
extern "C" int __real_renameat(int,const char*,int,const char*);
extern "C" int __real_linkat(int,const char*,int,const char*,int);
extern "C" int __real_close(int);
extern "C" int __wrap_renameat(int fd,const char* a,int fd2,const char* b) {
  auto at = now(); int out=__real_renameat(fd,a,fd2,b); stamps[2]+=now()-at;return out;
}
extern "C" int __wrap_linkat(int fd,const char* a,int fd2,const char* b,int flags) {
  auto at=now(); int out=__real_linkat(fd,a,fd2,b,flags); stamps[0]+=now()-at;return out;
}
extern "C" int __wrap_close(int fd) {auto t=now(); int out=__real_close(fd); stamps[1]+=now()-t; return out;}
int main(int argc,char** argv) {
 assert(argc==2);
 auto file=detail::DurableFile::open(argv[1],true);
 assert(file);
 ipc::wire::Writer marker,body; marker.put(100);body.bytes.resize(16384);
 assert(file->save(marker));
 std::array<int,4> order{0,1,1,0};
 for(int i=0;i<80;++i){
  bool hold=order[i%4];
  marker.bytes[0]=i;body.bytes[0]=i;
  assert(file->stage_window(marker));
  usleep(30000);
  for(int j=0;j<2;++j){
   int fd=-1;
   stamps={};
   detail::SyncTimes times;
   auto start=now();
   if(hold) {fd=openat(file->directory_fd(),"image",O_RDONLY|O_CLOEXEC|O_NOFOLLOW);assert(fd>=0);}
   assert(j?file->save(marker,&times):file->save_window(body,&times));
   auto total=now()-start;
   auto phases=stamps;
   if(fd>=0) assert(!close(fd));
   auto end=now()-start-total;
   std::cout<<i<<" "<<hold<<" "<<j<<" "<<total<<" "<<times.file.count()<<" "<<times.directory.count()<<" "<<phases[0]<<" "<<phases[1]<<" "<<phases[2]<<" "<<end<<"\n";
  }
 }
}
```

## 接管方目录同步

在 da1ba80 的 Release 探针链接步骤中额外加入以下编译单元和链接器选项 `--wrap=flock --wrap=fsync`。两侧使用同一探针，各模式共 48 次。每次主进程结束时从标准错误取一条 promotion，按运行顺序分别填入[记录](stream-marker-promotion.jsonl)的 lease_us、identity_us 和 promote_sync_us。第二段从取得锁开始，到进入目录同步为止。

```cpp
#include <chrono>
#include <sys/file.h>
#include <cstdio>
#include <unistd.h>
using namespace std::chrono;
static long us() {return duration_cast<microseconds>(steady_clock::now().time_since_epoch()).count();}
extern "C" int __real_flock(int,int);
extern "C" int __real_fsync(int);
static thread_local long started,lease,entered,done;
static const pid_t parent=getpid();
extern "C" int __wrap_flock(int f,int op) {
 if(!started && op==(LOCK_EX|LOCK_NB) && getpid()==parent) {
   started=us(); int r=__real_flock(f,op); lease=us(); return r;
 }
 return __real_flock(f,op);
}
extern "C" int __wrap_fsync(int f) {
 if(lease && !entered) {
   entered=us(); int r=__real_fsync(f); done=us(); return r;
 }
 return __real_fsync(f);
}
__attribute__((destructor)) void summary() {
 if(getpid()==parent) fprintf(stderr,"promotion %ld %ld %ld\n",lease-started,entered-lease,done-entered);
}
```
