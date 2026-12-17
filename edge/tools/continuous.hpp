#pragma once

#include "andormu/edge/cpu.hpp"
#include "andormu/edge/dag.hpp"

int continuous(const andormu::edge::Dag&,int argc,char** argv);
void rolling_receipt(const andormu::edge::CpuRecord&,const andormu::edge::Slot&);
