CXX      ?= g++
CC       ?= cc
MPICC    ?= mpicc
CXXFLAGS ?= -O2 -g -std=c++17 -fPIC -Wall -Wextra
LDLIBS   := -ldl -pthread

all: libbblite.so writer

libbblite.so: src/bblite.cpp
	$(CXX) $(CXXFLAGS) -shared $< -o $@ $(LDLIBS)

writer: test/writer.c
	$(CC) -O2 -o $@ $<

mpigate: test/mpigate.c
	$(MPICC) -O2 -o $@ $<

sharedgate: test/sharedgate.c
	$(MPICC) -O2 -o $@ $<

fetchgate: test/fetchgate.c
	$(MPICC) -O2 -o $@ $<

test: all
	bash test/smoke.sh

test-mpi: all
	bash test/run_mpi.sh

clean:
	rm -f libbblite.so writer mpigate sharedgate fetchgate

.PHONY: all test test-mpi clean
