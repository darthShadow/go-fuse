#!/bin/bash
set -eux

# Kernel version is relevant to debugging CI failures
uname -a

# Everything must compile on Linux
go build ./...

# Not everything compiles on MacOS (try GOOS=darwin go build ./...).
# But our key packages should.
GOOS=darwin go build ./fs/... ./example/loopback/... ./fskit/...
GOOS=freebsd go build ./fs/... ./example/loopback/... 
GOOS=openbsd go build ./fs/... ./example/loopback/...
GOOS=windows go build ./fs/... ./winfsp/...
GOOS=windows go vet ./winfsp/...
GOOS=windows GOARCH=arm64 go vet ./winfsp/...
GOOS=windows GOARCH=386 go vet ./winfsp/...

GOARCH=386 GOOS=linux CGO_ENABLED=0 go build ./fs/... ./example/loopback/...
GOARCH=arm GOOS=linux CGO_ENABLED=0 go build ./fs/... ./example/loopback/...

# Run the tests. Why the flags:
# -timeout 5m ... Get a backtrace on a hung test before the CI system kills us
# -p 1 .......... Run tests serially, which also means we get live output
#                 instead of per-package buffering.
# -count 1 ...... Disable result caching, so we can see flakey tests
GO_TEST="go test -timeout 5m -p 1 -count 1"
PROFILE_TAG="${GO_PROFILE_TAG:-dev}"
PROFILE_GOMAXPROCS="${GOMAXPROCS:-0}"
# Run all tests as current user
$GO_TEST ./...

# 32-bit userspace against the 64-bit kernel. Needs CONFIG_COMPAT, and on
# arm64 a CPU that can run AArch32 (many cannot), so probe first.
case $(go env GOARCH) in
amd64) GOARCH32=386 ;;
arm64) GOARCH32=arm ;;
*) GOARCH32= ;;
esac
if [[ -n "$GOARCH32" ]]; then
  probe=$(mktemp)
  if GOARCH=$GOARCH32 CGO_ENABLED=0 go test -c -o $probe ./splice && $probe -test.run '^$' >/dev/null 2>&1; then
    GOARCH=$GOARCH32 CGO_ENABLED=0 $GO_TEST ./fuse/... ./fs/... ./posixtest ./splice ./zipfs ./newunionfs
  else
    echo "cannot run GOARCH=$GOARCH32 binaries; skipping 32-bit tests"
  fi
  rm -f $probe
fi
# The following tests need to run as root
sudo env PATH=$PATH $GO_TEST -run 'Test(DirectMount|Forget|Passthrough|IDMappedMount|ReconnectByFileHandle|SetXAttrKillSgid|LoopbackKillSuidgid)' ./fs ./fuse

# The default-GOMAXPROCS leg of the same CI matrix runs the race gate.
if [ "${PROFILE_GOMAXPROCS}" != "1" ]; then
	$GO_TEST -race ./fs ./fuse
fi

# NFS export reconnect test: needs root (for name_to_handle_at-adjacent
# privileges and exportfs) plus rpcbind/rpc.mountd/nfsd
sudo env PATH=$PATH $GO_TEST -run TestNFSExportReconnect ./example/nfs

# Run virtiofs tests (including posixtest inside a VM) if QEMU or cloud-hypervisor, and KVM are available.
# These are skipped automatically by TestMain when assets cannot be prepared.
$GO_TEST -timeout 2m -run 'Test(Basic|Posixtest|Reconnect)' ./virtiofs

make -C benchmark

# Pass 1: authoritative timing without profiling overhead.
go test ./benchmark -test.run '^$' -test.bench '.*' -test.benchmem -test.cpu 1,2

# Pass 2: one profile set for the job's ambient GOMAXPROCS.
PROF_DIR="benchmark/profiles/go${PROFILE_TAG}-gomaxprocs${PROFILE_GOMAXPROCS}"
mkdir -p "${PROF_DIR}"
go test ./benchmark -test.run '^$' -test.bench '.*' -test.benchmem \
	-test.cpuprofile "${PROF_DIR}/cpu.pprof" \
	-test.memprofile "${PROF_DIR}/mem.pprof" \
	-test.mutexprofile "${PROF_DIR}/mutex.pprof" \
	-test.mutexprofilefraction 1 \
	-test.blockprofile "${PROF_DIR}/block.pprof" \
	-test.blockprofilerate 1 \
	-o "${PROF_DIR}/benchmark.test"
test -s "${PROF_DIR}/cpu.pprof"
test -s "${PROF_DIR}/mem.pprof"
test -s "${PROF_DIR}/mutex.pprof"
test -s "${PROF_DIR}/block.pprof"
