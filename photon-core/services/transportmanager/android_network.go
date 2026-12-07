//go:build android && cgo

package transportmanager

/*
#cgo LDFLAGS: -landroid
#include <android/multinetwork.h>
#include <netdb.h>
#include <stdlib.h>

static int photon_getaddrinfo(net_handle_t network, const char *host, struct addrinfo **out) {
	struct addrinfo hints = { .ai_family = AF_UNSPEC, .ai_socktype = SOCK_STREAM };
	return android_getaddrinfofornetwork(network, host, NULL, &hints, out);
}

static int photon_numeric_addr(const struct addrinfo *info, char *host, socklen_t capacity) {
	return getnameinfo(info->ai_addr, info->ai_addrlen, host, capacity, NULL, 0, NI_NUMERICHOST);
}
*/
import "C"

import (
	"context"
	"fmt"
	"net/netip"
	"syscall"
	"unsafe"
)

// AndroidNetworkSnapshot consumes a complete callback-derived view of a Network.
// Pass Network.getNetworkHandle(), not the old netId or a process-wide bind.
func AndroidNetworkSnapshot(generation, handle uint64, complete, blocked, ipv4, ipv6 bool) NetworkSnapshot {
	return NetworkSnapshot{
		Generation: generation, Handle: handle, Complete: complete && handle != 0,
		Blocked: blocked, IPv4: ipv4, IPv6: ipv6, Bind: bindAndroidNetwork,
		Resolve: func(ctx context.Context, host string) ([]netip.Addr, error) {
			return resolveAndroidNetwork(ctx, handle, host)
		},
	}
}

func bindAndroidNetwork(handle uint64, fd uintptr) error {
	if result, err := C.android_setsocknetwork(C.net_handle_t(handle), C.int(fd)); result != 0 {
		if err != nil {
			return err
		}
		return syscall.EIO
	}
	return nil
}

func resolveAndroidNetwork(ctx context.Context, handle uint64, host string) ([]netip.Addr, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	name := C.CString(host)
	defer C.free(unsafe.Pointer(name))
	var records *C.struct_addrinfo
	// Android's blocking resolver has no per-call Go cancellation hook. The
	// candidate retains its reservation until the native call returns.
	if code := C.photon_getaddrinfo(C.net_handle_t(handle), name, &records); code != 0 {
		return nil, fmt.Errorf("android network resolver: code %d", int(code))
	}
	defer C.freeaddrinfo(records)
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var addresses []netip.Addr
	for record := records; record != nil && len(addresses) < 32; record = record.ai_next {
		var numeric [C.NI_MAXHOST]C.char
		if C.photon_numeric_addr(record, &numeric[0], C.socklen_t(len(numeric))) != 0 {
			continue
		}
		address, err := netip.ParseAddr(C.GoString(&numeric[0]))
		if err == nil {
			addresses = append(addresses, address)
		}
	}
	return addresses, nil
}
