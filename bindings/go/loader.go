package dimedb

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"unsafe"

	"github.com/ebitengine/purego"
)

type ffiFuncs struct {
	open            func(cfgPtr *byte, cfgLen uintptr, wasmPtr *byte, wasmLen uintptr, errPtr **byte, errLen *uintptr) uintptr
	beginClose      func(handle uintptr)
	close           func(handle uintptr, errPtr **byte, errLen *uintptr) int32
	callSync        func(handle uintptr, cmdPtr *byte, cmdLen uintptr, reqPtr *byte, reqLen uintptr, argsPtr *byte, argsLen uintptr, outPtr **byte, outLen *uintptr) int32
	submit          func(handle uintptr, cmdPtr *byte, cmdLen uintptr, reqPtr *byte, reqLen uintptr, argsPtr *byte, argsLen uintptr, tag uint64, errPtr **byte, errLen *uintptr) int32
	pollCompletions func(handle uintptr, timeoutMs uint32, outPtr **byte, outLen *uintptr) int32
	lookup          func(handle uintptr, reqPtr *byte, reqLen uintptr, outPtr **byte, outLen *uintptr) int32
	get             func(handle uintptr, tblPtr *byte, tblLen uintptr, keyPtr *byte, keyLen uintptr, outPtr **byte, outLen *uintptr) int32
	list            func(handle uintptr, tblPtr *byte, tblLen uintptr, afterPtr *byte, afterLen uintptr, limit uint32, outPtr **byte, outLen *uintptr) int32
	find            func(handle uintptr, tblPtr *byte, tblLen uintptr, fieldPtr *byte, fieldLen uintptr, valPtr *byte, valLen uintptr, limit uint32, outPtr **byte, outLen *uintptr) int32
	hotSwap         func(handle uintptr, wasmPtr *byte, wasmLen uintptr, outPtr **byte, outLen *uintptr) int32
	backup          func(handle uintptr, dirPtr *byte, dirLen uintptr, outPtr **byte, outLen *uintptr) int32
	publishedSeq    func(handle uintptr) uint64
	stats           func(handle uintptr, outPtr **byte, outLen *uintptr) int32
	isStopped       func(handle uintptr) int32
	freeBuf         func(ptr *byte, length uintptr)
}

var (
	libMu  sync.Mutex
	libFFI *ffiFuncs
)

func sharedLibName() string {
	if runtime.GOOS == "darwin" {
		return "libdimedb.dylib"
	}
	return "libdimedb.so"
}

func candidateLibraryPaths(explicit string) []string {
	var paths []string
	if explicit != "" {
		paths = append(paths, explicit)
	}
	if env := os.Getenv("DIMEDB_LIB_PATH"); env != "" {
		paths = append(paths, env)
	}
	name := sharedLibName()
	if exe, err := os.Executable(); err == nil {
		paths = append(paths, filepath.Join(filepath.Dir(exe), name))
	}
	if cwd, err := os.Getwd(); err == nil {
		paths = append(paths,
			filepath.Join(cwd, name),
			filepath.Join(cwd, "..", "..", "target", "release", name),
			filepath.Join(cwd, "..", "..", "target", "debug", name),
		)
	}
	// Fallback to dynamic loader search path (LD_LIBRARY_PATH / DYLD_LIBRARY_PATH / /usr/local/lib).
	paths = append(paths, name)
	return paths
}

func loadFFI(explicitPath string) (*ffiFuncs, error) {
	libMu.Lock()
	defer libMu.Unlock()
	if libFFI != nil {
		return libFFI, nil
	}

	var (
		libHandle uintptr
		lastErr   error
		tried     []string
	)
	for _, p := range candidateLibraryPaths(explicitPath) {
		tried = append(tried, p)
		h, err := purego.Dlopen(p, purego.RTLD_NOW|purego.RTLD_GLOBAL)
		if err == nil {
			libHandle = h
			break
		}
		lastErr = err
	}
	if libHandle == 0 {
		return nil, fmt.Errorf("failed to load %s (tried %v): %w — build with `cargo build --release -p dimedb-ffi` or set DIMEDB_LIB_PATH", sharedLibName(), tried, lastErr)
	}

	f := &ffiFuncs{}
	purego.RegisterLibFunc(&f.open, libHandle, "dimedb_open")
	purego.RegisterLibFunc(&f.beginClose, libHandle, "dimedb_begin_close")
	purego.RegisterLibFunc(&f.close, libHandle, "dimedb_close")
	purego.RegisterLibFunc(&f.callSync, libHandle, "dimedb_call_sync")
	purego.RegisterLibFunc(&f.submit, libHandle, "dimedb_submit")
	purego.RegisterLibFunc(&f.pollCompletions, libHandle, "dimedb_poll_completions")
	purego.RegisterLibFunc(&f.lookup, libHandle, "dimedb_lookup")
	purego.RegisterLibFunc(&f.get, libHandle, "dimedb_get")
	purego.RegisterLibFunc(&f.list, libHandle, "dimedb_list")
	purego.RegisterLibFunc(&f.find, libHandle, "dimedb_find")
	purego.RegisterLibFunc(&f.hotSwap, libHandle, "dimedb_hot_swap")
	purego.RegisterLibFunc(&f.backup, libHandle, "dimedb_backup")
	purego.RegisterLibFunc(&f.publishedSeq, libHandle, "dimedb_published_seq")
	purego.RegisterLibFunc(&f.stats, libHandle, "dimedb_stats")
	purego.RegisterLibFunc(&f.isStopped, libHandle, "dimedb_is_stopped")
	purego.RegisterLibFunc(&f.freeBuf, libHandle, "dimedb_free_buf")

	libFFI = f
	return libFFI, nil
}

func bytesPtrLen(b []byte) (*byte, uintptr) {
	if len(b) == 0 {
		return nil, 0
	}
	return &b[0], uintptr(len(b))
}

func takeBuf(f *ffiFuncs, ptr *byte, length uintptr) []byte {
	if ptr == nil || length == 0 {
		if ptr != nil {
			f.freeBuf(ptr, length)
		}
		return nil
	}
	src := unsafe.Slice(ptr, int(length))
	dst := make([]byte, len(src))
	copy(dst, src)
	f.freeBuf(ptr, length)
	return dst
}
