// Purpose: Low-level compound RADOS write operations with atomic omap compare (omap_cmp2).
// Spec reference: PLAN_v1.md §8.1, §8.2.
// Key Invariant: Executes create, omap_cmp2, omap_set2, and omap_rm_keys2 in a single atomic compound op.
// Boundary: Direct cgo interface with librados; requires build tag librados.

//go:build librados

package radosop

/*
#cgo LDFLAGS: -lrados
#include <rados/librados.h>
#include <stdlib.h>
#include <string.h>
#include <errno.h>

static int do_operate(rados_ioctx_t io, const char *oid,
                      int create_idempotent,
                      int ncmp, char **ckeys, size_t *ckey_lens,
                      char **cvals, size_t *cval_lens, int *prvals,
                      int nset, char **skeys, char **svals,
                      size_t *skey_lens, size_t *sval_lens,
                      int nrm, char **rkeys, size_t *rkey_lens) {
    rados_write_op_t w = rados_create_write_op();
    if (!w) {
        return -ENOMEM;
    }
    if (create_idempotent) {
        rados_write_op_create(w, LIBRADOS_CREATE_IDEMPOTENT, NULL);
    }
    for (int i = 0; i < ncmp; i++) {
        rados_write_op_omap_cmp2(w, ckeys[i], LIBRADOS_CMPXATTR_OP_EQ, cvals[i],
                                 ckey_lens[i], cval_lens[i], &prvals[i]);
    }
    if (nset > 0) {
        rados_write_op_omap_set2(w, (char const* const*)skeys, (char const* const*)svals,
                                 skey_lens, sval_lens, (size_t)nset);
    }
    if (nrm > 0) {
        rados_write_op_omap_rm_keys2(w, (char const* const*)rkeys, rkey_lens, (size_t)nrm);
    }
    int r = rados_write_op_operate(w, io, oid, NULL, 0);
    rados_release_write_op(w);
    return r;
}
*/
import "C"

import (
	"fmt"
	"strings"
	"syscall"
	"unsafe"

	"github.com/ceph/go-ceph/rados"
)

type KV struct {
	Key string
	Val []byte
}

type CmpSet struct {
	CreateIdempotent bool
	CmpEq            []KV     // omap_cmp2(key, EQ, val); Val empty = key must be absent
	Set              []KV     // omap_set2
	Rm               []string // omap_rm_keys2
}

func mapWriteError(r int) error {
	if r == 0 {
		return nil
	}
	errNo := syscall.Errno(-r)
	switch errNo {
	case syscall.ECANCELED:
		return fmt.Errorf("%w: %v", ErrCASConflict, errNo)
	case syscall.ENOENT:
		return fmt.Errorf("%w: %v", ErrObjectNotFound, errNo)
	case syscall.EAGAIN, syscall.EBUSY, syscall.ENOMEM:
		return fmt.Errorf("%w: %v", ErrTransient, errNo)
	case syscall.ETIMEDOUT:
		return fmt.Errorf("%w: %v", ErrUnknownOutcome, errNo)
	case syscall.EACCES, syscall.EPERM, syscall.EINVAL, syscall.E2BIG, syscall.EOPNOTSUPP:
		return fmt.Errorf("%w: %v", ErrPermanent, errNo)
	default:
		return fmt.Errorf("%w: %v", ErrUnknownOutcome, errNo)
	}
}

// Operate executes exactly one compound rados_write_op_operate on (ioctx, oid).
func Operate(ioctx *rados.IOContext, oid string, op CmpSet) error {
	if !op.CreateIdempotent && len(op.CmpEq) == 0 && len(op.Set) == 0 && len(op.Rm) == 0 {
		panic("radosop.Operate called with empty CmpSet operation")
	}

	if strings.IndexByte(oid, 0) >= 0 {
		return fmt.Errorf("%w: oid contains NUL byte", ErrPermanent)
	}

	cOid := C.CString(oid)
	defer C.free(unsafe.Pointer(cOid))

	var allocs []unsafe.Pointer
	defer func() {
		for _, ptr := range allocs {
			C.free(ptr)
		}
	}()

	allocBytes := func(b []byte) (unsafe.Pointer, C.size_t) {
		if len(b) == 0 {
			dummy := C.malloc(1)
			allocs = append(allocs, dummy)
			return dummy, 0
		}
		ptr := C.CBytes(b)
		allocs = append(allocs, ptr)
		return ptr, C.size_t(len(b))
	}

	allocString := func(s string) (unsafe.Pointer, C.size_t) {
		return allocBytes([]byte(s))
	}

	ncmp := len(op.CmpEq)
	var ckeys, cvals []*C.char
	var ckeyLens, cvalLens []C.size_t
	var prvals []C.int

	if ncmp > 0 {
		ckeys = make([]*C.char, ncmp)
		cvals = make([]*C.char, ncmp)
		ckeyLens = make([]C.size_t, ncmp)
		cvalLens = make([]C.size_t, ncmp)
		prvals = make([]C.int, ncmp)

		for i, kv := range op.CmpEq {
			kPtr, kLen := allocString(kv.Key)
			vPtr, vLen := allocBytes(kv.Val)
			ckeys[i] = (*C.char)(kPtr)
			ckeyLens[i] = kLen
			cvals[i] = (*C.char)(vPtr)
			cvalLens[i] = vLen
		}
	}

	nset := len(op.Set)
	var skeys, svals []*C.char
	var skeyLens, svalLens []C.size_t

	if nset > 0 {
		skeys = make([]*C.char, nset)
		svals = make([]*C.char, nset)
		skeyLens = make([]C.size_t, nset)
		svalLens = make([]C.size_t, nset)

		for i, kv := range op.Set {
			kPtr, kLen := allocString(kv.Key)
			vPtr, vLen := allocBytes(kv.Val)
			skeys[i] = (*C.char)(kPtr)
			skeyLens[i] = kLen
			svals[i] = (*C.char)(vPtr)
			svalLens[i] = vLen
		}
	}

	nrm := len(op.Rm)
	var rkeys []*C.char
	var rkeyLens []C.size_t

	if nrm > 0 {
		rkeys = make([]*C.char, nrm)
		rkeyLens = make([]C.size_t, nrm)

		for i, k := range op.Rm {
			kPtr, kLen := allocString(k)
			rkeys[i] = (*C.char)(kPtr)
			rkeyLens[i] = kLen
		}
	}

	var pCkeys, pCvals **C.char
	var pCkeyLens, pCvalLens *C.size_t
	var pPrvals *C.int
	if ncmp > 0 {
		pCkeys = &ckeys[0]
		pCvals = &cvals[0]
		pCkeyLens = &ckeyLens[0]
		pCvalLens = &cvalLens[0]
		pPrvals = &prvals[0]
	}

	var pSkeys, pSvals **C.char
	var pSkeyLens, pSvalLens *C.size_t
	if nset > 0 {
		pSkeys = &skeys[0]
		pSvals = &svals[0]
		pSkeyLens = &skeyLens[0]
		pSvalLens = &svalLens[0]
	}

	var pRkeys **C.char
	var pRkeyLens *C.size_t
	if nrm > 0 {
		pRkeys = &rkeys[0]
		pRkeyLens = &rkeyLens[0]
	}

	cCreate := C.int(0)
	if op.CreateIdempotent {
		cCreate = 1
	}

	cIoctx := (C.rados_ioctx_t)(ioctx.Pointer())

	r := C.do_operate(cIoctx, cOid, cCreate,
		C.int(ncmp), pCkeys, pCkeyLens, pCvals, pCvalLens, pPrvals,
		C.int(nset), pSkeys, pSvals, pSkeyLens, pSvalLens,
		C.int(nrm), pRkeys, pRkeyLens)

	if ncmp > 0 {
		for i := 0; i < ncmp; i++ {
			if prvals[i] == -C.ECANCELED {
				return ErrCASConflict
			}
		}
	}

	return mapWriteError(int(r))
}
