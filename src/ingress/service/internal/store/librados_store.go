//go:build librados

package store

/*
#cgo LDFLAGS: -lrados
#include <stdlib.h>
#include <string.h>
#include <errno.h>
#include <rados/librados.h>

static int wrap_read_omap_keys(
    rados_ioctx_t ioctx,
    const char *oid,
    const char **keys,
    size_t num_keys,
    char ***out_keys,
    char ***out_vals,
    size_t **out_lens,
    size_t *out_count
) {
    rados_read_op_t op = rados_create_read_op();
    if (!op) return -ENOMEM;

    size_t *key_lens = (size_t *)malloc(sizeof(size_t) * num_keys);
    if (!key_lens) {
        rados_release_read_op(op);
        return -ENOMEM;
    }
    for (size_t i = 0; i < num_keys; ++i) {
        key_lens[i] = strlen(keys[i]);
    }

    rados_omap_iter_t iter = NULL;
    int prval = 0;
    rados_read_op_omap_get_vals_by_keys2(op, (char const* const*)keys, num_keys, key_lens, &iter, &prval);

    int ret = rados_read_op_operate(op, ioctx, oid, 0);
    free(key_lens);

    if (ret < 0) {
        rados_release_read_op(op);
        return ret;
    }
    if (prval < 0) {
        rados_release_read_op(op);
        return prval;
    }

    // Allocate arrays for output
    char **keys_arr = (char **)malloc(sizeof(char *) * num_keys);
    char **vals_arr = (char **)malloc(sizeof(char *) * num_keys);
    size_t *lens_arr = (size_t *)malloc(sizeof(size_t) * num_keys);
    size_t count = 0;

    char *k = NULL;
    char *v = NULL;
    size_t v_len = 0;

    while (iter && count < num_keys) {
        int iter_ret = rados_omap_get_next(iter, &k, &v, &v_len);
        if (iter_ret < 0 || !k) break;

        keys_arr[count] = strdup(k);
        vals_arr[count] = (char *)malloc(v_len + 1);
        if (v && v_len > 0) {
            memcpy(vals_arr[count], v, v_len);
        }
        vals_arr[count][v_len] = '\0';
        lens_arr[count] = v_len;
        count++;
    }

    rados_release_read_op(op);

    *out_keys = keys_arr;
    *out_vals = vals_arr;
    *out_lens = lens_arr;
    *out_count = count;
    return 0;
}

static void free_omap_read_results(
    char **keys,
    char **vals,
    size_t *lens,
    size_t count
) {
    if (keys) {
        for (size_t i = 0; i < count; ++i) {
            free(keys[i]);
        }
        free(keys);
    }
    if (vals) {
        for (size_t i = 0; i < count; ++i) {
            free(vals[i]);
        }
        free(vals);
    }
    if (lens) {
        free(lens);
    }
}

static int wrap_set_omap_vals(
    rados_ioctx_t ioctx,
    const char *oid,
    const char **keys,
    const char **vals,
    const size_t *val_lens,
    size_t count
) {
    rados_write_op_t op = rados_create_write_op();
    if (!op) return -ENOMEM;

    size_t *key_lens = (size_t *)malloc(sizeof(size_t) * count);
    if (!key_lens) {
        rados_release_write_op(op);
        return -ENOMEM;
    }
    for (size_t i = 0; i < count; ++i) {
        key_lens[i] = strlen(keys[i]);
    }

    rados_write_op_create(op, LIBRADOS_CREATE_IDEMPOTENT, NULL);
    rados_write_op_omap_set2(
        op,
        (char const* const*)keys,
        (char const* const*)vals,
        key_lens,
        val_lens,
        count
    );

    int ret = rados_write_op_operate(op, ioctx, oid, NULL, 0);
    free(key_lens);
    rados_release_write_op(op);
    return ret;
}

static int wrap_upsert_schedule(
    rados_ioctx_t ioctx,
    const char *oid,
    const char **keys,
    size_t count
) {
    rados_write_op_t op = rados_create_write_op();
    if (!op) return -ENOMEM;

    rados_write_op_create(op, LIBRADOS_CREATE_IDEMPOTENT, NULL);

    const char **vals = (const char **)malloc(sizeof(char *) * count);
    size_t *val_lens = (size_t *)malloc(sizeof(size_t) * count);
    size_t *key_lens = (size_t *)malloc(sizeof(size_t) * count);

    for (size_t i = 0; i < count; ++i) {
        vals[i] = "1";
        val_lens[i] = 1;
        key_lens[i] = strlen(keys[i]);
    }

    rados_write_op_omap_set2(
        op,
        (char const* const*)keys,
        (char const* const*)vals,
        key_lens,
        val_lens,
        count
    );

    int ret = rados_write_op_operate(op, ioctx, oid, NULL, 0);
    free(vals);
    free(val_lens);
    free(key_lens);
    rados_release_write_op(op);
    return ret;
}
*/
import "C"

import (
	"context"
	"fmt"
	"strconv"
	"sync"
	"unsafe"
)

type RadosConfig struct {
	ClusterName      string
	CephConf         string
	KeyringPath      string
	CounterPool      string
	SchedulePool     string
	Namespace        string
	RadosOsdTimeout  int
	RadosMonTimeout  int
}

type LibradosStore struct {
	mu           sync.Mutex
	cluster      C.rados_t
	counterIoctx C.rados_ioctx_t
	schedIoctx   C.rados_ioctx_t
	closed       bool
}

func NewLibradosStore(cfg RadosConfig) (*LibradosStore, error) {
	cCluster := C.CString(cfg.ClusterName)
	defer C.free(unsafe.Pointer(cCluster))

	var cluster C.rados_t
	ret := C.rados_create2(&cluster, cCluster, nil, 0)
	if ret < 0 {
		return nil, fmt.Errorf("rados_create2 error: %d", ret)
	}

	cConf := C.CString(cfg.CephConf)
	defer C.free(unsafe.Pointer(cConf))
	ret = C.rados_conf_read_file(cluster, cConf)
	if ret < 0 {
		C.rados_shutdown(cluster)
		return nil, fmt.Errorf("rados_conf_read_file(%s) error: %d", cfg.CephConf, ret)
	}

	if cfg.KeyringPath != "" {
		cKeyringKey := C.CString("keyring")
		cKeyringVal := C.CString(cfg.KeyringPath)
		C.rados_conf_set(cluster, cKeyringKey, cKeyringVal)
		C.free(unsafe.Pointer(cKeyringKey))
		C.free(unsafe.Pointer(cKeyringVal))
	}

	// Set timeouts
	cOsdTimeoutKey := C.CString("rados_osd_op_timeout")
	cOsdTimeoutVal := C.CString(strconv.Itoa(cfg.RadosOsdTimeout))
	C.rados_conf_set(cluster, cOsdTimeoutKey, cOsdTimeoutVal)
	C.free(unsafe.Pointer(cOsdTimeoutKey))
	C.free(unsafe.Pointer(cOsdTimeoutVal))

	cMonTimeoutKey := C.CString("rados_mon_op_timeout")
	cMonTimeoutVal := C.CString(strconv.Itoa(cfg.RadosMonTimeout))
	C.rados_conf_set(cluster, cMonTimeoutKey, cMonTimeoutVal)
	C.free(unsafe.Pointer(cMonTimeoutKey))
	C.free(unsafe.Pointer(cMonTimeoutVal))

	ret = C.rados_connect(cluster)
	if ret < 0 {
		C.rados_shutdown(cluster)
		return nil, fmt.Errorf("rados_connect error: %d", ret)
	}

	cCounterPool := C.CString(cfg.CounterPool)
	defer C.free(unsafe.Pointer(cCounterPool))
	var counterIoctx C.rados_ioctx_t
	ret = C.rados_ioctx_create(cluster, cCounterPool, &counterIoctx)
	if ret < 0 {
		C.rados_shutdown(cluster)
		return nil, fmt.Errorf("rados_ioctx_create(%s) error: %d", cfg.CounterPool, ret)
	}

	cSchedulePool := C.CString(cfg.SchedulePool)
	defer C.free(unsafe.Pointer(cSchedulePool))
	var schedIoctx C.rados_ioctx_t
	ret = C.rados_ioctx_create(cluster, cSchedulePool, &schedIoctx)
	if ret < 0 {
		C.rados_ioctx_destroy(counterIoctx)
		C.rados_shutdown(cluster)
		return nil, fmt.Errorf("rados_ioctx_create(%s) error: %d", cfg.SchedulePool, ret)
	}

	if cfg.Namespace != "" {
		cNs := C.CString(cfg.Namespace)
		defer C.free(unsafe.Pointer(cNs))
		C.rados_ioctx_set_namespace(counterIoctx, cNs)
		C.rados_ioctx_set_namespace(schedIoctx, cNs)
	}

	return &LibradosStore{
		cluster:      cluster,
		counterIoctx: counterIoctx,
		schedIoctx:   schedIoctx,
	}, nil
}

func (s *LibradosStore) ReadCounters(_ context.Context, oid string, keys []string) (map[string]int64, error) {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return nil, ErrPermanent
	}

	if len(keys) == 0 {
		return make(map[string]int64), nil
	}

	cOid := C.CString(oid)
	defer C.free(unsafe.Pointer(cOid))

	cKeys := make([]*C.char, len(keys))
	for i, k := range keys {
		cKeys[i] = C.CString(k)
		defer C.free(unsafe.Pointer(cKeys[i]))
	}

	var outKeys **C.char
	var outVals **C.char
	var outLens *C.size_t
	var outCount C.size_t

	ret := C.wrap_read_omap_keys(
		s.counterIoctx,
		cOid,
		(**C.char)(unsafe.Pointer(&cKeys[0])),
		C.size_t(len(keys)),
		&outKeys,
		&outVals,
		&outLens,
		&outCount,
	)

	// -ENOENT means object does not exist yet -> all keys are 0
	if ret == -2 { // ENOENT
		res := make(map[string]int64, len(keys))
		for _, k := range keys {
			res[k] = 0
		}
		return res, nil
	}

	if ret < 0 {
		return nil, fmt.Errorf("librados read_omap error: %d", ret)
	}

	defer C.free_omap_read_results(outKeys, outVals, outLens, outCount)

	res := make(map[string]int64, len(keys))
	for _, k := range keys {
		res[k] = 0 // default absent
	}

	count := int(outCount)
	sliceKeys := (*[1 << 20]*C.char)(unsafe.Pointer(outKeys))[:count:count]
	sliceVals := (*[1 << 20]*C.char)(unsafe.Pointer(outVals))[:count:count]

	for i := 0; i < count; i++ {
		k := C.GoString(sliceKeys[i])
		vStr := C.GoString(sliceVals[i])
		val, err := strconv.ParseInt(vStr, 10, 64)
		if err != nil || val < 0 {
			// Skip or mark invalid value
			continue
		}
		res[k] = val
	}

	return res, nil
}

func (s *LibradosStore) SetCounters(_ context.Context, oid string, totals map[string]int64) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return ErrPermanent
	}

	if len(totals) == 0 {
		return nil
	}

	cOid := C.CString(oid)
	defer C.free(unsafe.Pointer(cOid))

	n := len(totals)
	cKeys := make([]*C.char, n)
	cVals := make([]*C.char, n)
	cLens := make([]C.size_t, n)

	idx := 0
	for k, v := range totals {
		cKeys[idx] = C.CString(k)
		defer C.free(unsafe.Pointer(cKeys[idx]))

		vStr := strconv.FormatInt(v, 10)
		cVals[idx] = C.CString(vStr)
		defer C.free(unsafe.Pointer(cVals[idx]))

		cLens[idx] = C.size_t(len(vStr))
		idx++
	}

	ret := C.wrap_set_omap_vals(
		s.counterIoctx,
		cOid,
		(**C.char)(unsafe.Pointer(&cKeys[0])),
		(**C.char)(unsafe.Pointer(&cVals[0])),
		(*C.size_t)(unsafe.Pointer(&cLens[0])),
		C.size_t(n),
	)

	if ret < 0 {
		return fmt.Errorf("librados write_omap error: %d", ret)
	}

	return nil
}

func (s *LibradosStore) UpsertSchedule(_ context.Context, oid string, keys []string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return ErrPermanent
	}

	if len(keys) == 0 {
		return nil
	}

	cOid := C.CString(oid)
	defer C.free(unsafe.Pointer(cOid))

	n := len(keys)
	cKeys := make([]*C.char, n)
	for i, k := range keys {
		cKeys[i] = C.CString(k)
		defer C.free(unsafe.Pointer(cKeys[i]))
	}

	ret := C.wrap_upsert_schedule(
		s.schedIoctx,
		cOid,
		(**C.char)(unsafe.Pointer(&cKeys[0])),
		C.size_t(n),
	)

	if ret < 0 {
		return fmt.Errorf("librados upsert_schedule error: %d", ret)
	}

	return nil
}

func (s *LibradosStore) Close() error {
	s.mu.Lock()
	defer s.mu.Unlock()

	if s.closed {
		return nil
	}
	s.closed = true

	C.rados_ioctx_destroy(s.counterIoctx)
	C.rados_ioctx_destroy(s.schedIoctx)
	C.rados_shutdown(s.cluster)
	return nil
}
