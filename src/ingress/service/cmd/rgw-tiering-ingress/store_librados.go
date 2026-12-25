// SPDX-License-Identifier: LGPL-2.1-or-later

//go:build librados

package main

import (
	"github.com/strycks/rgw-tiering-ingress/internal/config"
	"github.com/strycks/rgw-tiering-ingress/internal/store"
)

func initStore(cfg *config.Config) (store.Store, error) {
	radosCfg := store.RadosConfig{
		ClusterName:     cfg.CephCluster,
		CephConf:        cfg.CephConf,
		CephIdentity:    cfg.CephIdentity,
		KeyringPath:     cfg.KeyringPath,
		StatePool:       cfg.StatePool,
		ControlPool:     cfg.ControlPool,
		CounterPool:     cfg.CounterPool,
		SchedulePool:    cfg.SchedulePool,
		BaseNamespace:   cfg.BaseNamespace,
		RadosOsdTimeout: cfg.RadosOsdOpTimeoutSeconds,
		RadosMonTimeout: cfg.RadosMonOpTimeoutSeconds,
		WorkerShardCnt:  cfg.WorkerShardCnt,
	}
	st, err := store.NewLibradosStore(radosCfg)
	if err != nil {
		return nil, err
	}
	cfg.DaySeconds = st.DaySeconds()
	cfg.Namespace = st.Namespace()
	return st, nil
}
