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
		CounterPool:     cfg.CounterPool,
		SchedulePool:    cfg.SchedulePool,
		Namespace:       cfg.Namespace,
		RadosOsdTimeout: cfg.RadosOsdOpTimeoutSeconds,
		RadosMonTimeout: cfg.RadosMonOpTimeoutSeconds,
		WorkerShardCnt:  cfg.WorkerShardCnt,
	}
	return store.NewLibradosStore(radosCfg)
}
