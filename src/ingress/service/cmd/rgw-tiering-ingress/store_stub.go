// SPDX-License-Identifier: LGPL-2.1-or-later

//go:build !librados

package main

import (
	"errors"

	"github.com/strycks/rgw-tiering-ingress/internal/config"
	"github.com/strycks/rgw-tiering-ingress/internal/store"
)

func initStore(_ *config.Config) (store.Store, error) {
	return nil, errors.New("binary was built without '-tags librados'; cannot connect to Ceph cluster. Please rebuild with: go build -tags librados")
}
