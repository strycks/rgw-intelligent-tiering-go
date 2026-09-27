module github.com/strycks/rgw-tiering-agent

go 1.24.0

require (
	github.com/ceph/go-ceph v0.38.0
	github.com/strycks/rgw-tiering-ingress v0.0.0
	github.com/strycks/rgw-tiering-transition v0.0.0
)

require golang.org/x/sys v0.40.0 // indirect

replace github.com/strycks/rgw-tiering-ingress => ../ingress/service

replace github.com/strycks/rgw-tiering-transition => ../transition/client
