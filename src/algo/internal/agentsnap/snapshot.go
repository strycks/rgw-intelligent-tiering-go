package agentsnap

import (
	_ "embed"
)

//go:embed SNAPSHOT.json
var SnapshotJSON []byte
