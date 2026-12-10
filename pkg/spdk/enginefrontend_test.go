package spdk

import (
	. "gopkg.in/check.v1"

	commonnet "github.com/longhorn/go-common-libs/net"

	"github.com/longhorn/longhorn-spdk-engine/pkg/types"
)

// TestNewEngineFrontend makes sure that newEngineFrontend keeps the IP family
// that the server gives.
func (s *TestSuite) TestNewEngineFrontend(c *C) {
	serverFamily := commonnet.IPFamilyIPv6
	updateCh := make(chan interface{}, 1)

	frontend := newEngineFrontend("frontend", "engine", "volume", types.FrontendEmpty, 1, 0, 0, serverFamily, updateCh, nil)

	c.Assert(frontend.ipFamily, Equals, serverFamily, Commentf("unexpected frontend family"))
}
