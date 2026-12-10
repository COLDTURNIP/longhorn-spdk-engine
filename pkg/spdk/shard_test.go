package spdk

import (
	. "gopkg.in/check.v1"

	commonnet "github.com/longhorn/go-common-libs/net"
)

// TestNewShard makes sure that newShard keeps the IP family that the server
// gives.
func (s *TestSuite) TestNewShard(c *C) {
	serverFamily := commonnet.IPFamilyIPv6
	updateCh := make(chan interface{}, 1)

	shard := newShard("volume", 0, "disk", "disk-uuid", 1, serverFamily, updateCh)

	c.Assert(shard.ipFamily, Equals, serverFamily, Commentf("unexpected shard family"))
}
