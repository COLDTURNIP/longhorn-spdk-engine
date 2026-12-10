package spdk

import (
	"context"

	. "gopkg.in/check.v1"

	commonnet "github.com/longhorn/go-common-libs/net"
	spdktypes "github.com/longhorn/go-spdk-helper/pkg/spdk/types"

	"github.com/longhorn/longhorn-spdk-engine/pkg/types"
)

func (s *TestSuite) TestValidatePersistedAddressFamily(c *C) {
	testCases := []struct {
		name       string
		configured commonnet.IPFamily
		address    string
		wantErr    bool
	}{
		{
			name:       "ipv4 target with port",
			configured: commonnet.IPFamilyIPv4,
			address:    "192.0.2.10:4420",
		},
		{
			name:       "ipv6 target with port",
			configured: commonnet.IPFamilyIPv6,
			address:    "[2001:db8::10]:4420",
		},
		{
			name:       "ipv4 rejects ipv6 target",
			configured: commonnet.IPFamilyIPv4,
			address:    "[2001:db8::10]:4420",
			wantErr:    true,
		},
		{
			name:       "ipv6 rejects ipv4 target",
			configured: commonnet.IPFamilyIPv6,
			address:    "192.0.2.10:4420",
			wantErr:    true,
		},
		{
			name:       "unspecified accepts either target",
			configured: commonnet.IPFamilyUnspecified,
			address:    "[2001:db8::10]:4420",
		},
	}

	for _, tc := range testCases {
		c.Logf("testing validatePersistedAddressFamily.%s", tc.name)
		err := validatePersistedAddressFamily(tc.address, tc.configured)
		if tc.wantErr {
			c.Assert(err, NotNil, Commentf("Test case '%s': expected error", tc.name))
		} else {
			c.Assert(err, IsNil, Commentf("Test case '%s': unexpected error", tc.name))
		}
	}
}

// TestAddUncachedLvolObjects makes sure that the verify loop gives the
// server's IP family to the replicas and shards that it creates from lvols
// with no cache record. The public NewReplica and NewShard constructors use
// the unspecified family, so this test fails if the loop calls them.
func (s *TestSuite) TestAddUncachedLvolObjects(c *C) {
	serverFamily := commonnet.IPFamilyIPv6
	const (
		lvsName     = "disk"
		lvsUUID     = "disk-uuid"
		replicaName = "volume-r-0123abcd"
		volumeName  = "volume"
		slotIndex   = uint32(0)
	)
	shardLvolName := GetShardLvolName(volumeName, slotIndex)
	shardName := GetShardName(volumeName, slotIndex)

	newLvolBdev := func(lvolName string) *spdktypes.BdevInfo {
		return &spdktypes.BdevInfo{
			BdevInfoBasic: spdktypes.BdevInfoBasic{
				Name:      lvolName + "-bdev-uuid",
				Aliases:   []string{spdktypes.GetLvolAlias(lvsName, lvolName)},
				BlockSize: 512,
				NumBlocks: 2048,
				UUID:      lvolName + "-bdev-uuid",
			},
			DriverSpecific: &spdktypes.BdevDriverSpecific{
				Lvol: &spdktypes.BdevDriverSpecificLvol{LvolStoreUUID: lvsUUID},
			},
		}
	}
	bdevLvolMap := map[string]*spdktypes.BdevInfo{
		replicaName:   newLvolBdev(replicaName),
		shardLvolName: newLvolBdev(shardLvolName),
	}
	lvsUUIDNameMap := map[string]string{lvsUUID: lvsName}

	server := &Server{
		ctx:      context.Background(),
		ipFamily: serverFamily,
		updateChs: map[types.InstanceType]chan interface{}{
			types.InstanceTypeReplica: make(chan interface{}, 1),
			types.InstanceTypeShard:   make(chan interface{}, 1),
		},
	}
	// spdkClient stays nil: replica and shard lvols must not cause SPDK calls.
	state := &verifyState{
		replicaMap:        map[string]*Replica{},
		replicaMapForSync: map[string]*Replica{},
		shardMap:          map[string]*Shard{},
		shardMapForSync:   map[string]*Shard{},
		backingImageMap:   map[string]*BackingImage{},
	}

	server.addUncachedLvolObjects(state, bdevLvolMap, lvsUUIDNameMap)

	replica := state.replicaMap[replicaName]
	c.Assert(replica, NotNil, Commentf("replica %q was not created; replicaMap = %v", replicaName, state.replicaMap))
	c.Assert(replica.ipFamily, Equals, serverFamily, Commentf("unexpected rebuilt replica family"))
	c.Assert(state.replicaMapForSync[replicaName] == replica, Equals, true,
		Commentf("replica %q is not in replicaMapForSync", replicaName))

	shard := state.shardMap[shardName]
	c.Assert(shard, NotNil, Commentf("shard %q was not created; shardMap = %v", shardName, state.shardMap))
	c.Assert(shard.ipFamily, Equals, serverFamily, Commentf("unexpected rebuilt shard family"))
	c.Assert(state.shardMapForSync[shardName] == shard, Equals, true,
		Commentf("shard %q is not in shardMapForSync", shardName))
}
