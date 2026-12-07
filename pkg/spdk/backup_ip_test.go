package spdk

import (
	"errors"
	"testing"

	commonbitmap "github.com/longhorn/go-common-libs/bitmap"
	commonnet "github.com/longhorn/go-common-libs/net"
)

func TestNewBackupUsesConfiguredIPFamilyForPodAddress(t *testing.T) {
	errNoIPv6 := errors.New("no usable IPv6 address")

	tests := []struct {
		name     string
		podIP    string
		podIPErr error
		replica  *Replica
		wantIP   string
		wantErr  bool
	}{
		{
			name:   "without replica",
			podIP:  "2001:db8::1",
			wantIP: "2001:db8::1",
		},
		{
			name:  "with replica from different family",
			podIP: "2001:db8::1",
			replica: &Replica{
				ipFamily:  commonnet.IPFamilyIPv4,
				IP:        "192.0.2.1",
				PortStart: 2000,
			},
			wantIP: "2001:db8::1",
		},
		{
			name:     "pod IP selection error is returned",
			podIPErr: errNoIPv6,
			wantErr:  true,
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			// Stub the pod IP selector so that the result does not depend on
			// the network interfaces of the host, such as lhnet1.
			origBackupGetIPForPod := backupGetIPForPod
			t.Cleanup(func() {
				backupGetIPForPod = origBackupGetIPForPod
			})
			var gotFamilies []commonnet.IPFamily
			backupGetIPForPod = func(family commonnet.IPFamily) (string, error) {
				gotFamilies = append(gotFamilies, family)
				return test.podIP, test.podIPErr
			}

			portAllocator, err := commonbitmap.NewBitmap(1000, 1000)
			if err != nil {
				t.Fatal(err)
			}

			backup, err := NewBackup(nil, "backup", "volume", "snapshot", commonnet.IPFamilyIPv6,
				test.replica, portAllocator, nil)

			if len(gotFamilies) != 1 || gotFamilies[0] != commonnet.IPFamilyIPv6 {
				t.Fatalf("pod IP selector families = %v, want [%v]", gotFamilies, commonnet.IPFamilyIPv6)
			}

			if test.wantErr {
				if !errors.Is(err, test.podIPErr) {
					t.Fatalf("NewBackup() error = %v, want %v", err, test.podIPErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := portAllocator.ReleaseRange(backup.Port, backup.Port); err != nil {
					t.Errorf("failed to release backup port: %v", err)
				}
			})

			if backup.IP != test.wantIP {
				t.Fatalf("backup IP = %q, want %q", backup.IP, test.wantIP)
			}
		})
	}
}
