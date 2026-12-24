// SPDX-License-Identifier: AGPL-3.0-only

package dialer

import (
	"testing"
)

func TestReview28MultipleAddressOverridesUseFirstPerFamily(t *testing.T) {
	got := parseIp46FromList([]string{
		"198.51.100.7",
		"198.51.100.8",
		"2001:db8::7",
		"2001:db8::8",
	})
	if !got.Ip4.IsValid() || got.Ip4.String() != "198.51.100.7" {
		t.Fatalf("ipv4 override = %v, want first literal", got.Ip4)
	}
	if !got.Ip6.IsValid() || got.Ip6.String() != "2001:db8::7" {
		t.Fatalf("ipv6 override = %v, want first literal", got.Ip6)
	}
	// Invalid entries and missing families behave like the probe helper.
	got = parseIp46FromList([]string{"bad", "2001:db8::9", "2001:db8::10"})
	if got.Ip4.IsValid() || !got.Ip6.IsValid() || got.Ip6.String() != "2001:db8::9" {
		t.Fatalf("filtered override = %+v", got)
	}
}
