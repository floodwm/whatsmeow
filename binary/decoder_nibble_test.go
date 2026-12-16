package binary

import (
	"testing"

	"go.mau.fi/whatsmeow/binary/token"
)

func TestPackedColon(t *testing.T) {
	for _, tc := range []struct {
		tag    int
		packed byte
		want   string
	}{
		{token.Nibble8, 0xc1, ":1"},
		{token.Nibble8, 0x1c, "1:"},
		{token.Nibble8, 0x09, "09"},
		{token.Nibble8, 0xab, "-."},
		{token.Hex8, 0xcc, "CC"},
	} {
		got, err := newDecoder([]byte{1, tc.packed}).readPacked8(tc.tag)
		if err != nil || got != tc.want {
			t.Errorf("%x: got %q, %v; want %q", tc.packed, got, err, tc.want)
		}
	}
	for _, invalid := range []byte{0xd1, 0x1e} {
		if _, err := newDecoder([]byte{1, invalid}).readPacked8(token.Nibble8); err == nil {
			t.Errorf("accepted invalid nibble in %x", invalid)
		}
	}
}
