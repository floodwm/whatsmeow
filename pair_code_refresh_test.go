package whatsmeow

import (
	"testing"

	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/types/events"
)

func TestPairCodeRefresh(t *testing.T) {
	cli := &Client{}
	cli.phoneLinkingCache.Store(&phoneLinkingCache{pairingRef: "active"})
	var received []any
	cli.AddEventHandler(func(evt any) { received = append(received, evt) })
	notify := func(ref, manual string) error {
		node := waBinary.Node{
			Tag:     "link_code_companion_reg",
			Attrs:   waBinary.Attrs{"stage": "refresh_code"},
			Content: []waBinary.Node{{Tag: "link_code_pairing_ref", Content: []byte(ref)}},
		}
		if manual != "" {
			node.Attrs["force_manual_refresh"] = manual
		}
		return cli.handleCodePairNotification(t.Context(), &waBinary.Node{Content: []waBinary.Node{node}})
	}
	if err := notify("obsolete", "true"); err == nil || len(received) != 0 {
		t.Fatal("accepted refresh for stale pairing")
	}
	for _, manual := range []string{"", "true"} {
		if err := notify("active", manual); err != nil {
			t.Fatal(err)
		}
		if len(received) != 1 {
			t.Fatalf("got %d events", len(received))
		}
		if evt, ok := received[0].(*events.PairCodeRefresh); !ok || evt.ForceManualRefresh != (manual == "true") {
			t.Fatalf("unexpected refresh: %#v", received[0])
		}
		received = nil
	}
}
