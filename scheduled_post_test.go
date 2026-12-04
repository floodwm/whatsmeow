package whatsmeow

import (
	"bytes"
	"context"
	"encoding/hex"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"go.mau.fi/whatsmeow/util/gcmutil"
	waLog "go.mau.fi/whatsmeow/util/log"
	"google.golang.org/protobuf/proto"
)

func TestScheduledPostOnlyOnServerSuccess(t *testing.T) {
	at := time.Now().Truncate(time.Second)
	chat := types.NewJID("123", types.HiddenUserServer)
	const id = "synthetic-key-id"
	// protoc-encoded WA conversation, encrypted independently with Node crypto.
	sealed, _ := hex.DecodeString("0bfb6334b225554f37062018d8676fe9e7831d5319081927d9b18e710ca891f1c9a0bd")
	for _, scenario := range []string{"success", "captionless image", "wrong chat", "not server", "foreign sender", "failed", "invalid tag", "mismatched id", "disabled", "wrong nonce", "cancelled", "early", "expired", "profile isolation", "non-null error", "wrong operation", "corrupt protobuf", "empty body", "size limit", "cache full", "conflicting envelope"} {
		t.Run(scenario, func(t *testing.T) {
			cli := &Client{Log: waLog.Noop, EnableScheduledPosts: scenario != "disabled"}
			info := types.MessageInfo{MessageSource: types.MessageSource{IsFromMe: scenario != "foreign sender", Chat: chat}, ID: "synthetic-msg", Timestamp: at.Add(-time.Hour)}
			payload := bytes.Clone(sealed)
			if scenario == "invalid tag" {
				payload[2] ^= 1
			}
			bodyID := id
			if scenario == "mismatched id" {
				bodyID = "other"
			}
			iv := bytes.Repeat([]byte{0x13}, 12)
			if scenario == "wrong nonce" {
				iv = iv[:6]
			}
			if scenario == "corrupt protobuf" || scenario == "empty body" {
				plain := []byte{0xff}
				if scenario == "empty body" {
					plain = []byte{0x0a, 0x00}
				}
				payload, _ = gcmutil.Encrypt(bytes.Repeat([]byte{0x42}, 32), iv, plain, nil)
			}
			if scenario == "size limit" {
				payload = make([]byte, maxScheduledPayload+1)
			}
			if scenario == "captionless image" {
				plain, err := proto.Marshal(&waE2E.Message{ImageMessage: &waE2E.ImageMessage{Mimetype: proto.String("image/jpeg")}})
				if err != nil {
					t.Fatal(err)
				}
				payload, err = gcmutil.Encrypt(bytes.Repeat([]byte{0x42}, 32), iv, plain, nil)
				if err != nil {
					t.Fatal(err)
				}
			}
			if scenario == "cache full" {
				cli.scheduledPosts.size = maxScheduledBytes
			}
			msg := &waE2E.Message{DeviceSentMessage: &waE2E.DeviceSentMessage{Message: &waE2E.Message{ConditionalRevealMessage: &waE2E.ConditionalRevealMessage{ConditionalRevealMessageType: waE2E.ConditionalRevealMessage_SCHEDULED_MESSAGE.Enum(), RevealKeyID: proto.String(bodyID), EncIV: iv, EncPayload: payload}}}}
			due := at
			if scenario == "expired" {
				due = at.Add(-48 * time.Hour)
			}
			stanza := waBinary.Node{Content: []waBinary.Node{{Tag: "meta", Attrs: waBinary.Attrs{"type": "scheduled_message", "st": fmt.Sprint(due.Unix())}, Content: []waBinary.Node{{Tag: "key", Attrs: waBinary.Attrs{"rkid": id}, Content: bytes.Repeat([]byte{0x42}, 32)}}}}}
			if strings.Contains(stanza.String(), strings.Repeat("B", 32)) || !strings.Contains(stanza.String(), "[redacted]") {
				t.Fatal("scheduled key not redacted")
			}
			received := make(chan *events.Message, 20)
			cli.AddEventHandler(func(e any) {
				if m, ok := e.(*events.Message); ok && m.Message.GetConditionalRevealMessage() == nil {
					received <- m
				}
			})
			if cli.handleDecryptedMessage(context.Background(), &info, msg, 0, &stanza) {
				t.Fatal("failed to handle envelope")
			}
			if len(received) != 0 {
				t.Fatal("published at scheduling")
			}
			if scenario == "conflicting envelope" {
				cr := msg.GetDeviceSentMessage().GetMessage().GetConditionalRevealMessage()
				cr.EncPayload[2] ^= 1
				cli.captureScheduledPost(&stanza, (&events.Message{Info: info, RawMessage: msg}).UnwrapRaw())
			}
			if scenario == "cancelled" {
				cancel := &waE2E.Message{ProtocolMessage: &waE2E.ProtocolMessage{Type: waE2E.ProtocolMessage_MESSAGE_UNSCHEDULE.Enum()}}
				cli.captureScheduledPost(&stanza, (&events.Message{Info: info, RawMessage: cancel}).UnwrapRaw())
			}
			server := types.ServerJID
			jid := chat.String()
			status := "SUCCESS"
			if scenario == "not server" {
				server = chat
			}
			if scenario == "wrong chat" {
				jid = "124@lid"
			}
			if scenario == "failed" {
				status = "FAILED"
			}
			ts := at
			if scenario == "early" {
				ts = at.Add(-time.Minute)
			}
			notice := waBinary.Node{Tag: "notification", Attrs: waBinary.Attrs{"from": server, "type": "mex", "t": fmt.Sprint(ts.Unix())}, Content: []waBinary.Node{{Tag: "update", Attrs: waBinary.Attrs{"op_name": "NotificationScheduledMessagePost"}, Content: []byte(fmt.Sprintf(`{"data":{"xwa2_notify_scheduled_message_post":{"chat_jid":%q,"rkid":%q,"status":%q,"error_code":null}}}`, jid, id, status))}}}
			if scenario == "non-null error" {
				child := notice.GetChildren()
				child[0].Content = bytes.Replace(child[0].Content.([]byte), []byte("null"), []byte("42"), 1)
			}
			if scenario == "wrong operation" {
				notice.GetChildren()[0].Attrs["op_name"] = "AnotherOp"
			}
			target := cli
			if scenario == "profile isolation" {
				target = &Client{Log: waLog.Noop, EnableScheduledPosts: true}
				target.AddEventHandler(func(e any) { received <- e.(*events.Message) })
			}
			var wg sync.WaitGroup
			for i := 0; i < 8; i++ {
				wg.Go(func() { target.handleMexNotification(context.Background(), &notice) })
			}
			wg.Wait()
			if scenario != "success" && scenario != "captionless image" {
				if len(received) != 0 {
					t.Fatal("unexpected message")
				}
				return
			}
			if len(received) != 1 {
				t.Fatalf("messages=%d", len(received))
			}
			got := <-received
			if (scenario == "success" && got.Message.GetConversation() != "scheduled-fixture") || (scenario == "captionless image" && got.Message.GetImageMessage().GetMimetype() != "image/jpeg") || got.Info.ID != info.ID || got.Info.Chat != chat || !got.Info.IsFromMe || !got.Info.Timestamp.Equal(at) {
				t.Fatal("wrong content or identity")
			}
		})
	}
}
