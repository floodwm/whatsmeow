package whatsmeow

import (
	"bytes"
	"encoding/json"
	"sync"
	"time"

	"github.com/google/uuid"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"go.mau.fi/whatsmeow/util/gcmutil"
	"google.golang.org/protobuf/proto"
)

const (
	maxScheduledEntries = 256
	maxScheduledPayload = 256 << 10
	maxScheduledBytes   = 4 << 20
	scheduledGrace      = 24 * time.Hour
)

type scheduledID struct {
	chat types.JID
	rkid string
}
type scheduledEnvelope struct {
	info             types.MessageInfo
	due              time.Time
	key, iv, payload []byte
}
type scheduledPostCache struct {
	sync.Mutex
	entries map[scheduledID]*scheduledEnvelope
	size    int
}

func scheduledKeyID(id string) string {
	if len(id) == 0 || len(id) > 80 {
		return ""
	}
	if u, err := uuid.Parse(id); err == nil {
		return u.String()
	}
	return id
}

func (cli *Client) captureScheduledPost(node *waBinary.Node, evt *events.Message) {
	cr := evt.Message.GetConditionalRevealMessage()
	cancel := evt.Message.GetProtocolMessage().GetType() == waE2E.ProtocolMessage_MESSAGE_UNSCHEDULE
	if !evt.Info.IsFromMe || evt.Info.ID == "" || evt.Info.Chat.IsEmpty() || (!cancel && cr.GetConditionalRevealMessageType() != waE2E.ConditionalRevealMessage_SCHEDULED_MESSAGE) {
		return
	}
	meta := node.GetChildByTag("meta")
	if meta.Attrs["type"] != "scheduled_message" {
		if !cancel {
			cli.Log.Debugf("scheduled_post stage=ignored id=%s reason=no_schedule_meta", evt.Info.ID)
		}
		return
	}
	k := meta.GetChildByTag("key")
	id := scheduledID{evt.Info.Chat.ToNonAD(), scheduledKeyID(k.AttrGetter().OptionalString("rkid"))}
	if id.rkid == "" {
		cli.Log.Debugf("scheduled_post stage=ignored id=%s reason=no_rkid", evt.Info.ID)
		return
	}
	c := &cli.scheduledPosts
	if cancel {
		c.take(id, time.Time{})
		return
	}
	key, _ := k.Content.([]byte)
	due := meta.AttrGetter().UnixTime("st")
	ttl := time.Until(due.Add(scheduledGrace))
	if scheduledKeyID(cr.GetRevealKeyID()) != id.rkid || len(key) != 32 || len(cr.GetEncIV()) != 12 ||
		len(cr.GetEncPayload()) <= 16 || len(cr.GetEncPayload()) > maxScheduledPayload || ttl <= 0 || ttl > 32*24*time.Hour {
		cli.Log.Warnf("scheduled_post stage=ignored id=%s reason=invalid_envelope id_match=%t key_len=%d iv_len=%d payload_len=%d", evt.Info.ID, scheduledKeyID(cr.GetRevealKeyID()) == id.rkid, len(key), len(cr.GetEncIV()), len(cr.GetEncPayload()))
		return
	}
	c.Lock()
	defer c.Unlock()
	if old := c.entries[id]; old != nil {
		// A confirmation has no message ID or content hash to disambiguate
		// two different messages using the same reveal identifier.
		if old.payload != nil && (old.info.ID != evt.Info.ID || !old.due.Equal(due) || !bytes.Equal(old.payload, cr.GetEncPayload()) || !bytes.Equal(old.iv, cr.GetEncIV()) || !bytes.Equal(old.key, key)) {
			c.size -= len(old.payload)
			*old = scheduledEnvelope{}
			cli.Log.Warnf("scheduled_post stage=ignored id=%s reason=conflicting_envelope", evt.Info.ID)
		}
		return
	}
	if len(c.entries) >= maxScheduledEntries || c.size+len(cr.GetEncPayload()) > maxScheduledBytes {
		cli.Log.Warnf("Scheduled post cache full; publication cannot be reconstructed")
		return
	}
	if c.entries == nil {
		c.entries = make(map[scheduledID]*scheduledEnvelope)
	}
	p := &scheduledEnvelope{info: evt.Info, due: due, key: bytes.Clone(key), iv: bytes.Clone(cr.GetEncIV()), payload: bytes.Clone(cr.GetEncPayload())}
	c.entries[id] = p
	c.size += len(p.payload)
	cli.Log.Infof("scheduled_post stage=buffered id=%s", evt.Info.ID)
	// No polling and no per-profile goroutine when unused. Consumed entries
	// keep only a replay marker until expiry; release key and content immediately.
	time.AfterFunc(ttl, func() {
		c.Lock()
		if entry := c.entries[id]; entry != nil {
			c.size -= len(entry.payload)
			delete(c.entries, id)
		}
		c.Unlock()
	})
}

func (c *scheduledPostCache) take(id scheduledID, posted time.Time) (scheduledEnvelope, bool) {
	c.Lock()
	defer c.Unlock()
	p := c.entries[id]
	if p == nil || p.payload == nil || (!posted.IsZero() && posted.Before(p.due)) {
		return scheduledEnvelope{}, false
	}
	copy := *p
	c.size -= len(p.payload)
	*p = scheduledEnvelope{}
	return copy, true
}

func (cli *Client) finishScheduledPost(data []byte, posted time.Time) {
	var wire struct {
		Data struct {
			Post *struct {
				Chat   string          `json:"chat_jid"`
				RKID   string          `json:"rkid"`
				Status string          `json:"status"`
				Error  json.RawMessage `json:"error_code"`
			} `json:"xwa2_notify_scheduled_message_post"`
		} `json:"data"`
	}
	if posted.IsZero() || json.Unmarshal(data, &wire) != nil || wire.Data.Post == nil {
		return
	}
	post := wire.Data.Post
	chat, err := types.ParseJID(post.Chat)
	id := scheduledID{chat.ToNonAD(), scheduledKeyID(post.RKID)}
	if err != nil || chat.User == "" || id.rkid == "" {
		return
	}
	if post.Status != "SUCCESS" || string(post.Error) != "null" {
		if post.Status == "FAILED" || post.Status == "CANCELLED" {
			cli.scheduledPosts.take(id, time.Time{})
		}
		return
	}
	p, ok := cli.scheduledPosts.take(id, posted)
	if !ok {
		cli.Log.Debugf("scheduled_post stage=ignored reason=no_ready_envelope")
		return
	}
	plain, err := gcmutil.Decrypt(p.key, p.iv, p.payload, nil)
	if err != nil {
		cli.Log.Warnf("Scheduled post %s: invalid encrypted payload", p.info.ID)
		return
	}
	var body waE2E.Message
	if proto.Unmarshal(plain, &body) != nil {
		cli.Log.Warnf("Scheduled post %s: invalid message encoding", p.info.ID)
		return
	}
	p.info.Timestamp = posted
	evt := (&events.Message{Info: p.info, RawMessage: &body}).UnwrapRaw()
	m := evt.Message
	// Never turn service, empty or unknown payloads into a blank CRM event.
	if m.GetConversation() == "" && m.GetExtendedTextMessage().GetText() == "" && m.GetImageMessage() == nil && m.GetVideoMessage() == nil && m.GetAudioMessage() == nil && m.GetDocumentMessage() == nil && m.GetStickerMessage() == nil {
		cli.Log.Warnf("Scheduled post %s: unsupported content", p.info.ID)
		return
	}
	cli.Log.Infof("scheduled_post stage=dispatch id=%s", p.info.ID)
	cli.dispatchEvent(evt)
}
