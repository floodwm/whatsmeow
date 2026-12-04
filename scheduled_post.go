package whatsmeow

import (
	"bytes"
	"encoding/json"
	"sync"
	"time"

	"github.com/elliotchance/orderedmap/v3"
	"github.com/google/uuid"
	waBinary "go.mau.fi/whatsmeow/binary"
	"go.mau.fi/whatsmeow/proto/waE2E"
	"go.mau.fi/whatsmeow/types"
	"go.mau.fi/whatsmeow/types/events"
	"go.mau.fi/whatsmeow/util/gcmutil"
	"google.golang.org/protobuf/proto"
)

const (
	maxScheduledEntries    = 256
	maxScheduledReplayIDs  = 1024
	scheduledReorderWindow = 10 * time.Minute
	maxScheduledPayload    = 256 << 10
	maxScheduledBytes      = 4 << 20
	scheduledGrace         = 24 * time.Hour
)

type scheduledID struct {
	chat types.JID
	rkid string
}
type scheduledEnvelope struct {
	info             types.MessageInfo
	due              time.Time
	key, iv, payload []byte
	timer            *time.Timer
}
type scheduledPostCache struct {
	sync.Mutex
	entries   map[scheduledID]*scheduledEnvelope
	completed *orderedmap.OrderedMap[scheduledID, time.Time]
	early     *orderedmap.OrderedMap[scheduledID, scheduledNotice]
	size      int
}

type scheduledNotice struct {
	posted  time.Time // zero for cancellation or failure
	expires time.Time // based on local receipt time, not the server's clock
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
	p := scheduledEnvelope{info: evt.Info, due: due, key: key, iv: cr.GetEncIV(), payload: cr.GetEncPayload()}
	if posted := cli.bufferScheduledPost(id, &p, ttl); !posted.IsZero() {
		cli.dispatchScheduledPost(p, posted)
	}
}

func (cli *Client) bufferScheduledPost(id scheduledID, p *scheduledEnvelope, ttl time.Duration) time.Time {
	c := &cli.scheduledPosts
	c.Lock()
	defer c.Unlock()
	if c.alreadyCompletedLocked(id) {
		return time.Time{}
	}
	if old := c.entries[id]; old != nil {
		// A confirmation has no message ID or content hash to disambiguate
		// two different messages using the same reveal identifier.
		if old.info.ID != p.info.ID || !old.due.Equal(p.due) || !bytes.Equal(old.payload, p.payload) || !bytes.Equal(old.iv, p.iv) || !bytes.Equal(old.key, p.key) {
			c.completeLocked(id, old)
			cli.Log.Warnf("scheduled_post stage=ignored id=%s reason=conflicting_envelope", p.info.ID)
		}
		return time.Time{}
	}
	if c.early != nil {
		if notice, ok := c.early.Get(id); ok {
			c.early.Delete(id)
			if time.Now().Before(notice.expires) && (notice.posted.IsZero() || !notice.posted.Before(p.due)) {
				c.rememberCompletedLocked(id, p.due)
				return notice.posted
			}
		}
	}
	if len(c.entries) >= maxScheduledEntries || c.size+len(p.payload) > maxScheduledBytes {
		cli.Log.Warnf("Scheduled post cache full; publication cannot be reconstructed")
		return time.Time{}
	}
	if c.entries == nil {
		c.entries = make(map[scheduledID]*scheduledEnvelope)
	}
	p.key, p.iv, p.payload = bytes.Clone(p.key), bytes.Clone(p.iv), bytes.Clone(p.payload)
	c.entries[id] = p
	c.size += len(p.payload)
	cli.Log.Infof("scheduled_post stage=buffered id=%s", p.info.ID)
	p.timer = time.AfterFunc(ttl, func() {
		c.Lock()
		if c.entries[id] == p {
			c.size -= len(p.payload)
			delete(c.entries, id)
		}
		c.Unlock()
	})
	return time.Time{}
}

func (c *scheduledPostCache) alreadyCompletedLocked(id scheduledID) bool {
	if c.completed != nil {
		expires, ok := c.completed.Get(id)
		if ok && time.Now().Before(expires) {
			return true
		}
		if ok {
			c.completed.Delete(id)
		}
	}
	return false
}

// Pending envelopes and recent replay markers have independent budgets.
func (c *scheduledPostCache) completeLocked(id scheduledID, p *scheduledEnvelope) {
	p.timer.Stop()
	delete(c.entries, id)
	c.size -= len(p.payload)
	c.rememberCompletedLocked(id, p.due)
}

func (c *scheduledPostCache) rememberCompletedLocked(id scheduledID, due time.Time) {
	if c.completed == nil {
		c.completed = orderedmap.NewOrderedMap[scheduledID, time.Time]()
	}
	if c.completed.Len() >= maxScheduledReplayIDs {
		c.completed.Delete(c.completed.Front().Key)
	}
	c.completed.Set(id, due.Add(scheduledGrace))
}

func (c *scheduledPostCache) take(id scheduledID, posted time.Time) (scheduledEnvelope, bool) {
	c.Lock()
	defer c.Unlock()
	p := c.entries[id]
	if p == nil {
		if !c.alreadyCompletedLocked(id) {
			c.rememberNoticeLocked(id, posted)
		}
		return scheduledEnvelope{}, false
	}
	if !posted.IsZero() && posted.Before(p.due) {
		return scheduledEnvelope{}, false
	}
	c.completeLocked(id, p)
	return *p, true
}

func (c *scheduledPostCache) rememberNoticeLocked(id scheduledID, posted time.Time) {
	now := time.Now()
	if c.early == nil {
		c.early = orderedmap.NewOrderedMap[scheduledID, scheduledNotice]()
	}
	if old, ok := c.early.Get(id); ok {
		if now.Before(old.expires) {
			// A repeated notice doesn't extend the window; cancellation wins.
			if !old.posted.IsZero() && (posted.IsZero() || posted.After(old.posted)) {
				old.posted = posted
				c.early.Set(id, old)
			}
			return
		}
		c.early.Delete(id)
	}
	if c.early.Len() >= maxScheduledEntries {
		c.early.Delete(c.early.Front().Key)
	}
	c.early.Set(id, scheduledNotice{posted: posted, expires: now.Add(scheduledReorderWindow)})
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
		return
	}
	cli.dispatchScheduledPost(p, posted)
}

func (cli *Client) dispatchScheduledPost(p scheduledEnvelope, posted time.Time) {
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
