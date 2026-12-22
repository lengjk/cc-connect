package dingtalk

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"mime/multipart"
	"net/http"
	"os/exec"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode"

	"github.com/chenhg5/cc-connect/core"

	"github.com/open-dingtalk/dingtalk-stream-sdk-go/chatbot"
	dingtalkClient "github.com/open-dingtalk/dingtalk-stream-sdk-go/client"
	"github.com/open-dingtalk/dingtalk-stream-sdk-go/payload"
	"github.com/open-dingtalk/dingtalk-stream-sdk-go/utils"
)

func init() {
	core.RegisterPlatform("dingtalk", New)
}

type replyContext struct {
	sessionWebhook            string
	sessionWebhookExpiredTime int64
	conversationId            string
	senderStaffId             string
	senderNick                string // sender display name, used to strip the injected "@<nick>" reply prefix
	messageID                 string
	isGroup                   bool
	proactive                 bool // true when constructed by ReconstructReplyCtx (no sessionWebhook)
}

// richTextContent mirrors the full structure of the DingTalk "text" JSON field,
// which the Go SDK's BotCallbackDataTextModel (Content string) silently drops.
// When a user quotes/replies to a message, DingTalk sends isReplyMsg + repliedMsg.
type richTextContent struct {
	Content    string          `json:"content"`
	IsReplyMsg bool            `json:"isReplyMsg"`
	RepliedMsg *repliedMessage `json:"repliedMsg"`

	// OriginalMsgID is the top-level sibling field DingTalk uses to name the
	// quoted message. It is present even when repliedMsg is omitted entirely
	// (video quotes), so it is the reliable source for the quoted message ID.
	// Filled from the callback envelope, hence json:"-".
	OriginalMsgID string `json:"-"`
}

type repliedMessage struct {
	MsgID     string          `json:"msgId"`
	SenderID  string          `json:"senderId"`
	MsgType   string          `json:"msgType"`
	CreatedAt int64           `json:"createdAt"`
	Content   json.RawMessage `json:"content"`
}

type repliedTextContent struct {
	Text string `json:"text"`
}

// 引用原文按类型限额：普通文本短，卡片（往往是小佳自己的长答复）稍长。
// 旧值 4000 会把判定和正文挤出注意力，这里收紧到 800/1200。
const (
	maxQuotedMessageRunes = 1200
	maxQuotedTextRunes    = 800
	maxQuotedCardRunes    = 1200
	maxQuotedAudioRunes   = 800
)

const (
	defaultReactionEmoji        = "💭思考中"
	defaultAppendedEmoji        = "✍️收到补充"
	customTextEmotionID         = "2659900"
	customTextEmotionBackground = "im_bg_1"
	cardTitleMaxRunes           = 20
	cardTitleFallback           = "reply"
)

type downloadResponse struct {
	DownloadUrl string `json:"downloadUrl"`
}

type Platform struct {
	clientID              string
	clientSecret          string
	robotCode             string
	agentID               int64 // Agent ID for work notifications API (numeric)
	allowFrom             string
	shareSessionInChannel bool
	streamClient          *dingtalkClient.StreamClient
	streamCtxCancel       context.CancelFunc
	handler               core.MessageHandler
	dedup                 core.MessageDedup
	httpClient            *http.Client
	tokenMu               sync.Mutex
	accessToken           string
	tokenExpiry           time.Time
	reactionEmoji         string
	doneEmoji             string
	// appendedEmoji marks a message appended to a running turn. Empty disables it.
	appendedEmoji string
	// AI Card configuration
	cardTemplateID  string
	cardTemplateKey string
	cardThrottleMs  int
	// cardFinalPreviewMessage sends a normal Markdown message after an AI Card
	// turn so DingTalk refreshes the conversation-list preview.
	cardFinalPreviewMessage bool
	// rawCallbackLog dumps the raw DingTalk callback JSON at info level. Off by
	// default: it contains full message bodies. Enable with the platform option
	// `raw_callback_log = true` when investigating callback shapes (e.g. why a
	// quoted video arrives without repliedMsg).
	rawCallbackLog bool
	degradeUntil   time.Time
	degradeMu      sync.Mutex

	// atGroups enables clickable group @-mentions. When true, group replies are
	// delivered as text messages (DingTalk only highlights @ in text msgtype,
	// never in markdown/AI cards) carrying the asker's userId both inline and in
	// at.atUserIds. Default false keeps the existing markdown/card behaviour.
	atGroups bool
}

func New(opts map[string]any) (core.Platform, error) {
	clientID, _ := opts["client_id"].(string)
	clientSecret, _ := opts["client_secret"].(string)
	robotCode, _ := opts["robot_code"].(string)
	allowFrom, _ := opts["allow_from"].(string)
	core.CheckAllowFrom("dingtalk", allowFrom)
	shareSessionInChannel, _ := opts["share_session_in_channel"].(bool)
	if clientID == "" || clientSecret == "" {
		return nil, fmt.Errorf("dingtalk: client_id and client_secret are required")
	}
	if robotCode == "" {
		robotCode = clientID // fallback to client_id if robot_code not specified
	}
	// Validate robot_code format (should not be empty after fallback)
	if robotCode == "" {
		return nil, fmt.Errorf("dingtalk: robot_code is required (or client_id)")
	}

	reactionEmoji, _ := opts["reaction_emoji"].(string)
	reactionEmoji = strings.TrimSpace(reactionEmoji)
	if reactionEmoji == "" {
		reactionEmoji = defaultReactionEmoji
	}
	if strings.EqualFold(reactionEmoji, "none") {
		reactionEmoji = ""
	}
	doneEmoji, _ := opts["done_emoji"].(string)
	doneEmoji = strings.TrimSpace(doneEmoji)
	if strings.EqualFold(doneEmoji, "none") {
		doneEmoji = ""
	}
	appendedEmoji, _ := opts["appended_emoji"].(string)
	appendedEmoji = strings.TrimSpace(appendedEmoji)
	if appendedEmoji == "" {
		appendedEmoji = defaultAppendedEmoji
	}
	if strings.EqualFold(appendedEmoji, "none") {
		appendedEmoji = ""
	}

	// agent_id is required for work notifications API (numeric type)
	// Try to read as int64 first, then float64 (JSON numbers), fallback to 0
	var agentID int64
	if v, ok := opts["agent_id"].(int64); ok {
		agentID = v
	} else if v, ok := opts["agent_id"].(float64); ok {
		agentID = int64(v)
	} else if v, ok := opts["agent_id"].(int); ok {
		agentID = int64(v)
	}
	// agent_id can be 0 for testing, but will fail in production

	// AI Card configuration
	cardTemplateID, _ := opts["card_template_id"].(string)
	cardTemplateKey, _ := opts["card_template_key"].(string)
	if cardTemplateKey == "" {
		cardTemplateKey = "content"
		if cardTemplateID == aiTemplateID {
			cardTemplateKey = "msgContent"
		}
	}
	cardThrottleMs := 300
	if v, ok := opts["card_throttle_ms"].(float64); ok && v > 0 {
		cardThrottleMs = int(v)
	} else if v, ok := opts["card_throttle_ms"].(int64); ok && v > 0 {
		cardThrottleMs = int(v)
	} else if v, ok := opts["card_throttle_ms"].(int); ok && v > 0 {
		cardThrottleMs = v
	}
	cardFinalPreviewMessage, _ := opts["card_final_preview_message"].(bool)
	rawCallbackLog, _ := opts["raw_callback_log"].(bool)

	// Group clickable @-mention (default off = unchanged behaviour).
	atGroups, _ := opts["at_mention_groups"].(bool)

	return &Platform{
		clientID:                clientID,
		clientSecret:            clientSecret,
		robotCode:               robotCode,
		agentID:                 agentID,
		allowFrom:               allowFrom,
		shareSessionInChannel:   shareSessionInChannel,
		httpClient:              &http.Client{Timeout: 30 * time.Second},
		reactionEmoji:           reactionEmoji,
		doneEmoji:               doneEmoji,
		appendedEmoji:           appendedEmoji,
		cardTemplateID:          cardTemplateID,
		cardTemplateKey:         cardTemplateKey,
		cardThrottleMs:          cardThrottleMs,
		cardFinalPreviewMessage: cardFinalPreviewMessage,
		atGroups:                atGroups,
		rawCallbackLog:          rawCallbackLog,
	}, nil
}

func (p *Platform) Name() string { return "dingtalk" }

func (p *Platform) Start(handler core.MessageHandler) error {
	p.handler = handler

	p.streamClient = dingtalkClient.NewStreamClient(
		dingtalkClient.WithAppCredential(dingtalkClient.NewAppCredentialConfig(p.clientID, p.clientSecret)),
	)

	// Register a raw frame handler instead of RegisterChatBotCallbackRouter so we
	// can access the original JSON (df.Data). The SDK's BotCallbackDataModel drops
	// fields like text.isReplyMsg and text.repliedMsg during deserialization.
	p.streamClient.RegisterRouter(utils.SubscriptionTypeKCallback, payload.BotMessageCallbackTopic,
		func(ctx context.Context, df *payload.DataFrame) (*payload.DataFrameResponse, error) {
			p.onRawMessage(df.Data)
			return payload.NewSuccessDataFrameResponse(), nil
		})

	ctx, cancel := context.WithCancel(context.Background())
	p.streamCtxCancel = cancel

	// Run the stream in a restart loop. The SDK's processLoop() runs in a background
	// goroutine and handles keepalive pings internally. If the goroutine exits
	// (e.g. server closes idle connection), Start() returns and we attempt to reconnect.
	// This ensures the bot stays connected even after long periods of silence.
	go func() {
		defer slog.Info("dingtalk: stream runner exited")
		for {
			select {
			case <-ctx.Done():
				return
			default:
			}

			func() {
				defer func() {
					if r := recover(); r != nil {
						slog.Error("dingtalk: stream panic recovered, will reconnect",
							"panic", r)
					}
				}()
				if err := p.streamClient.Start(ctx); err != nil {
					slog.Warn("dingtalk: stream disconnected, reconnecting", "error", err)
				}
			}()

			// Brief pause before reconnecting to avoid tight loop on persistent failures.
			select {
			case <-ctx.Done():
				return
			case <-time.After(3 * time.Second):
			}
		}
	}()

	slog.Info("dingtalk: stream connected", "client_id", p.clientID)
	return nil
}

// onRawMessage is the entry point for incoming messages. It receives the raw
// JSON from the DingTalk Stream SDK (df.Data) and parses it into the SDK's
// BotCallbackDataModel plus our own richTextContent to recover fields that
// the SDK's typed model silently drops (isReplyMsg, repliedMsg).
func (p *Platform) onRawMessage(rawJSON string) {
	if p.rawCallbackLog {
		slog.Info("dingtalk: raw callback", "raw", rawJSON)
	}
	var data chatbot.BotCallbackDataModel
	if err := json.Unmarshal([]byte(rawJSON), &data); err != nil {
		slog.Error("dingtalk: failed to parse callback data", "error", err)
		return
	}

	// Parse the full "text" object from raw JSON to recover isReplyMsg/repliedMsg.
	// The SDK's BotCallbackDataTextModel only has Content string, losing these fields.
	var envelope struct {
		Text          richTextContent `json:"text"`
		RobotCode     string          `json:"robotCode"`
		OriginalMsgID string          `json:"originalMsgId"`
	}
	if err := json.Unmarshal([]byte(rawJSON), &envelope); err != nil {
		slog.Warn("dingtalk: failed to parse rich text content", "error", err)
	}
	// originalMsgId sits next to "text", not inside it, but it is the same
	// information the quote line needs, so fold it into the text model.
	envelope.Text.OriginalMsgID = envelope.OriginalMsgID
	p.onMessage(&data, &envelope.Text, envelope.RobotCode)
}

func (p *Platform) onMessage(data *chatbot.BotCallbackDataModel, richText *richTextContent, callbackRobotCode string) {
	slog.Debug("dingtalk: message received", "user", data.SenderNick, "msgtype", data.Msgtype)
	if len(data.AtUsers) > 0 {
		slog.Debug("dingtalk: atUsers", "line", atUsersLine(data))
	}

	if p.dedup.IsDuplicate(data.MsgId) {
		slog.Debug("dingtalk: duplicate message ignored", "msg_id", data.MsgId)
		return
	}

	if data.CreateAt > 0 {
		msgTime := time.Unix(data.CreateAt/1000, (data.CreateAt%1000)*int64(time.Millisecond))
		if core.IsOldMessage(msgTime) {
			slog.Debug("dingtalk: ignoring old message after restart", "create_at", data.CreateAt)
			return
		}
	}

	if !core.AllowList(p.allowFrom, data.SenderStaffId) {
		slog.Debug("dingtalk: message from unauthorized user", "user", data.SenderStaffId)
		p.replyUnauthorized(data)
		return
	}

	convType := "d" // direct (1:1)
	if data.ConversationType == "2" {
		convType = "g" // group
	}

	var sessionKey string
	if p.shareSessionInChannel {
		sessionKey = fmt.Sprintf("dingtalk:%s:%s", convType, data.ConversationId)
	} else {
		sessionKey = fmt.Sprintf("dingtalk:%s:%s:%s", convType, data.ConversationId, data.SenderStaffId)
	}

	// Handle audio messages
	if data.Msgtype == "audio" {
		p.handleAudioMessage(data, sessionKey)
		return
	}

	// Handle richText messages, including images embedded alongside text.
	if data.Msgtype == "richText" {
		text, pictureDownloads := extractRichText(data.Content)
		images := make([]core.ImageAttachment, 0, len(pictureDownloads))
		bodyImageResults := make([]bool, 0, len(pictureDownloads))
		for _, picture := range pictureDownloads {
			img, err := p.downloadImage(picture.DownloadCode, callbackRobotCode)
			if err != nil && picture.FallbackCode != "" {
				slog.Warn("dingtalk: retrying richText image with legacy download code", "error", err, "msg_id", data.MsgId)
				img, err = p.downloadImage(picture.FallbackCode, callbackRobotCode)
			}
			if err != nil {
				slog.Error("dingtalk: failed to download richText image", "error", err, "msg_id", data.MsgId)
				bodyImageResults = append(bodyImageResults, false)
				continue
			}
			images = append(images, img)
			bodyImageResults = append(bodyImageResults, true)
		}
		if text == "" && len(images) == 0 && !isQuotedReply(richText) {
			slog.Debug("dingtalk: richText message with no extractable content", "msg_id", data.MsgId)
			return
		}
		// Recover quote/reply info for richText messages (same as text path below).
		// The SDK's BotCallbackDataTextModel only has Content; we parse the raw
		// "text" object via richTextContent to recover isReplyMsg / repliedMsg.
		bodyOccurrences := attachmentOccurrences{}
		if len(bodyImageResults) > 0 {
			bodyOccurrences["图"] = bodyImageResults
		}
		if isQuotedReply(richText) {
			slog.Debug("dingtalk: reply message detected in richText", "msgType", quotedMsgType(richText))
		}
		quoted := p.buildQuotedReply(richText, text, callbackRobotCode, data.ChatbotUserId, bodyOccurrences)
		// Quoted attachments come first: the quote line precedes the body, so
		// the attachment order must match the left-to-right placeholder order.
		allImages := make([]core.ImageAttachment, 0, len(quoted.Images)+len(images))
		allImages = append(allImages, quoted.Images...)
		allImages = append(allImages, images...)

		content := numberPlaceholders(quoted.Text)
		if content == "" && len(allImages) == 0 && len(quoted.Files) == 0 && quoted.Audio == nil && quoted.Location == nil {
			slog.Debug("dingtalk: richText message with no extractable content", "msg_id", data.MsgId)
			return
		}

		msg := &core.Message{
			SessionKey: sessionKey,
			Platform:   "dingtalk",
			UserID:     data.SenderStaffId,
			UserName:   data.SenderNick,
			ChatName:   data.ConversationTitle,
			Content:    content,
			MessageID:  data.MsgId,
			ChannelKey: data.ConversationId,
			ReplyCtx: replyContext{
				sessionWebhook:            data.SessionWebhook,
				sessionWebhookExpiredTime: data.SessionWebhookExpiredTime,
				conversationId:            data.ConversationId,
				senderStaffId:             data.SenderStaffId,
				senderNick:                data.SenderNick,
				messageID:                 data.MsgId,
				isGroup:                   data.ConversationType == "2",
			},
			Images:   allImages,
			Files:    quoted.Files,
			Audio:    quoted.Audio,
			Location: quoted.Location,
		}
		p.deliver(msg, data)
		return
	}

	// Handle image messages
	// DingTalk delivers image messages as either "image" or "picture" depending
	// on the client and robot type. Both carry the same downloadCode field.
	if data.Msgtype == "image" || data.Msgtype == "picture" {
		p.handleImageMessage(data, sessionKey)
		return
	}

	// Handle file messages (PDF, txt, docx, …). Same downloadCode mechanism as
	// images, but the payload also carries fileName / fileSize that we surface
	// to the agent via core.FileAttachment.FileName.
	if data.Msgtype == "file" {
		p.handleFileMessage(data, sessionKey)
		return
	}

	// Extract message content, recovering quoted/reply info from richText.
	messageContent := data.Text.Content
	if isQuotedReply(richText) {
		slog.Debug("dingtalk: reply message detected", "msgType", quotedMsgType(richText))
	}
	quoted := p.buildQuotedReply(richText, messageContent, callbackRobotCode, data.ChatbotUserId, nil)

	// Handle text messages (default)
	msg := &core.Message{
		SessionKey: sessionKey,
		Platform:   "dingtalk",
		UserID:     data.SenderStaffId,
		UserName:   data.SenderNick,
		ChatName:   data.ConversationTitle,
		Content:    numberPlaceholders(quoted.Text),
		MessageID:  data.MsgId,
		ChannelKey: data.ConversationId,
		ReplyCtx: replyContext{
			sessionWebhook:            data.SessionWebhook,
			sessionWebhookExpiredTime: data.SessionWebhookExpiredTime,
			conversationId:            data.ConversationId,
			senderStaffId:             data.SenderStaffId,
			senderNick:                data.SenderNick,
			messageID:                 data.MsgId,
			isGroup:                   data.ConversationType == "2",
		},
		Images:   quoted.Images,
		Files:    quoted.Files,
		Audio:    quoted.Audio,
		Location: quoted.Location,
	}

	p.deliver(msg, data)
}

func (p *Platform) replyUnauthorized(data *chatbot.BotCallbackDataModel) {
	if data == nil || data.SessionWebhook == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	err := p.Reply(ctx, replyContext{
		sessionWebhook:            data.SessionWebhook,
		sessionWebhookExpiredTime: data.SessionWebhookExpiredTime,
		conversationId:            data.ConversationId,
		senderStaffId:             data.SenderStaffId,
		senderNick:                data.SenderNick,
		isGroup:                   data.ConversationType == "2",
	}, core.UnauthorizedAccessMessage)
	if err != nil {
		slog.Warn("dingtalk: unauthorized reply failed", "error", err)
	}
}

type richTextImageDownload struct {
	DownloadCode string
	FallbackCode string
}

// extractRichText extracts plain text and embedded image download codes from a
// DingTalk richText content payload. Each image's position is preserved in the
// returned text as an unnumbered "[图]" placeholder. New callbacks use
// downloadCode with the v1.0 API; pictureDownloadCode is retained as a legacy
// fallback.
// The expected structure is: {"richText": [{"text": "..."}, {"text": "...", "attrs": {...}}, ...]}
// atUserIDs returns the deduplicated mention IDs from the callback, in order.
// DingTalk strips @ from text.content into atUsers, which carries only IDs.
func atUserIDs(data *chatbot.BotCallbackDataModel) []string {
	if data == nil || len(data.AtUsers) == 0 {
		return nil
	}
	seen := make(map[string]bool, len(data.AtUsers))
	ids := make([]string, 0, len(data.AtUsers))
	for _, u := range data.AtUsers {
		id := strings.TrimSpace(u.StaffId)
		if id == "" {
			id = strings.TrimSpace(u.DingtalkId)
		}
		if id != "" && !seen[id] {
			seen[id] = true
			ids = append(ids, id)
		}
	}
	return ids
}

// atUsersLine renders the mentions from the callback for logging.
func atUsersLine(data *chatbot.BotCallbackDataModel) string {
	ids := atUserIDs(data)
	if len(ids) == 0 {
		return ""
	}
	return "[@: " + strings.Join(ids, ",") + "]"
}

// mentionIDs is atUserIDs with the bot's own ID rendered as "bot", so the
// mention order stays aligned and the hook can exclude itself by token.
func mentionIDs(data *chatbot.BotCallbackDataModel) []string {
	ids := atUserIDs(data)
	if len(ids) == 0 {
		return nil
	}
	bot := strings.TrimSpace(data.ChatbotUserId)
	out := make([]string, len(ids))
	for i, id := range ids {
		if bot != "" && id == bot {
			out[i] = "bot"
		} else {
			out[i] = id
		}
	}
	return out
}

// deliver re-inserts the mention markers where DingTalk stripped the @ tokens
// out of the body, then hands the message to the engine.
func (p *Platform) deliver(msg *core.Message, data *chatbot.BotCallbackDataModel) {
	// Built-in commands must start with "/" after the engine trims the blank
	// DingTalk leaves behind, so leave them untouched instead of filling the
	// mention back in.
	if ids := mentionIDs(data); len(ids) > 0 && !core.IsBuiltinCommand(msg.Content) {
		msg.Content = insertMentions(msg.Content, ids)
		// 没被槽位消费掉的前导空格（钉钉剥 @ 留下的）清掉。
		msg.Content = strings.TrimLeft(msg.Content, " \t　")
	}
	p.handler(p, msg)
}

// mentionSlot is a byte range in the message body holding the blank that
// DingTalk left where an @mention used to be.
type mentionSlot struct{ start, end int }

// isMentionSpace reports whether r can be part of the blank left behind when
// DingTalk strips an @mention out of text.content.
func isMentionSpace(r rune) bool { return r == ' ' || r == '\t' || r == '　' }

// mentionSlots locates the blanks left by stripped @mentions. A blank run at
// the start or end of the body is always a candidate; an internal run only
// counts when it is at least two runes wide, because a single internal space
// is indistinguishable from ordinary text spacing.
func mentionSlots(s string) []mentionSlot {
	var slots []mentionSlot
	runStart, runRunes := -1, 0
	flush := func(end int) {
		if runStart >= 0 && (runStart == 0 || end == len(s) || runRunes >= 2) {
			slots = append(slots, mentionSlot{start: runStart, end: end})
		}
		runStart, runRunes = -1, 0
	}
	for i, r := range s {
		if isMentionSpace(r) {
			if runStart < 0 {
				runStart = i
			}
			runRunes++
			continue
		}
		flush(i)
	}
	flush(len(s))
	return slots
}

// mentionTokens renders one marker per mentioned user.
func mentionTokens(ids []string) []string {
	tokens := make([]string, len(ids))
	for i, id := range ids {
		tokens[i] = "[@: " + id + "]"
	}
	return tokens
}

// splitStructuredContent separates the leading [cc-…] blocks from the body.
// head includes the separator newlines so the blank line before the body is
// preserved; body is what follows.
func splitStructuredContent(content string) (head, body string, ok bool) {
	lines := strings.Split(content, "\n")
	last := -1
	for i, line := range lines {
		line = strings.TrimSuffix(line, "\r")
		if line == "[/cc-quote-content]" || line == "[/cc-attachments]" {
			last = i
		}
	}
	if last < 0 {
		return "", content, false
	}
	j := last + 1
	for j < len(lines) && strings.TrimSpace(lines[j]) == "" {
		j++
	}
	return strings.Join(lines[:j], "\n") + "\n", strings.Join(lines[j:], "\n"), true
}

// insertMentions re-inserts mention markers at the positions DingTalk stripped
// them from. The stripped @ leaves its surrounding blank behind, so a leading,
// trailing, or doubled internal blank marks where the mention sat. Markers are
// placed there; when no such blank exists the markers are prepended, which was
// the previous behaviour. Quoted replies keep their quote header intact and
// only the body is adjusted.
func insertMentions(content string, ids []string) string {
	if len(ids) == 0 {
		return content
	}
	joined := strings.Join(mentionTokens(ids), " ")

	// 新结构化格式：只在 [cc-quote-content]/[cc-attachments] 之后的正文里插，
	// 不能动前面的结构行。head 含分隔空行，原样保留。
	if head, body, ok := splitStructuredContent(content); ok {
		return head + insertMentions(body, ids)
	}

	if strings.TrimSpace(content) == "" {
		return joined
	}

	slots := mentionSlots(content)
	if len(slots) == 0 {
		return joined + trimLeadingSpace(content)
	}

	// Hand out one marker per slot; any extras land in the last slot.
	assigned := make([][]string, len(slots))
	remaining := ids
	for i := range slots {
		if len(remaining) == 0 {
			break
		}
		if i == len(slots)-1 {
			assigned[i] = remaining
			break
		}
		assigned[i] = remaining[:1]
		remaining = remaining[1:]
	}

	var b strings.Builder
	last := 0
	for i, slot := range slots {
		if len(assigned[i]) == 0 {
			continue
		}
		b.WriteString(content[last:slot.start])
		tokens := strings.Join(mentionTokens(assigned[i]), " ")
		switch {
		case slot.start == 0:
			b.WriteString(tokens)
		case slot.end == len(content):
			b.WriteString(" ")
			b.WriteString(tokens)
		default:
			b.WriteString(" ")
			b.WriteString(tokens)
			b.WriteString(" ")
		}
		last = slot.end
	}
	b.WriteString(content[last:])
	return b.String()
}

// trimLeadingSpace removes the blank run DingTalk leaves where an @ was
// stripped out of the body.
func trimLeadingSpace(s string) string {
	return strings.TrimLeft(s, " \t　")
}

// describeJSON renders a value's shape (keys and types only) so probes can
// reveal the real DingTalk payload schema without logging message content.
func describeJSON(v any) string {
	switch t := v.(type) {
	case map[string]any:
		keys := make([]string, 0, len(t))
		for k := range t {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		parts := make([]string, 0, len(keys))
		for _, k := range keys {
			parts = append(parts, k+":"+describeJSON(t[k]))
		}
		return "{" + strings.Join(parts, ",") + "}"
	case []any:
		if len(t) == 0 {
			return "[]"
		}
		n := len(t)
		if n > 3 {
			n = 3
		}
		parts := make([]string, 0, n)
		for _, item := range t[:n] {
			parts = append(parts, describeJSON(item))
		}
		return "[" + strings.Join(parts, ",") + "]"
	case string:
		return "string"
	case float64:
		return "number"
	case bool:
		return "bool"
	case nil:
		return "null"
	default:
		return fmt.Sprintf("%T", v)
	}
}

func extractRichText(content interface{}) (string, []richTextImageDownload) {
	m, ok := content.(map[string]interface{})
	if !ok {
		return "", nil
	}
	parts, ok := m["richText"].([]interface{})
	if !ok {
		// Some payloads nest the array under "content".
		if inner, innerOK := m["content"].(map[string]interface{}); innerOK {
			parts, ok = inner["richText"].([]interface{})
		}
		if !ok {
			return "", nil
		}
	}
	var b strings.Builder
	var pictureDownloads []richTextImageDownload
	for _, part := range parts {
		item, ok := part.(map[string]interface{})
		if !ok {
			continue
		}
		if text, ok := item["text"].(string); ok {
			b.WriteString(text)
		} else if text, ok := item["content"].(string); ok {
			b.WriteString(text)
		}
		downloadCode, _ := item["downloadCode"].(string)
		fallbackCode, _ := item["pictureDownloadCode"].(string)
		downloadCode = strings.TrimSpace(downloadCode)
		fallbackCode = strings.TrimSpace(fallbackCode)
		if downloadCode == "" {
			downloadCode, fallbackCode = fallbackCode, ""
		} else if fallbackCode == downloadCode {
			fallbackCode = ""
		}
		if downloadCode != "" {
			b.WriteString("[图]")
			pictureDownloads = append(pictureDownloads, richTextImageDownload{
				DownloadCode: downloadCode,
				FallbackCode: fallbackCode,
			})
		}
	}
	return strings.TrimSpace(b.String()), pictureDownloads
}

func (p *Platform) handleAudioMessage(data *chatbot.BotCallbackDataModel, sessionKey string) {
	slog.Debug("dingtalk: audio message received", "user", data.SenderNick)

	// Parse audio content from the raw content
	audioData, ok := data.Content.(map[string]interface{})
	if !ok {
		slog.Error("dingtalk: invalid audio content type", "type", fmt.Sprintf("%T", data.Content))
		return
	}

	downloadCode, _ := audioData["downloadCode"].(string)
	recognition, _ := audioData["recognition"].(string)

	if downloadCode == "" {
		slog.Error("dingtalk: audio message missing downloadCode")
		return
	}

	// Download audio file
	audioBytes, mimeType, err := p.downloadAudio(downloadCode)
	if err != nil {
		slog.Error("dingtalk: failed to download audio", "error", err)
		// Fallback to recognition text if available
		if recognition != "" {
			msg := &core.Message{
				SessionKey: sessionKey,
				Platform:   "dingtalk",
				UserID:     data.SenderStaffId,
				UserName:   data.SenderNick,
				Content:    recognition,
				MessageID:  data.MsgId,
				ChannelKey: data.ConversationId,
				ReplyCtx: replyContext{
					sessionWebhook:            data.SessionWebhook,
					sessionWebhookExpiredTime: data.SessionWebhookExpiredTime,
					conversationId:            data.ConversationId,
					senderStaffId:             data.SenderStaffId,
					senderNick:                data.SenderNick,
					messageID:                 data.MsgId,
					isGroup:                   data.ConversationType == "2",
				},
				FromVoice: true,
			}
			p.deliver(msg, data)
		}
		return
	}

	slog.Info("dingtalk: audio downloaded successfully", "size", len(audioBytes), "mime", mimeType)

	// Create message with audio attachment
	msg := &core.Message{
		SessionKey: sessionKey,
		Platform:   "dingtalk",
		UserID:     data.SenderStaffId,
		UserName:   data.SenderNick,
		Content:    recognition, // Use recognition as text content
		MessageID:  data.MsgId,
		ChannelKey: data.ConversationId,
		ReplyCtx: replyContext{
			sessionWebhook:            data.SessionWebhook,
			sessionWebhookExpiredTime: data.SessionWebhookExpiredTime,
			conversationId:            data.ConversationId,
			senderStaffId:             data.SenderStaffId,
			senderNick:                data.SenderNick,
			messageID:                 data.MsgId,
			isGroup:                   data.ConversationType == "2",
		},
		FromVoice: true,
		Audio: &core.AudioAttachment{
			MimeType: mimeType,
			Data:     audioBytes,
			Format:   "amr", // DingTalk typically uses AMR format
		},
	}

	p.deliver(msg, data)
}

func (p *Platform) handleImageMessage(data *chatbot.BotCallbackDataModel, sessionKey string) {
	slog.Debug("dingtalk: image message received", "user", data.SenderNick)

	// Parse image content from the raw content
	imageData, ok := data.Content.(map[string]interface{})
	if !ok {
		slog.Error("dingtalk: invalid image content type", "type", fmt.Sprintf("%T", data.Content))
		return
	}

	downloadCode, _ := imageData["downloadCode"].(string)
	if downloadCode == "" {
		slog.Error("dingtalk: image message missing downloadCode")
		return
	}

	img, err := p.downloadImage(downloadCode)
	if err != nil {
		slog.Error("dingtalk: failed to download image", "error", err)
		return
	}

	msg := &core.Message{
		SessionKey: sessionKey,
		Platform:   "dingtalk",
		UserID:     data.SenderStaffId,
		UserName:   data.SenderNick,
		MessageID:  data.MsgId,
		ReplyCtx: replyContext{
			sessionWebhook:            data.SessionWebhook,
			sessionWebhookExpiredTime: data.SessionWebhookExpiredTime,
			conversationId:            data.ConversationId,
			senderStaffId:             data.SenderStaffId,
			senderNick:                data.SenderNick,
			messageID:                 data.MsgId,
			isGroup:                   data.ConversationType == "2",
		},
		Images: []core.ImageAttachment{img},
	}

	p.deliver(msg, data)
}

func (p *Platform) downloadImage(downloadCode string, robotCodes ...string) (core.ImageAttachment, error) {
	// Download image file using the same messageFiles/download API as audio.
	downloadURL, err := p.getDownloadURL(downloadCode, robotCodes...)
	if err != nil {
		return core.ImageAttachment{}, fmt.Errorf("get download URL: %w", err)
	}

	resp, err := p.httpClient.Get(downloadURL)
	if err != nil {
		return core.ImageAttachment{}, fmt.Errorf("http get: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		return core.ImageAttachment{}, fmt.Errorf("download returned status %d", resp.StatusCode)
	}

	const maxImageBytes = 25 * 1024 * 1024 // 25 MiB, same cap as other platforms
	imgBytes, err := io.ReadAll(io.LimitReader(resp.Body, maxImageBytes+1))
	if err != nil {
		return core.ImageAttachment{}, fmt.Errorf("read image data: %w", err)
	}
	if len(imgBytes) > maxImageBytes {
		return core.ImageAttachment{}, fmt.Errorf("image too large: size %d exceeds limit %d", len(imgBytes), maxImageBytes)
	}

	mimeType := resp.Header.Get("Content-Type")
	if mimeType == "" {
		mimeType = "image/png"
	}

	slog.Info("dingtalk: image downloaded successfully", "size", len(imgBytes), "mime", mimeType)
	return core.ImageAttachment{MimeType: mimeType, Data: imgBytes}, nil
}

// downloadQuotedImage downloads the picture referenced by a quoted message and
// returns it as an attachment. Callers should log failures and keep the
// placeholder text instead of dropping the whole quoted message.
func (p *Platform) downloadQuotedImage(msg *repliedMessage, robotCode string) (*core.ImageAttachment, error) {
	if msg == nil {
		return nil, nil
	}
	var payload struct {
		DownloadCode string `json:"downloadCode"`
	}
	if err := json.Unmarshal(msg.Content, &payload); err != nil {
		return nil, err
	}
	if payload.DownloadCode == "" {
		return nil, fmt.Errorf("missing downloadCode")
	}
	img, err := p.downloadImage(payload.DownloadCode, robotCode)
	if err != nil {
		return nil, err
	}
	return &img, nil
}

// downloadQuotedFile downloads the file referenced by a quoted message and
// returns it as an attachment. Callers should log failures and keep the
// placeholder text instead of dropping the whole quoted message.
func (p *Platform) downloadQuotedFile(msg *repliedMessage) (*core.FileAttachment, error) {
	if msg == nil {
		return nil, nil
	}
	var payload struct {
		DownloadCode string `json:"downloadCode"`
		FileName     string `json:"fileName"`
	}
	if err := json.Unmarshal(msg.Content, &payload); err != nil {
		return nil, err
	}
	if payload.DownloadCode == "" {
		return nil, fmt.Errorf("missing downloadCode")
	}
	return p.fetchFileAttachment(payload.DownloadCode, payload.FileName)
}

// fetchFileAttachment downloads a DingTalk file by downloadCode and returns it
// as an attachment. It is shared by direct file messages and quoted files.
// DingTalk caps a single file at 100 MiB; 50 MiB is plenty for agent inputs and
// matches what other platforms accept without OOM risk.
func (p *Platform) fetchFileAttachment(downloadCode, fileName string) (*core.FileAttachment, error) {
	downloadURL, err := p.getDownloadURL(downloadCode)
	if err != nil {
		return nil, fmt.Errorf("get download URL: %w", err)
	}

	resp, err := p.httpClient.Get(downloadURL)
	if err != nil {
		return nil, fmt.Errorf("http get: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("download returned status %d", resp.StatusCode)
	}

	const maxFileBytes = 50 * 1024 * 1024
	fileBytes, err := io.ReadAll(io.LimitReader(resp.Body, maxFileBytes+1))
	if err != nil {
		return nil, fmt.Errorf("read file data: %w", err)
	}
	if len(fileBytes) > maxFileBytes {
		return nil, fmt.Errorf("file too large: size %d exceeds limit %d", len(fileBytes), maxFileBytes)
	}

	mimeType := resp.Header.Get("Content-Type")
	if mimeType == "" {
		mimeType = "application/octet-stream"
	}

	slog.Info("dingtalk: file downloaded successfully", "size", len(fileBytes), "mime", mimeType, "file_name", fileName)
	return &core.FileAttachment{
		MimeType: mimeType,
		Data:     fileBytes,
		FileName: fileName,
	}, nil
}

// handleFileMessage downloads a file attachment (msgtype=file) and dispatches
// it to the engine as a core.FileAttachment so the agent can read its contents.
// Mirrors handleImageMessage but uses a larger size cap (50 MiB) and preserves
// the file name reported by DingTalk.
func (p *Platform) handleFileMessage(data *chatbot.BotCallbackDataModel, sessionKey string) {
	slog.Debug("dingtalk: file message received", "user", data.SenderNick)

	fileData, ok := data.Content.(map[string]interface{})
	if !ok {
		slog.Error("dingtalk: invalid file content type", "type", fmt.Sprintf("%T", data.Content))
		return
	}

	downloadCode, _ := fileData["downloadCode"].(string)
	if downloadCode == "" {
		slog.Error("dingtalk: file message missing downloadCode")
		return
	}

	fileName, _ := fileData["fileName"].(string)

	file, err := p.fetchFileAttachment(downloadCode, fileName)
	if err != nil {
		slog.Error("dingtalk: failed to download file", "error", err, "file_name", fileName)
		return
	}

	msg := &core.Message{
		SessionKey: sessionKey,
		Platform:   "dingtalk",
		UserID:     data.SenderStaffId,
		UserName:   data.SenderNick,
		ChatName:   data.ConversationTitle,
		MessageID:  data.MsgId,
		ChannelKey: data.ConversationId,
		ReplyCtx: replyContext{
			sessionWebhook:            data.SessionWebhook,
			sessionWebhookExpiredTime: data.SessionWebhookExpiredTime,
			conversationId:            data.ConversationId,
			senderStaffId:             data.SenderStaffId,
			senderNick:                data.SenderNick,
			messageID:                 data.MsgId,
			isGroup:                   data.ConversationType == "2",
		},
		Files: []core.FileAttachment{*file},
	}

	p.deliver(msg, data)
}

func (p *Platform) downloadAudio(downloadCode string, robotCodes ...string) ([]byte, string, error) {
	// Get download URL
	downloadURL, err := p.getDownloadURL(downloadCode, robotCodes...)
	if err != nil {
		return nil, "", fmt.Errorf("get download URL: %w", err)
	}

	// Download audio file
	resp, err := p.httpClient.Get(downloadURL)
	if err != nil {
		return nil, "", fmt.Errorf("http get: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		return nil, "", fmt.Errorf("download returned status %d", resp.StatusCode)
	}

	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, "", fmt.Errorf("read response: %w", err)
	}

	// Determine MIME type from Content-Type header
	mimeType := resp.Header.Get("Content-Type")
	if mimeType == "" {
		mimeType = "audio/amr" // Default to AMR if not specified
	}

	return data, mimeType, nil
}

func (p *Platform) getDownloadURL(downloadCode string, robotCodes ...string) (string, error) {
	token, err := p.getAccessToken()
	if err != nil {
		return "", fmt.Errorf("get access token: %w", err)
	}

	robotCode := p.robotCode
	if len(robotCodes) > 0 && strings.TrimSpace(robotCodes[0]) != "" {
		robotCode = strings.TrimSpace(robotCodes[0])
	}
	reqBody := map[string]string{
		"downloadCode": downloadCode,
		"robotCode":    robotCode,
	}
	bodyBytes, err := json.Marshal(reqBody)
	if err != nil {
		return "", fmt.Errorf("marshal request: %w", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		"https://api.dingtalk.com/v1.0/robot/messageFiles/download",
		bytes.NewReader(bodyBytes))
	if err != nil {
		return "", fmt.Errorf("create request: %w", err)
	}

	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-acs-dingtalk-access-token", token)

	resp, err := p.httpClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("do request: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		errorBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		if detail := strings.TrimSpace(string(errorBody)); detail != "" {
			return "", fmt.Errorf("api returned status %d: %s", resp.StatusCode, detail)
		}
		return "", fmt.Errorf("api returned status %d", resp.StatusCode)
	}

	var result downloadResponse
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return "", fmt.Errorf("decode response: %w", err)
	}

	if result.DownloadUrl == "" {
		return "", fmt.Errorf("empty downloadUrl in response")
	}

	return result.DownloadUrl, nil
}

func (p *Platform) getAccessToken() (string, error) {
	p.tokenMu.Lock()
	defer p.tokenMu.Unlock()

	// Return cached token if still valid
	if p.accessToken != "" && time.Now().Before(p.tokenExpiry) {
		return p.accessToken, nil
	}

	// Request new access token using DingTalk's new API (api.dingtalk.com/v1.0/oauth2/accessToken)
	// This requires POST request with JSON body
	url := "https://api.dingtalk.com/v1.0/oauth2/accessToken"

	reqBody := map[string]string{
		"appKey":    p.clientID,
		"appSecret": p.clientSecret,
	}
	bodyBytes, err := json.Marshal(reqBody)
	if err != nil {
		return "", fmt.Errorf("marshal request: %w", err)
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(bodyBytes))
	if err != nil {
		return "", fmt.Errorf("create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := p.httpClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("do request: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 8<<10))
		return "", core.HTTPError("dingtalk: access token", resp.StatusCode, body, p.clientSecret)
	}

	var tokenResp struct {
		AccessToken string `json:"accessToken"`
		ExpireIn    int    `json:"expireIn"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&tokenResp); err != nil {
		return "", fmt.Errorf("decode response: %w", err)
	}

	if tokenResp.AccessToken == "" {
		return "", fmt.Errorf("empty accessToken in response")
	}

	// Cache token with 5 minutes buffer before expiry.
	// When the server omits expireIn (or sends 0/negative), fall back to the
	// documented DingTalk default (7200s = 2h) — without this, tokenExpiry
	// would land at time.Now() and every subsequent getAccessToken() would
	// re-fetch a fresh token, hammering the access-token API.
	p.accessToken = tokenResp.AccessToken
	expiry := tokenResp.ExpireIn
	if expiry <= 0 {
		slog.Warn("dingtalk: missing/invalid expireIn in token response, defaulting to 7200s", "got", tokenResp.ExpireIn)
		expiry = 7200
	}
	if expiry > 300 {
		expiry -= 300 // 5 minute buffer
	}
	p.tokenExpiry = time.Now().Add(time.Duration(expiry) * time.Second)

	slog.Debug("dingtalk: access token refreshed", "expires_at", p.tokenExpiry)
	return p.accessToken, nil
}

// useProactiveAPI avoids stale session webhooks while preserving expiry-less legacy contexts.
func (rc replyContext) useProactiveAPI() bool {
	// Leave one HTTP request timeout before expiry; do not assume a fixed webhook lifetime.
	return rc.proactive || rc.sessionWebhook == "" ||
		(rc.sessionWebhookExpiredTime > 0 && time.Now().Add(30*time.Second).UnixMilli() >= rc.sessionWebhookExpiredTime)
}

// validateSendResponse checks provider acceptance, not end-user receipt, without logging private bodies.
func validateSendResponse(resp *http.Response, proactive bool) error {
	body, err := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
	if err != nil {
		return fmt.Errorf("dingtalk: read send response (delivery unconfirmed): %w", err)
	}
	var result struct {
		ErrCode                   *int     `json:"errcode"`
		Code                      string   `json:"code"`
		ProcessQueryKey           string   `json:"processQueryKey"`
		InvalidStaffIDList        []string `json:"invalidStaffIdList"`
		FlowControlledStaffIDList []string `json:"flowControlledStaffIdList"`
	}
	decodeErr := json.Unmarshal(body, &result)
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("dingtalk: send rejected: status=%d, code=%q", resp.StatusCode, result.Code)
	}
	if decodeErr != nil {
		return fmt.Errorf("dingtalk: invalid send response (delivery unconfirmed): %w", decodeErr)
	}
	if result.ErrCode != nil && *result.ErrCode != 0 {
		return fmt.Errorf("dingtalk: send rejected: errcode=%d", *result.ErrCode)
	}
	if result.Code != "" {
		return fmt.Errorf("dingtalk: send rejected: code=%q", result.Code)
	}
	if !proactive {
		if result.ErrCode == nil {
			return fmt.Errorf("dingtalk: webhook response missing errcode (delivery unconfirmed)")
		}
		return nil
	}
	if len(result.InvalidStaffIDList) > 0 || len(result.FlowControlledStaffIDList) > 0 {
		return fmt.Errorf("dingtalk: proactive send rejected recipients: invalid=%d, rate_limited=%d",
			len(result.InvalidStaffIDList), len(result.FlowControlledStaffIDList))
	}
	if strings.TrimSpace(result.ProcessQueryKey) == "" {
		return fmt.Errorf("dingtalk: proactive response missing processQueryKey (delivery unconfirmed)")
	}
	return nil
}

// ReplyWithAt sends a reply with @mention support. Uses text msgtype (not markdown)
// because only text type supports highlighted/blue @mentions in DingTalk.
func (p *Platform) ReplyWithAt(ctx context.Context, rctx any, content string, atUsers []string, atAll bool) error {
	rc, ok := rctx.(replyContext)
	if !ok {
		return fmt.Errorf("dingtalk: invalid reply context type %T", rctx)
	}
	if rc.useProactiveAPI() {
		return p.sendProactiveMessage(ctx, rc, content)
	}

	payload := map[string]any{
		"msgtype": "text",
		"text":    map[string]string{"content": content},
	}
	if len(atUsers) > 0 || atAll {
		payload["at"] = map[string]any{
			"atUserIds": atUsers,
			"isAtAll":   atAll,
		}
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("dingtalk: marshal reply: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, rc.sessionWebhook, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("dingtalk: create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := core.HTTPClient.Do(req)
	if err != nil {
		return fmt.Errorf("dingtalk: send reply: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	return validateSendResponse(resp, false)
}

func (p *Platform) Reply(ctx context.Context, rctx any, content string) error {
	rc, ok := rctx.(replyContext)
	if !ok {
		return fmt.Errorf("dingtalk: invalid reply context type %T", rctx)
	}

	// Fall back to the existing proactive API when the webhook is unavailable or expired.
	if rc.useProactiveAPI() {
		return p.sendProactiveMessage(ctx, rc, content)
	}

	atUserIds := extractAtUserIds(content)

	content = preprocessDingTalkMarkdown(content)

	payload := map[string]any{
		"msgtype":  "markdown",
		"markdown": map[string]string{"title": cardTitleFromContent(content), "text": content},
	}
	if len(atUserIds) > 0 {
		payload["at"] = map[string]any{
			"atUserIds": atUserIds,
			"isAtAll":   false,
		}
	}
	body, err := json.Marshal(payload)
	if err != nil {
		return fmt.Errorf("dingtalk: marshal reply: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, rc.sessionWebhook, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("dingtalk: create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")

	resp, err := core.HTTPClient.Do(req)
	if err != nil {
		return fmt.Errorf("dingtalk: send reply: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	return validateSendResponse(resp, false)
}

// Send sends a new message, using OpenAPI when the session webhook is missing or expired.
func (p *Platform) Send(ctx context.Context, rctx any, content string) error {
	rc, ok := rctx.(replyContext)
	if !ok {
		return fmt.Errorf("dingtalk: invalid reply context type %T", rctx)
	}
	if rc.useProactiveAPI() {
		return p.sendProactiveMessage(ctx, rc, content)
	}
	// Group clickable @-mention: deliver as text (only text highlights @ in
	// DingTalk). Fall back to the original markdown path on any failure.
	if p.atGroups && rc.isGroup && rc.senderStaffId != "" {
		if err := p.ReplyWithAt(ctx, rctx, mentionText(content, rc.senderStaffId, rc.senderNick), []string{rc.senderStaffId}, false); err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			slog.Warn("dingtalk: group text @-reply failed, falling back to markdown", "error", err)
		} else {
			return nil
		}
	}
	return p.Reply(ctx, rctx, content)
}

type dingtalkTextEmotion struct {
	EmotionID    string `json:"emotionId"`
	EmotionName  string `json:"emotionName"`
	Text         string `json:"text"`
	BackgroundID string `json:"backgroundId"`
}

type dingtalkEmotionRequest struct {
	RobotCode          string              `json:"robotCode"`
	OpenMsgID          string              `json:"openMsgId"`
	OpenConversationID string              `json:"openConversationId"`
	EmotionType        int                 `json:"emotionType"`
	EmotionName        string              `json:"emotionName"`
	TextEmotion        dingtalkTextEmotion `json:"textEmotion"`
}

func (p *Platform) sendEmotion(ctx context.Context, rc replyContext, emoji string, recall bool) error {
	emoji = strings.TrimSpace(emoji)
	if emoji == "" || rc.messageID == "" || rc.conversationId == "" {
		return nil
	}
	if p.httpClient == nil {
		p.httpClient = &http.Client{Timeout: 30 * time.Second}
	}
	token, err := p.getAccessToken()
	if err != nil {
		return fmt.Errorf("dingtalk: get access token for emotion: %w", err)
	}

	path := "/v1.0/robot/emotion/reply"
	if recall {
		path = "/v1.0/robot/emotion/recall"
	}
	requestBody := dingtalkEmotionRequest{
		RobotCode:          p.robotCode,
		OpenMsgID:          rc.messageID,
		OpenConversationID: rc.conversationId,
		EmotionType:        2,
		EmotionName:        emoji,
		TextEmotion: dingtalkTextEmotion{
			EmotionID:    customTextEmotionID,
			EmotionName:  emoji,
			Text:         emoji,
			BackgroundID: customTextEmotionBackground,
		},
	}
	body, err := json.Marshal(requestBody)
	if err != nil {
		return fmt.Errorf("dingtalk: marshal emotion request: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, "https://api.dingtalk.com"+path, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("dingtalk: create emotion request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-acs-dingtalk-access-token", token)

	resp, err := p.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("dingtalk: emotion request: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	respBody, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusOK {
		return core.HTTPError("dingtalk: emotion", resp.StatusCode, respBody, token)
	}
	if len(respBody) == 0 {
		return nil
	}
	var result struct {
		Success *bool `json:"success"`
	}
	if err := json.Unmarshal(respBody, &result); err == nil && result.Success != nil && !*result.Success {
		return fmt.Errorf("dingtalk: emotion returned success=false")
	}
	return nil
}

// StartTyping adds a DingTalk emotion to the user's message while the agent is processing.
func (p *Platform) StartTyping(ctx context.Context, rctx any) (stop func()) {
	rc, ok := rctx.(replyContext)
	if !ok || p.reactionEmoji == "" || rc.messageID == "" || rc.conversationId == "" {
		return func() {}
	}
	if err := p.sendEmotion(ctx, rc, p.reactionEmoji, false); err != nil {
		slog.Debug("dingtalk: add typing emotion failed", "error", err)
	}
	return func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := p.sendEmotion(ctx, rc, p.reactionEmoji, true); err != nil {
			slog.Debug("dingtalk: recall typing emotion failed", "error", err)
		}
	}
}

// AddDoneReaction adds a DingTalk done emotion when configured.
func (p *Platform) AddDoneReaction(rctx any) {
	rc, ok := rctx.(replyContext)
	if !ok || p.doneEmoji == "" || rc.messageID == "" || rc.conversationId == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := p.sendEmotion(ctx, rc, p.doneEmoji, false); err != nil {
		slog.Debug("dingtalk: add done emotion failed", "error", err)
	}
}

// StartAppendedReaction marks a message that was appended to a running turn so
// the sender can see it was folded into the current task. The returned stop
// function recalls the emotion when the turn ends.
func (p *Platform) StartAppendedReaction(rctx any) (stop func()) {
	rc, ok := rctx.(replyContext)
	if !ok || p.appendedEmoji == "" || rc.messageID == "" || rc.conversationId == "" {
		return func() {}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := p.sendEmotion(ctx, rc, p.appendedEmoji, false); err != nil {
		slog.Debug("dingtalk: add appended emotion failed", "error", err)
		return func() {}
	}
	return func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := p.sendEmotion(ctx, rc, p.appendedEmoji, true); err != nil {
			slog.Debug("dingtalk: recall appended emotion failed", "error", err)
		}
	}
}

// SendImage uploads and sends an image via the matching DingTalk conversation API.
// Implements core.ImageSender.
func (p *Platform) SendImage(ctx context.Context, rctx any, img core.ImageAttachment) error {
	rc, ok := rctx.(replyContext)
	if !ok {
		return fmt.Errorf("dingtalk: SendImage: invalid reply context type %T", rctx)
	}

	name := img.FileName
	if name == "" {
		name = "image.png"
	}

	mediaID, err := p.uploadMedia(ctx, img.Data, name, "image")
	if err != nil {
		return fmt.Errorf("dingtalk: upload image: %w", err)
	}

	slog.Debug("dingtalk: image uploaded", "media_id", mediaID, "size", len(img.Data))

	token, err := p.getAccessToken()
	if err != nil {
		return fmt.Errorf("dingtalk: get access token: %w", err)
	}

	msgParamBytes, _ := json.Marshal(map[string]string{"photoURL": mediaID})
	apiURL, requestBody, err := p.attachmentSendRequest(rc, "sampleImageMsg", string(msgParamBytes))
	if err != nil {
		return fmt.Errorf("dingtalk: prepare image message: %w", err)
	}

	body, err := json.Marshal(requestBody)
	if err != nil {
		return fmt.Errorf("dingtalk: marshal image message: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		apiURL,
		bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("dingtalk: create image request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-acs-dingtalk-access-token", token)

	resp, err := p.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("dingtalk: send image request: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	respBody, _ := io.ReadAll(resp.Body)
	slog.Debug("dingtalk: image message response", "status", resp.StatusCode, "body_bytes", len(respBody))

	if resp.StatusCode != http.StatusOK {
		return core.HTTPError("dingtalk: send image", resp.StatusCode, respBody, token)
	}

	slog.Info("dingtalk: image message sent", "media_id", mediaID, "user", rc.senderStaffId)
	return nil
}

var _ core.ImageSender = (*Platform)(nil)
var _ core.StreamingCardPlatform = (*Platform)(nil)
var _ core.ReplyContextReconstructor = (*Platform)(nil)
var _ core.TypingIndicator = (*Platform)(nil)
var _ core.TypingIndicatorDone = (*Platform)(nil)

// CreateStreamingCard creates a new streaming card for the given reply context.
// Implements core.StreamingCardPlatform.
func (p *Platform) CreateStreamingCard(ctx context.Context, replyCtx any) (core.StreamingCard, error) {
	if p.cardTemplateID == "" {
		return nil, fmt.Errorf("dingtalk: card_template_id not configured")
	}
	if p.isCardDegraded() {
		return nil, fmt.Errorf("dingtalk: card API temporarily degraded")
	}
	rc, ok := replyCtx.(replyContext)
	if !ok {
		return nil, fmt.Errorf("dingtalk: invalid reply context type %T", replyCtx)
	}
	if p.bypassCardForGroupAt(rc) {
		// Group @-mention replies must go out as text (see mentionText); returning
		// an error here makes the engine fall back to the normal message path
		// (p.Send), where the text @-mention is produced.
		return nil, fmt.Errorf("dingtalk: group at-mention bypasses streaming card")
	}
	return p.createAICard(ctx, rc)
}

// SendFile uploads and sends a file via the matching DingTalk conversation API.
// Implements core.FileSender.
func (p *Platform) SendFile(ctx context.Context, rctx any, file core.FileAttachment) error {
	rc, ok := rctx.(replyContext)
	if !ok {
		return fmt.Errorf("dingtalk: SendFile: invalid reply context type %T", rctx)
	}

	name := file.FileName
	if name == "" {
		name = "file"
	}

	mediaID, err := p.uploadMedia(ctx, file.Data, name, "file")
	if err != nil {
		return fmt.Errorf("dingtalk: upload file: %w", err)
	}

	slog.Debug("dingtalk: file uploaded", "media_id", mediaID, "name", name, "size", len(file.Data))

	token, err := p.getAccessToken()
	if err != nil {
		return fmt.Errorf("dingtalk: get access token: %w", err)
	}

	ext := ""
	if idx := strings.LastIndex(name, "."); idx >= 0 {
		ext = name[idx+1:]
	}

	msgParamBytes, _ := json.Marshal(map[string]string{
		"mediaId":  mediaID,
		"fileName": name,
		"fileType": ext,
	})
	apiURL, requestBody, err := p.attachmentSendRequest(rc, "sampleFile", string(msgParamBytes))
	if err != nil {
		return fmt.Errorf("dingtalk: prepare file message: %w", err)
	}

	body, err := json.Marshal(requestBody)
	if err != nil {
		return fmt.Errorf("dingtalk: marshal file message: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		apiURL,
		bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("dingtalk: create file request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-acs-dingtalk-access-token", token)

	resp, err := p.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("dingtalk: send file request: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	respBody, _ := io.ReadAll(resp.Body)
	slog.Debug("dingtalk: file message response", "status", resp.StatusCode, "body_bytes", len(respBody))

	if resp.StatusCode != http.StatusOK {
		return core.HTTPError("dingtalk: send file", resp.StatusCode, respBody, token)
	}

	slog.Info("dingtalk: file message sent", "media_id", mediaID, "name", name, "user", rc.senderStaffId)
	return nil
}

var _ core.FileSender = (*Platform)(nil)

func (p *Platform) attachmentSendRequest(rc replyContext, msgKey, msgParam string) (string, map[string]any, error) {
	requestBody := map[string]any{
		"robotCode": p.robotCode,
		"msgKey":    msgKey,
		"msgParam":  msgParam,
	}

	if rc.isGroup {
		if rc.conversationId == "" {
			return "", nil, fmt.Errorf("group message requires conversationId")
		}
		requestBody["openConversationId"] = rc.conversationId
		return "https://api.dingtalk.com/v1.0/robot/groupMessages/send", requestBody, nil
	}
	if rc.senderStaffId != "" {
		requestBody["userIds"] = []string{rc.senderStaffId}
		return "https://api.dingtalk.com/v1.0/robot/oToMessages/batchSend", requestBody, nil
	}
	return "", nil, fmt.Errorf("requires conversationId (group) or senderStaffId (direct)")
}

// SendAudio uploads audio bytes to DingTalk and sends a voice message.
// Implements core.AudioSender interface.
// Uses DingTalk oToMessages API with msgKey: "sampleAudio" (voice messages).
// DingTalk voice messages only support ogg/amr formats (not mp3).
func (p *Platform) SendAudio(ctx context.Context, rctx any, audio []byte, format string) error {
	rc, ok := rctx.(replyContext)
	if !ok {
		return fmt.Errorf("dingtalk: SendAudio: invalid reply context type %T", rctx)
	}

	slog.Debug("dingtalk: SendAudio called", "format", format, "size", len(audio), "conversation_id", rc.conversationId)

	// Convert MP3 to OGG if needed (DingTalk voice messages only support ogg/amr)
	if strings.ToLower(format) == "mp3" {
		slog.Debug("dingtalk: converting MP3 to OGG format (DingTalk requirement)")
		oggAudio, err := core.ConvertMP3ToOGG(ctx, audio)
		if err != nil {
			slog.Warn("dingtalk: MP3 to OGG conversion failed", "error", err)
			// Fallback: try AMR format instead
			amrAudio, err := core.ConvertMP3ToAMR(ctx, audio)
			if err != nil {
				return fmt.Errorf("dingtalk: convert MP3 to AMR failed: %w", err)
			}
			audio = amrAudio
			format = "amr"
		} else {
			audio = oggAudio
			format = "ogg"
		}
		slog.Debug("dingtalk: audio converted", "new_format", format, "new_size", len(audio))
	}

	// Compress audio if too large (DingTalk limit is 2MB)
	const maxAudioSize = 2 * 1024 * 1024
	if len(audio) > maxAudioSize {
		slog.Debug("dingtalk: audio too large, compressing", "size", len(audio), "max", maxAudioSize)
		compressed, compressedFormat, err := p.compressAudio(ctx, audio, format)
		if err != nil {
			slog.Warn("dingtalk: compression failed, using original", "error", err)
		} else {
			audio = compressed
			format = compressedFormat
			slog.Debug("dingtalk: audio compressed", "new_size", len(audio), "new_format", format)
		}
	}

	// Upload audio to DingTalk media API
	mediaID, err := p.uploadMedia(ctx, audio, fmt.Sprintf("audio.%s", format), "voice")
	if err != nil {
		return fmt.Errorf("dingtalk: upload audio: %w", err)
	}

	slog.Debug("dingtalk: audio uploaded", "media_id", mediaID, "format", format, "size", len(audio))

	// Calculate duration from audio size (rough estimate based on bitrate)
	// NOTE: This is an approximation. For accurate duration, consider using ffprobe or go-audio library.
	// OGG (Opus 64kbps): ~8KB/sec, AMR-NB (12.2kbps): ~4KB/sec, MP3 (128kbps): ~16KB/sec
	var duration int
	if format == "ogg" {
		duration = len(audio) / 8000
	} else if format == "amr" {
		duration = len(audio) / 4000
	} else if format == "mp3" {
		duration = len(audio) / 16000
	} else {
		duration = len(audio) / 32000
	}
	if duration == 0 {
		duration = 1
	}

	durationMs := duration * 1000

	// Use oToMessages API with msgKey: "sampleAudio" for voice messages
	// This is the official API for sending voice messages in bot conversations
	token, err := p.getAccessToken()
	if err != nil {
		return fmt.Errorf("dingtalk: get access token: %w", err)
	}

	// Build oToMessages API request with sampleAudio msgKey
	// msgParam must be a JSON string, not an object
	msgParamJSON := fmt.Sprintf(`{"mediaId":"%s","duration":"%d"}`, mediaID, durationMs)
	requestBody := map[string]interface{}{
		"robotCode": p.robotCode,
		"userIds":   []string{rc.senderStaffId},
		"msgKey":    "sampleAudio",
		"msgParam":  msgParamJSON,
	}

	body, err := json.Marshal(requestBody)
	if err != nil {
		return fmt.Errorf("dingtalk: marshal audio message: %w", err)
	}

	slog.Debug("dingtalk: sending voice via oToMessages API", "media_id", mediaID, "duration", durationMs, "user_id", rc.senderStaffId)

	req, err := http.NewRequestWithContext(ctx, http.MethodPost,
		"https://api.dingtalk.com/v1.0/robot/oToMessages/batchSend",
		bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("dingtalk: create audio request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-acs-dingtalk-access-token", token)

	resp, err := p.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("dingtalk: send audio request: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	respBody, _ := io.ReadAll(resp.Body)
	slog.Debug("dingtalk: oToMessages API response", "status", resp.StatusCode, "body_bytes", len(respBody))

	if resp.StatusCode != 200 {
		return core.HTTPError("dingtalk: send audio", resp.StatusCode, respBody, token)
	}

	slog.Info("dingtalk: voice message sent successfully", "media_id", mediaID, "conversation_id", rc.conversationId)
	return nil
}

// compressAudio compresses audio if it exceeds size limits.
// Uses ffmpeg to convert WAV to MP3 format (DingTalk supported, ~10:1 compression ratio).
func (p *Platform) compressAudio(ctx context.Context, audio []byte, format string) ([]byte, string, error) {
	// Only WAV format can be compressed to MP3
	if strings.ToLower(format) != "wav" {
		return nil, "", fmt.Errorf("only WAV format can be compressed, got: %s", format)
	}

	return p.compressAudioWithFFmpeg(ctx, audio, format)
}

// compressAudioWithFFmpeg compresses audio using ffmpeg with stdin/stdout pipes.
// Converts WAV to MP3 format (64 kbps for voice).
func (p *Platform) compressAudioWithFFmpeg(ctx context.Context, audio []byte, format string) ([]byte, string, error) {
	ffmpegPath, err := exec.LookPath("ffmpeg")
	if err != nil {
		return nil, "", fmt.Errorf("ffmpeg not found: %w", err)
	}

	args := []string{
		"-i", "pipe:0",
		"-ar", "16000", // 16kHz sample rate for voice
		"-ac", "1", // mono
		"-b:a", "64k", // 64 kbps bitrate (voice quality)
		"-f", "mp3",
		"-y",
		"pipe:1",
	}
	cmd := exec.CommandContext(ctx, ffmpegPath, args...)
	cmd.Stdin = bytes.NewReader(audio)
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	if err := cmd.Run(); err != nil {
		return nil, "", fmt.Errorf("ffmpeg compression failed: %w (stderr: %s)", err, stderr.String())
	}

	return stdout.Bytes(), "mp3", nil
}

// uploadMedia uploads a file to DingTalk media API and returns the media ID.
// mediaType should be "voice" or "image".
func (p *Platform) uploadMedia(ctx context.Context, data []byte, fileName, mediaType string) (string, error) {
	token, err := p.getAccessToken()
	if err != nil {
		return "", fmt.Errorf("get access token: %w", err)
	}

	uploadURL := fmt.Sprintf("https://oapi.dingtalk.com/media/upload?access_token=%s&type=%s", token, mediaType)

	body := bytes.NewBuffer(nil)
	writer := multipart.NewWriter(body)

	part, err := writer.CreateFormFile("media", fileName)
	if err != nil {
		return "", fmt.Errorf("create form file: %w", err)
	}

	if _, err := part.Write(data); err != nil {
		return "", fmt.Errorf("write media data: %w", err)
	}

	if err := writer.Close(); err != nil {
		return "", fmt.Errorf("close multipart writer: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, uploadURL, body)
	if err != nil {
		return "", fmt.Errorf("create upload request: %w", err)
	}

	req.Header.Set("Content-Type", writer.FormDataContentType())

	resp, err := p.httpClient.Do(req)
	if err != nil {
		return "", fmt.Errorf("upload request: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return "", fmt.Errorf("read upload response: %w", err)
	}

	if resp.StatusCode != http.StatusOK {
		return "", core.HTTPError("dingtalk: upload media", resp.StatusCode, respBody, token)
	}

	slog.Debug("dingtalk: media upload response", "status", resp.StatusCode, "body_bytes", len(respBody))

	var uploadResp struct {
		ErrCode int    `json:"errcode"`
		ErrMsg  string `json:"errmsg"`
		MediaID string `json:"media_id"`
		Type    string `json:"type"`
	}
	if err := json.Unmarshal(respBody, &uploadResp); err != nil {
		return "", fmt.Errorf("decode upload response: %w (body_bytes=%d)", err, len(respBody))
	}

	if uploadResp.ErrCode != 0 {
		return "", fmt.Errorf("upload API error %d", uploadResp.ErrCode)
	}

	if uploadResp.MediaID == "" {
		return "", fmt.Errorf("empty media_id in upload response (body_bytes=%d)", len(respBody))
	}

	slog.Debug("dingtalk: media uploaded successfully", "media_id", uploadResp.MediaID, "type", mediaType, "size", len(data))
	return uploadResp.MediaID, nil
}

func (p *Platform) Stop() error {
	if p.streamCtxCancel != nil {
		p.streamCtxCancel()
	}
	if p.streamClient != nil {
		p.streamClient.Close()
	}
	return nil
}

// formatReplyContent prepends quoted text to the message content when the user
// replies to / quotes a previous message. richText is parsed from the raw JSON
// "text" object which the SDK's BotCallbackDataTextModel silently drops.
func (p *Platform) formatReplyContent(richText *richTextContent, fallback string) string {
	if richText == nil {
		return fallback
	}

	content := richText.Content
	if content == "" {
		content = fallback
	}

	if richText.RepliedMsg == nil {
		return content
	}

	quotedText, placeholder := p.extractQuotedMessageText(richText.RepliedMsg)
	if quotedText == "" {
		quotedText = placeholder
	}
	if quotedText == "" {
		// Spec: whenever repliedMsg exists, emit a quote line even if the
		// payload has no extractable text.
		quotedText = p.quotedPlaceholder(richText.RepliedMsg)
	}
	if quotedText == "" {
		return content
	}

	line := p.formatQuotedLine(richText.RepliedMsg, quotedText)
	if content == "" {
		return line
	}
	return line + "\n\n" + content
}

// isQuotedReply reports whether the message quotes another message.
//
// The quoted message ID and the quoted content arrive in different places:
// originalMsgId is a top-level callback field present on every quote — including
// video quotes, where repliedMsg is omitted entirely — while repliedMsg only
// appears when DingTalk can also describe the quoted content. Treat the ID as
// the authoritative trigger so a quote is never silently dropped.
func isQuotedReply(richText *richTextContent) bool {
	if richText == nil {
		return false
	}
	if richText.OriginalMsgID != "" {
		return true
	}
	return richText.IsReplyMsg && richText.RepliedMsg != nil
}

// quotedMsgType returns the quoted message's type for logging. Video quotes
// (and other shapes DingTalk cannot describe) set originalMsgId but omit
// repliedMsg, so callers must not dereference RepliedMsg themselves.
func quotedMsgType(richText *richTextContent) string {
	if richText == nil || richText.RepliedMsg == nil {
		return "unknown"
	}
	return richText.RepliedMsg.MsgType
}

// quotedResult is the assembled quoted message: text (quote line + body +
// optional attachment note, still with unnumbered placeholders), quote-side
// attachments, and the per-kind placeholder occurrences. Each occurrence is
// true when the corresponding attachment was mounted successfully; failed
// downloads still consume a placeholder number so the note stays aligned with
// the body text.
type quotedResult struct {
	Text        string
	Images      []core.ImageAttachment
	Files       []core.FileAttachment
	Audio       *core.AudioAttachment
	Location    *core.LocationAttachment
	Occurrences attachmentOccurrences
	// OriginalChars/Truncated describe the quote text before the type limit,
	// so the header can tell the model it is reading an excerpt.
	OriginalChars int
	Truncated     bool
}

// attachmentOccurrences records, per placeholder kind, whether each
// placeholder (in left-to-right order) produced a mounted attachment.
type attachmentOccurrences map[string][]bool

// buildQuotedReply assembles the machine-readable quote blocks followed by
// the user's body. Layout:
//
//	[cc-quote original_msg_id=… original_sender_id=… type=… …]
//	[cc-quote-content]
//	…
//	[/cc-quote-content]
//	[cc-attachments]        (only when something was mounted)
//	…
//	[/cc-attachments]
//
//	body
//
// The body is the remainder after these blocks and is never wrapped.
// bodyOccurrences describes placeholders already present in bodyText (e.g.
// inline richText images) so numbering in the attachment note matches the
// final text.
func (p *Platform) buildQuotedReply(richText *richTextContent, bodyText, robotCode, botID string, bodyOccurrences attachmentOccurrences) quotedResult {
	bodyText = escapeStructuredLines(strings.TrimLeft(bodyText, " \t　"))
	result := quotedResult{Text: bodyText}
	if !isQuotedReply(richText) {
		return result
	}

	msg := richText.RepliedMsg
	if msg == nil {
		// DingTalk named the quoted message but omitted its content entirely:
		// video quotes carry no repliedMsg and no media metadata at all. Keep
		// the ID so the agent can resolve the content by ID.
		header := formatQuoteHeader(richText.OriginalMsgID, nil, quotedResult{}, botID)
		content := quoteContentBlock("[内容未下发，可按 original_msg_id 反查]")
		result.Text = header + "\n" + content + "\n\n" + bodyText
		return result
	}

	quoted := p.collectQuotedContent(msg, robotCode)
	if quoted.Text == "" {
		quoted.Text = p.quotedPlaceholder(msg)
	}
	if quoted.Text == "" {
		return result
	}

	contentText := quoted.Text
	headerQuoted := quoted
	if botID != "" && msg.SenderID == botID {
		// Quoting Xiaojia's own answer: the long card is redundant (the model
		// either has it in history or can look it up by ID), so omit it.
		contentText = "（引用的是小佳自己的答复，已省略；需要时按 original_msg_id 反查）"
		headerQuoted.Text = ""
		headerQuoted.Truncated = false
	}
	header := formatQuoteHeader(richText.OriginalMsgID, msg, headerQuoted, botID)
	parts := []string{header, quoteContentBlock(contentText)}
	if note := buildAttachmentNoteOccurrences(quoted.Occurrences, bodyOccurrences); note != "" {
		parts = append(parts, "[cc-attachments]\n"+note+"\n[/cc-attachments]")
	}
	quoted.Text = strings.Join(parts, "\n") + "\n\n" + bodyText
	return quoted
}

// formatQuoteHeader renders the single machine-readable quote line.
// originalMsgID is the top-level originalMsgId (always present); msg may be
// nil when DingTalk omitted repliedMsg.
func formatQuoteHeader(originalMsgID string, msg *repliedMessage, quoted quotedResult, botID string) string {
	meta := make([]string, 0, 8)
	id := originalMsgID
	if id == "" && msg != nil {
		id = msg.MsgID
	}
	if id != "" {
		meta = append(meta, "original_msg_id="+sanitizeHeaderValue(id))
	}
	msgType := "unknown"
	if msg != nil {
		if msg.SenderID != "" {
			meta = append(meta, "original_sender_id="+sanitizeHeaderValue(msg.SenderID))
		}
		if msg.MsgType != "" {
			msgType = msg.MsgType
		}
	}
	meta = append(meta, "type="+sanitizeHeaderValue(msgType))
	if msg != nil && msg.CreatedAt > 0 {
		ts := time.Unix(0, msg.CreatedAt*int64(time.Millisecond)).Format("2006-01-02 15:04:05")
		meta = append(meta, `time="`+sanitizeHeaderValue(ts)+`"`)
	}
	if quoted.OriginalChars > 0 {
		meta = append(meta, fmt.Sprintf("chars=%d", quoted.OriginalChars))
		shown := len([]rune(quoted.Text))
		if quoted.Truncated {
			meta = append(meta, fmt.Sprintf("shown=%d truncated=1", shown))
		} else {
			meta = append(meta, fmt.Sprintf("shown=%d truncated=0", shown))
		}
	}
	if botID != "" && msg != nil && msg.SenderID == botID {
		meta = append(meta, "from=self")
	}
	return "[cc-quote " + strings.Join(meta, " ") + "]"
}

// sanitizeHeaderValue keeps the header single-line and bracket-balanced.
func sanitizeHeaderValue(s string) string {
	return strings.NewReplacer("\n", " ", "\r", " ", "]", "", `"`, "").Replace(s)
}

// quoteContentBlock wraps quoted text in explicit markers. Lines starting
// with "[cc-" are escaped so user-authored text cannot forge a block.
func quoteContentBlock(text string) string {
	return "[cc-quote-content]\n" + escapeStructuredLines(text) + "\n[/cc-quote-content]"
}

// escapeStructuredLines prefixes a space to lines that could otherwise be
// mistaken for a structured [cc-…] line.
func escapeStructuredLines(s string) string {
	lines := strings.Split(s, "\n")
	for i, line := range lines {
		if strings.HasPrefix(line, "[cc-") {
			lines[i] = " " + line
		}
	}
	return strings.Join(lines, "\n")
}

// collectQuotedContent resolves the display text and attachments for a quoted
// message. Download failures are logged and degrade to the placeholder text.
func (p *Platform) collectQuotedContent(msg *repliedMessage, robotCode string) quotedResult {
	result := quotedResult{Occurrences: attachmentOccurrences{}}
	if msg == nil {
		return result
	}

	switch msg.MsgType {
	case "text":
		result.Text = p.extractQuotedTextMessageText(msg.Content)
	case "interactiveCard":
		result.Text = p.extractInteractiveCardQuotedText(msg.Content)
	case "picture", "image":
		result.Text = "[图]"
		mounted := false
		img, err := p.downloadQuotedImage(msg, robotCode)
		if err != nil {
			slog.Warn("dingtalk: failed to download quoted image", "error", err)
		} else if img != nil {
			result.Images = append(result.Images, *img)
			mounted = true
		}
		result.Occurrences["图"] = append(result.Occurrences["图"], mounted)
	case "file":
		result.Text = "[文件]"
		var payload struct {
			FileName string `json:"fileName"`
		}
		if err := json.Unmarshal(msg.Content, &payload); err == nil {
			if name := strings.TrimSpace(payload.FileName); name != "" {
				result.Text += " " + name
			}
		}
		mounted := false
		file, err := p.downloadQuotedFile(msg)
		if err != nil {
			slog.Warn("dingtalk: failed to download quoted file", "error", err)
		} else if file != nil {
			result.Files = append(result.Files, *file)
			mounted = true
		}
		result.Occurrences["文件"] = append(result.Occurrences["文件"], mounted)
	case "audio":
		// DingTalk embeds a speech-to-text transcript; prefer it over
		// downloading and transcribing the audio ourselves.
		result.Text = p.quotedAudioText(msg)
		if result.Text == "" {
			result.Text = "[语音]"
			result.Occurrences["语音"] = append(result.Occurrences["语音"], false)
		}
	case "video":
		result.Text = "[视频]"
		result.Occurrences["视频"] = append(result.Occurrences["视频"], false)
	case "location":
		result.Text = "[位置]"
		result.Location = p.extractQuotedLocation(msg)
	case "richText":
		var mounted []bool
		result.Text, result.Images, mounted = p.collectQuotedRichText(msg.Content, robotCode)
		result.Occurrences["图"] = mounted
	default:
		result.Text = p.quotedPlaceholder(msg)
	}

	// Spec: a quote line is emitted whenever repliedMsg is present, even when
	// the payload yields no extractable text.
	if result.Text == "" {
		result.Text = p.quotedPlaceholder(msg)
	}
	applyQuoteLimit(&result, msg.MsgType)

	return result
}

// quoteLimitFor caps the quoted text per message type. Normal problem
// descriptions are short; the long ones are usually Xiaojia's own cards, so a
// tighter budget keeps them from drowning out the decision and the question.
func quoteLimitFor(msgType string) int {
	switch msgType {
	case "interactiveCard":
		return maxQuotedCardRunes
	case "audio":
		return maxQuotedAudioRunes
	default:
		return maxQuotedTextRunes
	}
}

// applyQuoteLimit records the original length and truncates to the type limit.
func applyQuoteLimit(result *quotedResult, msgType string) {
	if result == nil {
		return
	}
	result.OriginalChars = len([]rune(result.Text))
	limit := quoteLimitFor(msgType)
	if result.OriginalChars > limit {
		result.Text = truncateQuotedText(result.Text, limit)
		result.Truncated = true
	}
}

// collectQuotedRichText parses a quoted richText payload, preserving inline
// image positions as "[图]" placeholders and downloading each embedded image.
// mounted reports, in placeholder order, whether each image download
// succeeded.
func (p *Platform) collectQuotedRichText(raw json.RawMessage, robotCode string) (string, []core.ImageAttachment, []bool) {
	var payload any
	if err := json.Unmarshal(raw, &payload); err != nil {
		slog.Debug("dingtalk: failed to parse quoted richText content", "error", err)
		return "", nil, nil
	}
	// Probe: field names and types only, never message content.
	slog.Debug("dingtalk: quoted richText shape", "shape", describeJSON(payload))

	text, pictureDownloads := extractRichText(payload)
	images := make([]core.ImageAttachment, 0, len(pictureDownloads))
	mounted := make([]bool, 0, len(pictureDownloads))
	for _, picture := range pictureDownloads {
		img, err := p.downloadImage(picture.DownloadCode, robotCode)
		if err != nil && picture.FallbackCode != "" {
			img, err = p.downloadImage(picture.FallbackCode, robotCode)
		}
		if err != nil {
			slog.Warn("dingtalk: failed to download quoted richText image", "error", err)
			mounted = append(mounted, false)
			continue
		}
		images = append(images, img)
		mounted = append(mounted, true)
	}
	return text, images, mounted
}

func (p *Platform) formatQuotedLine(msg *repliedMessage, quotedText string) string {
	if msg == nil {
		return ""
	}
	var meta []string
	if msg.MsgID != "" {
		meta = append(meta, "originalMsgId="+msg.MsgID)
	}
	if msg.SenderID != "" {
		meta = append(meta, "senderId="+msg.SenderID)
	}
	if msg.MsgType != "" {
		meta = append(meta, "type="+msg.MsgType)
	}
	if msg.CreatedAt > 0 {
		ts := time.Unix(0, msg.CreatedAt*int64(time.Millisecond)).Format("2006-01-02 15:04:05")
		meta = append(meta, "time="+ts)
	}
	prefix := "引用"
	if len(meta) > 0 {
		prefix = "引用 (" + strings.Join(meta, ", ") + ")"
	}
	if p.quotedTextNeedsQuotes(msg, quotedText) {
		return fmt.Sprintf("%s: \"%s\"", prefix, quotedText)
	}
	return fmt.Sprintf("%s: %s", prefix, quotedText)
}

// quotedTextNeedsQuotes distinguishes actual quoted content (text,
// interactive cards, audio transcripts, richText bodies) from bare attachment
// placeholders. Placeholders are rendered as-is so the model sees
// `type=picture): [图1]` rather than `"[图1]"`.
func (p *Platform) quotedTextNeedsQuotes(msg *repliedMessage, quotedText string) bool {
	if msg == nil {
		return true
	}
	if quotedText == p.quotedPlaceholder(msg) {
		return false
	}
	switch msg.MsgType {
	case "text", "interactiveCard", "richText", "audio":
		return !isPlaceholderOnly(quotedText)
	default:
		return false
	}
}

var placeholderOnlyRe = regexp.MustCompile(`^(?:\s|\[(?:图|文件|语音|视频|位置)\])*$`)

// isPlaceholderOnly reports whether s consists solely of attachment
// placeholders and whitespace (e.g. a richText quote that only contains an
// image).
func isPlaceholderOnly(s string) bool {
	return s != "" && placeholderOnlyRe.MatchString(s)
}

func (p *Platform) quotedPlaceholder(msg *repliedMessage) string {
	if msg == nil {
		return ""
	}
	switch msg.MsgType {
	case "picture", "image":
		return "[图]"
	case "file":
		return "[文件]"
	case "audio":
		return "[语音]"
	case "video":
		return "[视频]"
	case "location":
		return "[位置]"
	default:
		if msg.MsgType == "" {
			return "[未知]"
		}
		return "[" + msg.MsgType + "]"
	}
}

func (p *Platform) extractQuotedMessageText(msg *repliedMessage) (text string, placeholder string) {
	if msg == nil {
		return "", ""
	}
	switch msg.MsgType {
	case "text":
		return p.extractQuotedTextMessageText(msg.Content), ""
	case "interactiveCard":
		return p.extractInteractiveCardQuotedText(msg.Content), ""
	default:
		return "", p.quotedPlaceholder(msg)
	}
}

// quotedAudioText returns DingTalk's speech-to-text transcript embedded in a
// quoted audio message. The audio itself is not downloaded: the transcript is
// enough context for the agent.
func (p *Platform) quotedAudioText(msg *repliedMessage) string {
	if msg == nil {
		return ""
	}
	var payload struct {
		Recognition string `json:"recognition"`
	}
	if err := json.Unmarshal(msg.Content, &payload); err != nil {
		return ""
	}
	return strings.TrimSpace(payload.Recognition)
}

// extractQuotedLocation parses the coordinates embedded in a quoted location
// message. It returns nil when the payload is malformed or lacks either
// coordinate.
func (p *Platform) extractQuotedLocation(msg *repliedMessage) *core.LocationAttachment {
	if msg == nil {
		return nil
	}
	var payload struct {
		Latitude  *float64 `json:"latitude"`
		Longitude *float64 `json:"longitude"`
	}
	if err := json.Unmarshal(msg.Content, &payload); err != nil {
		return nil
	}
	if payload.Latitude == nil || payload.Longitude == nil {
		return nil
	}
	return &core.LocationAttachment{
		Latitude:  *payload.Latitude,
		Longitude: *payload.Longitude,
	}
}

func (p *Platform) extractQuotedTextMessageText(raw json.RawMessage) string {
	var repliedContent repliedTextContent
	if err := json.Unmarshal(raw, &repliedContent); err != nil {
		slog.Debug("dingtalk: failed to parse replied message content", "error", err)
		return ""
	}
	return repliedContent.Text
}

func (p *Platform) extractInteractiveCardQuotedText(raw json.RawMessage) string {
	var payload any
	if err := json.Unmarshal(raw, &payload); err != nil {
		slog.Debug("dingtalk: failed to parse quoted interactiveCard content", "error", err)
		return ""
	}
	// Newer card layouts carry the body as cardContent[].children[].value,
	// which the cardParamMap-oriented extractor below does not recognize.
	if text := extractCardContentText(payload); text != "" {
		return normalizeQuotedMessageText(text)
	}
	text := p.extractInteractiveCardTextValue(payload, 0)
	if text == "" {
		slog.Debug("dingtalk: quoted interactiveCard content has no extractable text")
	}
	return normalizeQuotedMessageText(text)
}

// extractCardContentText collects text from the cardContent[].children[] layout
// DingTalk uses for interactive cards, where each leaf is {elementType, value}.
// The generic extractor only understands cardParamMap-style payloads, so cards
// in this layout previously degraded to the [interactiveCard] placeholder.
func extractCardContentText(value any) string {
	var parts []string
	var walk func(v any, depth int)
	walk = func(v any, depth int) {
		if depth > 6 {
			return
		}
		switch t := v.(type) {
		case []any:
			for _, item := range t {
				walk(item, depth+1)
			}
		case map[string]any:
			if child, ok := t["cardContent"]; ok {
				walk(child, depth+1)
			}
			if child, ok := t["children"]; ok {
				walk(child, depth+1)
			}
			if s, ok := t["value"].(string); ok {
				s = strings.TrimSpace(s)
				// DingTalk renders some rich-text fragments as UNKNOWN children
				// whose value is an embedded JSON blob. Recover the readable text
				// instead of dumping raw JSON into the quote line.
				if et, _ := t["elementType"].(string); strings.EqualFold(et, "unknown") {
					s = embeddedCardValueText(s)
				}
				if s != "" {
					parts = append(parts, s)
				}
			}
		case string:
			if decoded, ok := decodeJSONObjectOrArray(t); ok {
				walk(decoded, depth+1)
			}
		}
	}
	walk(value, 0)
	return strings.Join(parts, "\n")
}

// embeddedCardValueText recovers readable text from a card child whose value is
// an embedded JSON document (DingTalk marks these children elementType=UNKNOWN).
// It returns "" when the document carries no text (e.g. "{}"), so JSON shells do
// not leak into the quote line.
func embeddedCardValueText(s string) string {
	decoded, ok := decodeJSONObjectOrArray(s)
	if !ok {
		return s
	}
	return strings.Join(collectCardDataText(decoded, 0), "\n")
}

// collectCardDataText walks a decoded card fragment and returns its text
// payloads, preferring the {"data":{"text":...}} shape DingTalk uses for inline
// elements.
func collectCardDataText(v any, depth int) []string {
	if depth > 6 {
		return nil
	}
	var out []string
	switch t := v.(type) {
	case []any:
		for _, item := range t {
			out = append(out, collectCardDataText(item, depth+1)...)
		}
	case map[string]any:
		if data, ok := t["data"].(map[string]any); ok {
			if s, ok := data["text"].(string); ok {
				if s = strings.TrimSpace(s); s != "" {
					out = append(out, s)
				}
			}
		}
		for _, key := range []string{"content", "children"} {
			if child, ok := t[key]; ok {
				out = append(out, collectCardDataText(child, depth+1)...)
			}
		}
	}
	return out
}

func (p *Platform) extractInteractiveCardTextValue(value any, depth int) string {
	if depth > 4 {
		return ""
	}

	switch v := value.(type) {
	case string:
		decoded, ok := decodeJSONObjectOrArray(v)
		if !ok {
			return ""
		}
		return p.extractInteractiveCardTextValue(decoded, depth+1)
	case map[string]any:
		for _, key := range p.interactiveCardTemplateKeys() {
			if text := p.extractInteractiveCardPath(v, depth, "cardData", "cardParamMap", key); text != "" {
				return text
			}
		}
		for _, key := range p.interactiveCardTemplateKeys() {
			if text := p.extractInteractiveCardPath(v, depth, "cardParamMap", key); text != "" {
				return text
			}
		}
		for _, key := range p.interactiveCardTopLevelKeys() {
			if text := p.extractInteractiveCardPath(v, depth, key); text != "" {
				return text
			}
		}
	case []any:
		for _, item := range v {
			if text := p.extractInteractiveCardTextValue(item, depth+1); text != "" {
				return text
			}
		}
	}
	return ""
}

func (p *Platform) extractInteractiveCardPath(root map[string]any, depth int, path ...string) string {
	var current any = root
	for _, part := range path {
		m, ok := mapFromJSONValue(current)
		if !ok {
			return ""
		}
		next, ok := m[part]
		if !ok {
			return ""
		}
		current = next
	}
	return p.extractInteractiveCardLeafText(current, depth+1)
}

func (p *Platform) extractInteractiveCardLeafText(value any, depth int) string {
	if depth > 4 {
		return ""
	}

	switch v := value.(type) {
	case string:
		return strings.TrimSpace(v)
	case map[string]any, []any:
		return p.extractInteractiveCardTextValue(value, depth+1)
	default:
		return ""
	}
}

func (p *Platform) interactiveCardTemplateKeys() []string {
	key := strings.TrimSpace(p.cardTemplateKey)
	if key == "" {
		key = "content"
	}
	if key == "content" {
		return []string{"content"}
	}
	return []string{key, "content"}
}

func (p *Platform) interactiveCardTopLevelKeys() []string {
	return []string{"content", "text", "markdown", "title"}
}

func mapFromJSONValue(value any) (map[string]any, bool) {
	switch v := value.(type) {
	case map[string]any:
		return v, true
	case string:
		decoded, ok := decodeJSONObjectOrArray(v)
		if !ok {
			return nil, false
		}
		m, ok := decoded.(map[string]any)
		return m, ok
	default:
		return nil, false
	}
}

func decodeJSONObjectOrArray(s string) (any, bool) {
	text := strings.TrimSpace(s)
	if text == "" || (!strings.HasPrefix(text, "{") && !strings.HasPrefix(text, "[")) {
		return nil, false
	}
	var decoded any
	if err := json.Unmarshal([]byte(text), &decoded); err != nil {
		return nil, false
	}
	return decoded, true
}

// quotedPlaceholderTokens are the attachment placeholders that truncation
// must never split in half.
var quotedPlaceholderTokens = []string{"[图]", "[文件]", "[语音]", "[视频]"}

// truncateQuotedText caps s at maxRunes runes. If the cut would land inside an
// attachment placeholder such as "[图]", the text is cut before that
// placeholder instead, so the result never ends with a partial placeholder.
// Unlike normalizeQuotedMessageText, no ellipsis is appended, so the returned
// text is always at most maxRunes runes long.
func truncateQuotedText(s string, maxRunes int) string {
	if maxRunes <= 0 {
		return ""
	}
	runes := []rune(s)
	if len(runes) <= maxRunes {
		return s
	}

	cut := maxRunes
	for _, token := range quotedPlaceholderTokens {
		placeholder := []rune(token)
		for i := 0; i+len(placeholder) <= len(runes); i++ {
			if string(runes[i:i+len(placeholder)]) != token {
				continue
			}
			if i < cut && cut < i+len(placeholder) {
				cut = i
			}
			i += len(placeholder) - 1
		}
	}
	return string(runes[:cut])
}

func normalizeQuotedMessageText(s string) string {
	text := strings.TrimSpace(s)
	if text == "" {
		return ""
	}
	runes := []rune(text)
	if len(runes) <= maxQuotedMessageRunes {
		return text
	}
	return string(runes[:maxQuotedMessageRunes]) + "..."
}

var placeholderRe = regexp.MustCompile(`\[(图|文件|语音|视频)\]`)

// numberPlaceholders turns every unnumbered placeholder into a numbered one.
// Each kind has an independent counter, assigned from left to right.
func numberPlaceholders(s string) string {
	counters := map[string]int{}
	return placeholderRe.ReplaceAllStringFunc(s, func(m string) string {
		kind := m[1 : len(m)-1]
		counters[kind]++
		return fmt.Sprintf("[%s%d]", kind, counters[kind])
	})
}

// attachmentNoteKinds drives both the summary order and the placeholder lists
// in buildAttachmentNote.
var attachmentNoteKinds = []struct {
	kind       string
	classifier string
}{
	{"图", "张图片"},
	{"文件", "个文件"},
	{"语音", "段语音"},
	{"视频", "个视频"},
}

// buildAttachmentNote renders the trailing note that tells the model which
// numbered placeholders came from the quote and which from the current
// message. Counts are treated as fully mounted placeholders.
func buildAttachmentNote(quoteCounts, bodyCounts map[string]int) string {
	return buildAttachmentNoteOccurrences(
		countsToOccurrences(quoteCounts),
		countsToOccurrences(bodyCounts),
	)
}

// buildAttachmentNoteOccurrences is the occurrence-aware variant. Placeholder
// numbers are assigned from the full occurrence sequence (failed downloads
// still consume a number), while the summary and the "from quote/body" lists
// only include occurrences that actually mounted an attachment.
func buildAttachmentNoteOccurrences(quoteOccurrences, bodyOccurrences attachmentOccurrences) string {
	var summary []string
	var quoteParts []string
	var bodyParts []string

	for _, entry := range attachmentNoteKinds {
		quote := quoteOccurrences[entry.kind]
		body := bodyOccurrences[entry.kind]

		quoteMounted := countTrue(quote)
		bodyMounted := countTrue(body)
		if quoteMounted+bodyMounted > 0 {
			summary = append(summary, fmt.Sprintf("%d %s", quoteMounted+bodyMounted, entry.classifier))
		}

		number := 1
		for _, mounted := range quote {
			if mounted {
				quoteParts = append(quoteParts, fmt.Sprintf("[%s%d]", entry.kind, number))
			}
			number++
		}
		for _, mounted := range body {
			if mounted {
				bodyParts = append(bodyParts, fmt.Sprintf("[%s%d]", entry.kind, number))
			}
			number++
		}
	}

	if len(summary) == 0 {
		return ""
	}

	var sources []string
	if len(quoteParts) > 0 {
		sources = append(sources, strings.Join(quoteParts, "")+" 来自引用")
	}
	if len(bodyParts) > 0 {
		sources = append(sources, strings.Join(bodyParts, "")+" 来自本条")
	}

	return fmt.Sprintf("（含 %s：%s）", strings.Join(summary, "、"), strings.Join(sources, "；"))
}

func countsToOccurrences(counts map[string]int) attachmentOccurrences {
	occurrences := attachmentOccurrences{}
	for _, entry := range attachmentNoteKinds {
		count := positiveCount(counts, entry.kind)
		if count <= 0 {
			continue
		}
		mounted := make([]bool, count)
		for i := range mounted {
			mounted[i] = true
		}
		occurrences[entry.kind] = mounted
	}
	return occurrences
}

func positiveCount(counts map[string]int, kind string) int {
	if counts == nil {
		return 0
	}
	if n := counts[kind]; n > 0 {
		return n
	}
	return 0
}

func countTrue(values []bool) int {
	count := 0
	for _, value := range values {
		if value {
			count++
		}
	}
	return count
}

// ReconstructReplyCtx implements core.ReplyContextReconstructor.
// Session key format: "dingtalk:{convType}:{conversationId}:{senderStaffId}" or "dingtalk:{convType}:{conversationId}"
// where convType is "g" (group) or "d" (direct/1:1).
func (p *Platform) ReconstructReplyCtx(sessionKey string) (any, error) {
	if !strings.HasPrefix(sessionKey, "dingtalk:") {
		return nil, fmt.Errorf("dingtalk: not a dingtalk session key: %q", sessionKey)
	}

	stripped := strings.TrimPrefix(sessionKey, "dingtalk:")
	parts := strings.SplitN(stripped, ":", 3)

	if len(parts) < 2 {
		return nil, fmt.Errorf("dingtalk: invalid session key format: %q", sessionKey)
	}

	convType := parts[0]
	if convType != "g" && convType != "d" {
		return nil, fmt.Errorf("dingtalk: invalid conversation type %q in session key: %q", convType, sessionKey)
	}

	conversationId := parts[1]
	if conversationId == "" {
		return nil, fmt.Errorf("dingtalk: empty conversationId in session key: %q", sessionKey)
	}

	var senderStaffId string
	if len(parts) > 2 {
		senderStaffId = parts[2]
	}

	return replyContext{
		conversationId: conversationId,
		senderStaffId:  senderStaffId,
		isGroup:        convType == "g",
		proactive:      true,
	}, nil
}

// sendProactiveMessage sends a message using the DingTalk group/direct message API
// instead of the temporary sessionWebhook. This enables cc-connect send, cron,
// webhook, and other proactive messaging features.
func (p *Platform) sendProactiveMessage(ctx context.Context, rc replyContext, content string) error {
	token, err := p.getAccessToken()
	if err != nil {
		return fmt.Errorf("dingtalk: get access token for proactive send: %w", err)
	}

	content = preprocessDingTalkMarkdown(content)

	var apiURL string
	var requestBody map[string]any

	if rc.isGroup && rc.conversationId != "" {
		// Group message via /v1.0/robot/groupMessages/send
		apiURL = "https://api.dingtalk.com/v1.0/robot/groupMessages/send"
		msgParam, _ := json.Marshal(map[string]string{"text": content})
		requestBody = map[string]any{
			"robotCode":          p.robotCode,
			"openConversationId": rc.conversationId,
			"msgKey":             "sampleMarkdown",
			"msgParam":           string(msgParam),
		}
	} else if rc.senderStaffId != "" {
		// Direct message via /v1.0/robot/oToMessages/batchSend
		apiURL = "https://api.dingtalk.com/v1.0/robot/oToMessages/batchSend"
		msgParam, _ := json.Marshal(map[string]string{"title": cardTitleFromContent(content), "text": content})
		requestBody = map[string]any{
			"robotCode": p.robotCode,
			"userIds":   []string{rc.senderStaffId},
			"msgKey":    "sampleMarkdown",
			"msgParam":  string(msgParam),
		}
	} else {
		return fmt.Errorf("dingtalk: proactive send requires conversationId (group) or senderStaffId (direct)")
	}

	body, err := json.Marshal(requestBody)
	if err != nil {
		return fmt.Errorf("dingtalk: marshal proactive message: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, apiURL, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("dingtalk: create proactive request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-acs-dingtalk-access-token", token)

	resp, err := p.httpClient.Do(req)
	if err != nil {
		return fmt.Errorf("dingtalk: proactive send request: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()

	if err := validateSendResponse(resp, true); err != nil {
		return err
	}

	slog.Debug("dingtalk: proactive message sent", "api", apiURL, "status", resp.StatusCode)
	return nil
}

var atUserIDRegexp = regexp.MustCompile(`@(\d{4,})`)

// extractAtUserIds extracts @userId patterns from content for DingTalk's atUserIds field.
// Matches @ followed by numeric DingTalk user IDs (e.g. @194252073827812352).
func extractAtUserIds(content string) []string {
	matches := atUserIDRegexp.FindAllStringSubmatch(content, -1)
	seen := make(map[string]bool)
	var ids []string
	for _, m := range matches {
		if len(m) > 1 && !seen[m[1]] {
			seen[m[1]] = true
			ids = append(ids, m[1])
		}
	}
	return ids
}

// stripLeadingMention removes one leading mention of the sender. It compensates
// for an EXTERNAL component (the ACP filter, acp-filter.js) that injects an
// "@<name>" prefix into agent replies; cc-connect itself never injects mentions
// into reply bodies. Only the exact sender nick or the exact staff-ID mention is
// stripped, so tokens that merely start with "@" — file paths ("@src/main.go"),
// TODO markers ("@TODO:") or salutations ("@Alice") — survive verbatim.
func stripLeadingMention(content, nick, staffID string) string {
	for _, name := range [2]string{nick, staffID} {
		if name == "" {
			continue
		}
		rest, ok := strings.CutPrefix(content, "@"+name)
		if !ok {
			continue
		}
		if rest == "" {
			return ""
		}
		// The mention must end at a word boundary so "@123" cannot match "@1234".
		if c := rest[0]; c == ' ' || c == '\t' || c == '\n' || c == '\r' {
			return strings.TrimLeft(rest, " \t\n\r")
		}
	}
	return content
}

// bypassCardForGroupAt reports whether streaming-card delivery should be skipped
// so a group reply can be sent as a text message with a clickable @-mention.
// When it returns true, CreateStreamingCard reports an error so the engine falls
// back to its normal Send() path, which builds the text @-mention.
func (p *Platform) bypassCardForGroupAt(rc replyContext) bool {
	return p.atGroups && rc.isGroup
}

// mentionText formats reply content for a clickable DingTalk group @-mention.
//
// DingTalk highlights an @ only when the text body contains "@<userId>" AND the
// same id is present in at.atUserIds (text msgtype only — markdown and
// ActionCard render an @ as plain text). The injected "@<nick>" prefix
// (see stripLeadingMention) is dropped first so the mention is not duplicated.
//
// It intentionally strips only ONE leading mention (the externally injected
// one); see extractAtUserIds for full @userId extraction.
func mentionText(content, staffID, nick string) string {
	if staffID == "" {
		return content
	}
	body := stripLeadingMention(content, nick, staffID)
	if strings.TrimSpace(body) == "" {
		return "@" + staffID
	}
	return "@" + staffID + " " + body
}

// preprocessDingTalkMarkdown adapts content for DingTalk's markdown renderer:
//   - Leading spaces → non-breaking spaces (prevents markdown from stripping indentation)
//   - Single \n between non-empty prose lines → trailing two-space forced line break
//   - Code blocks are left untouched
func preprocessDingTalkMarkdown(s string) string {
	lines := strings.Split(s, "\n")
	codeLines := make([]bool, len(lines))
	inCodeBlock := false

	for i, line := range lines {
		trimmed := strings.TrimSpace(line)
		if strings.HasPrefix(trimmed, "```") {
			// Both delimiters belong to the code region, including an
			// indented closing fence. Preserve them verbatim too.
			codeLines[i] = true
			inCodeBlock = !inCodeBlock
			continue
		}
		if inCodeBlock {
			codeLines[i] = true
			continue
		}
		spaceCount := len(line) - len(strings.TrimLeft(line, " "))
		if spaceCount > 0 {
			lines[i] = strings.Repeat("\u00A0", spaceCount) + line[spaceCount:]
		}
	}

	var sb strings.Builder
	for i, line := range lines {
		sb.WriteString(line)
		if i < len(lines)-1 {
			if !codeLines[i] && !codeLines[i+1] && line != "" && lines[i+1] != "" {
				sb.WriteString("  \n")
			} else {
				sb.WriteString("\n")
			}
		}
	}
	return sb.String()
}

// cardTitleFromContent derives a short single-line preview title from message
// content, suitable for the DingTalk chat list and notification previews
// (the `markdown.title` field on sampleMarkdown messages).
//
// Behaviour:
//   - Strips markdown formatting via core.StripMarkdown so titles don't show
//     leftover ** / # / ` markers.
//   - Trims whitespace, takes the first non-empty line, and truncates to
//     cardTitleMaxRunes runes (Chinese / emoji counted as 1 rune each so we
//     never split a multi-byte character mid-codepoint).
//   - Falls back to cardTitleFallback when nothing readable remains — empty
//     input, whitespace-only, pure emoji, or content that strips down to
//     only orphan markdown markers (e.g. "****", "####"). Pure emoji is
//     treated as not-readable on purpose: the user's spec lists emoji-only
//     as a fallback case, and showing a lone 🎉 as a DingTalk chat list
//     preview is usually less helpful than the previous "reply".
//
// Previously both Reply and sendProactiveMessage hardcoded "reply", which
// made every DingTalk chat list entry look identical regardless of what the
// agent actually said (#1269).
func cardTitleFromContent(content string) string {
	if strings.TrimSpace(content) == "" {
		return cardTitleFallback
	}
	stripped := strings.TrimSpace(core.StripMarkdown(content))
	if stripped == "" || !hasReadableChar(stripped) {
		return cardTitleFallback
	}
	if idx := strings.IndexByte(stripped, '\n'); idx >= 0 {
		stripped = strings.TrimSpace(stripped[:idx])
		if stripped == "" || !hasReadableChar(stripped) {
			return cardTitleFallback
		}
	}
	runes := []rune(stripped)
	if len(runes) > cardTitleMaxRunes {
		return string(runes[:cardTitleMaxRunes])
	}
	return stripped
}

// hasReadableChar reports whether s contains at least one letter or digit
// (including CJK ideographs). Used to decide whether a stripped title has
// enough semantic content to show in the chat list — pure markdown markers,
// pure emoji, and pure whitespace are treated as "not readable".
func hasReadableChar(s string) bool {
	for _, r := range s {
		if unicode.IsLetter(r) || unicode.IsDigit(r) {
			return true
		}
	}
	return false
}
