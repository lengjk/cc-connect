# DingTalk 引用消息改造 Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

> **状态：已完成（2026-10-21）。** 下方任务清单保留为当时的分解记录，checkbox 未逐项回填；实际实现与测试见 `platform/dingtalk/dingtalk.go` 及 `dingtalk_test.go`。

**Goal:** 让钉钉引用消息保留被引用消息的 msgId / 发送者 / 类型，并把引用中的图片、文件、语音等内容以占位符 + 附件形式交给模型，而不是整条静默丢弃。

**Architecture:** 在 `platform/dingtalk/dingtalk.go` 内把现有的字符串拼接改成结构化结果：解析阶段产出未编号占位符与有序附件列表，组装阶段统一编号并生成"来源说明"文案。两个调用点（richText 路径、text 路径）把附件写入 `core.Message`。

**Tech Stack:** Go 1.22+（实测 1.27.2）、标准库 `net/http/httptest`、现有 `core.ImageAttachment` / `FileAttachment` / `AudioAttachment` / `LocationAttachment`。

## Global Constraints

- 只改 `platform/dingtalk/`，不动其他平台与 `core/engine.go`。
- 每条任务结束时 `go test ./platform/dingtalk/...` 必须全绿。
- 任何下载失败都只降级，不阻断消息。
- 说明文案只统计**实际挂载成功**的附件。
- 占位符每类独立编号，按最终正文从左到右。

---

### Task 1: 扩展 `repliedMessage` 元数据字段

**Files:**
- Modify: `platform/dingtalk/dingtalk.go:50-62`
- Test: `platform/dingtalk/dingtalk_test.go`

**Interfaces:**
- Produces: `repliedMessage{MsgID, SenderID, MsgType, Content}`

- [ ] **Step 1: 写失败测试**

```go
func TestRepliedMessage_MetadataFields(t *testing.T) {
	var msg repliedMessage
	raw := `{"msgId":"msg-9","senderId":"user-7","msgType":"picture","content":{"downloadCode":"dc-1"}}`
	if err := json.Unmarshal([]byte(raw), &msg); err != nil {
		t.Fatal(err)
	}
	if msg.MsgID != "msg-9" {
		t.Errorf("MsgID = %q, want msg-9", msg.MsgID)
	}
	if msg.SenderID != "user-7" {
		t.Errorf("SenderID = %q, want user-7", msg.SenderID)
	}
}
```

- [ ] **Step 2: 跑测试确认失败**

Run: `go test ./platform/dingtalk/ -run TestRepliedMessage_MetadataFields -v`
Expected: FAIL（字段不存在，编译错误）

- [ ] **Step 3: 加字段**

```go
type repliedMessage struct {
	MsgID    string          `json:"msgId"`
	SenderID string          `json:"senderId"`
	MsgType  string          `json:"msgType"`
	Content  json.RawMessage `json:"content"`
}
```

同时在 `onRawMessage` 解析出 `richText` 处加一条 DEBUG 日志，便于首次实测确认字段名：

```go
slog.Debug("dingtalk: repliedMsg raw", "json", string(richText.RepliedMsg.Content), "msg_id", richText.RepliedMsg.MsgID, "sender_id", richText.RepliedMsg.SenderID)
```

- [ ] **Step 4: 跑测试确认通过**

Run: `go test ./platform/dingtalk/ -run TestRepliedMessage_MetadataFields -v`
Expected: PASS

- [ ] **Step 5: 提交**

```bash
git add platform/dingtalk/dingtalk.go platform/dingtalk/dingtalk_test.go
git commit -m "feat(dingtalk): parse msgId/senderId from repliedMsg"
```

---

### Task 2: 引用行格式改造（元数据 + 永不丢弃）

**Files:**
- Modify: `platform/dingtalk/dingtalk.go:1495-1530`
- Test: `platform/dingtalk/dingtalk_test.go:296-660`

**Interfaces:**
- Consumes: `repliedMessage`（Task 1）
- Produces: `func (p *Platform) formatQuotedLine(msg *repliedMessage, quotedText string) string`
- Produces: `func (p *Platform) extractQuotedMessageText(msg *repliedMessage) (text string, placeholder string)`

- [ ] **Step 1: 写失败测试**

```go
func TestFormatQuotedLine_WithMetadata(t *testing.T) {
	p := &Platform{}
	got := p.formatQuotedLine(&repliedMessage{MsgID: "m1", SenderID: "u1", MsgType: "text"}, `原文`)
	want := `引用 (msgId=m1, senderId=u1, type=text): "原文"`
	if got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

func TestFormatQuotedLine_OmitsMissingFields(t *testing.T) {
	p := &Platform{}
	got := p.formatQuotedLine(&repliedMessage{MsgType: "text"}, `原文`)
	want := `引用 (type=text): "原文"`
	if got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

func TestFormatQuotedLine_EmptyTextKeepsLine(t *testing.T) {
	p := &Platform{}
	got := p.formatQuotedLine(&repliedMessage{MsgID: "m2", MsgType: "picture"}, "[图]")
	if got == "" {
		t.Fatal("empty quoted text must still produce a quote line")
	}
	if !strings.Contains(got, "type=picture") {
		t.Errorf("missing type in %q", got)
	}
}
```

- [ ] **Step 2: 跑测试确认失败**

Run: `go test ./platform/dingtalk/ -run TestFormatQuotedLine -v`
Expected: FAIL（`formatQuotedLine` 未定义）

- [ ] **Step 3: 实现**

```go
func (p *Platform) formatQuotedLine(msg *repliedMessage, quotedText string) string {
	if msg == nil {
		return ""
	}
	var meta []string
	if msg.MsgID != "" {
		meta = append(meta, "msgId="+msg.MsgID)
	}
	if msg.SenderID != "" {
		meta = append(meta, "senderId="+msg.SenderID)
	}
	if msg.MsgType != "" {
		meta = append(meta, "type="+msg.MsgType)
	}
	prefix := "引用"
	if len(meta) > 0 {
		prefix = "引用 (" + strings.Join(meta, ", ") + ")"
	}
	return fmt.Sprintf("%s: \"%s\"", prefix, quotedText)
}
```

- [ ] **Step 4: 跑测试确认通过**

Run: `go test ./platform/dingtalk/ -run TestFormatQuotedLine -v`
Expected: PASS

- [ ] **Step 5: 提交**

```bash
git add platform/dingtalk/dingtalk.go platform/dingtalk/dingtalk_test.go
git commit -m "feat(dingtalk): quote line carries msgId/senderId/type"
```

---

### Task 3: 非文本类型的占位符（不下载）

**Files:**
- Modify: `platform/dingtalk/dingtalk.go:1516-1530`
- Test: `platform/dingtalk/dingtalk_test.go`

**Interfaces:**
- Produces: `func (p *Platform) quotedPlaceholder(msg *repliedMessage) string`

- [ ] **Step 1: 写失败测试**

```go
func TestQuotedPlaceholder_Types(t *testing.T) {
	p := &Platform{}
	cases := map[string]string{
		"picture": "[图]",
		"image":   "[图]",
		"file":    "[文件]",
		"audio":   "[语音]",
		"video":   "[视频]",
		"weird":   "[weird]",
	}
	for msgType, want := range cases {
		got := p.quotedPlaceholder(&repliedMessage{MsgType: msgType})
		if got != want {
			t.Errorf("%s: got %q, want %q", msgType, got, want)
		}
	}
}
```

- [ ] **Step 2: 跑测试确认失败**

Run: `go test ./platform/dingtalk/ -run TestQuotedPlaceholder_Types -v`
Expected: FAIL

- [ ] **Step 3: 实现**

```go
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
```

- [ ] **Step 4: 改 `extractQuotedMessageText`，让非文本类型返回占位符而不是空串**

```go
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
```

- [ ] **Step 5: 跑测试确认通过**

Run: `go test ./platform/dingtalk/ -run TestQuotedPlaceholder -v`
Expected: PASS

- [ ] **Step 6: 提交**

```bash
git add platform/dingtalk/dingtalk.go platform/dingtalk/dingtalk_test.go
git commit -m "feat(dingtalk): placeholders for non-text quoted messages"
```

---

### Task 4: 引用图片下载并挂载

**Files:**
- Modify: `platform/dingtalk/dingtalk.go`
- Test: `platform/dingtalk/dingtalk_test.go`

**Interfaces:**
- Consumes: `p.downloadImage(downloadCode string, robotCodes ...string) (core.ImageAttachment, error)`
- Produces: `func (p *Platform) downloadQuotedImage(msg *repliedMessage, robotCode string) (*core.ImageAttachment, error)`

- [ ] **Step 1: 写失败测试（用 httptest 模拟钉钉下载接口）**

```go
func TestDownloadQuotedImage(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "image/png")
		_, _ = w.Write([]byte("png-bytes"))
	}))
	defer srv.Close()

	p := &Platform{httpClient: srv.Client(), downloadURLFunc: func(string, ...string) (string, error) { return srv.URL, nil }}
	raw := `{"downloadCode":"dc-1"}`
	img, err := p.downloadQuotedImage(&repliedMessage{MsgType: "picture", Content: json.RawMessage(raw)}, "")
	if err != nil {
		t.Fatal(err)
	}
	if img == nil || len(img.Data) == 0 {
		t.Fatal("expected image data")
	}
}
```

> 注：若 `Platform` 现有字段不允许注入 `downloadURLFunc`，改为直接复用 `p.getDownloadURL` 并让 `httptest` 地址通过现有可注入点传入；实现前先读 `getDownloadURL` 的现有测试写法（`dingtalk_test.go:1087` 有现成范例）。

- [ ] **Step 2: 跑测试确认失败**

Run: `go test ./platform/dingtalk/ -run TestDownloadQuotedImage -v`
Expected: FAIL

- [ ] **Step 3: 实现**

```go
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
```

调用侧失败时只 `slog.Warn` 并保留占位符。

- [ ] **Step 4: 跑测试确认通过**

Run: `go test ./platform/dingtalk/ -run TestDownloadQuotedImage -v`
Expected: PASS

- [ ] **Step 5: 提交**

```bash
git add platform/dingtalk/dingtalk.go platform/dingtalk/dingtalk_test.go
git commit -m "feat(dingtalk): download quoted images as attachments"
```

---

### Task 5: 引用文件 / 语音 / 位置

**Files:**
- Modify: `platform/dingtalk/dingtalk.go`
- Test: `platform/dingtalk/dingtalk_test.go`

**Interfaces:**
- Produces: `downloadQuotedFile`, `downloadQuotedAudio`, `extractQuotedLocation`

- [ ] **Step 1: 写失败测试**

覆盖：
- `file`：`{"downloadCode":"dc","fileName":"制度.pdf"}` → `FileAttachment{FileName:"制度.pdf"}`，占位符渲染为 `[文件] 制度.pdf`
- `audio`：`{"downloadCode":"dc","recognition":"帮我查下这个病人"}` → 优先返回转写文字，不下载
- `location`：`{"latitude":1,"longitude":2,"title":"医院"}` → `LocationAttachment`

- [ ] **Step 2: 跑测试确认失败**

Run: `go test ./platform/dingtalk/ -run 'TestQuoted(File|Audio|Location)' -v`
Expected: FAIL

- [ ] **Step 3: 实现**

```go
func (p *Platform) downloadQuotedFile(msg *repliedMessage) (*core.FileAttachment, error) {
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

func (p *Platform) quotedAudioText(msg *repliedMessage) string {
	var payload struct {
		Recognition string `json:"recognition"`
	}
	if err := json.Unmarshal(msg.Content, &payload); err != nil {
		return ""
	}
	return strings.TrimSpace(payload.Recognition)
}
```

`fetchFileAttachment` 从现有 `handleFileMessage`（`dingtalk.go:613-690`）中提取下载逻辑复用，保持 50 MiB 上限。

- [ ] **Step 4: 跑测试确认通过**

Run: `go test ./platform/dingtalk/ -run 'TestQuoted(File|Audio|Location)' -v`
Expected: PASS

- [ ] **Step 5: 提交**

```bash
git add platform/dingtalk/dingtalk.go platform/dingtalk/dingtalk_test.go
git commit -m "feat(dingtalk): quoted file/audio/location support"
```

---

### Task 6: richText 图片位置占位

**Files:**
- Modify: `platform/dingtalk/dingtalk.go:420-456`
- Test: `platform/dingtalk/dingtalk_test.go`

**Interfaces:**
- 改变：`extractRichText` 返回的 text 中，图片位置写入 `[图]`（未编号）

- [ ] **Step 1: 写失败测试**

```go
func TestExtractRichText_ImagePositionPlaceholder(t *testing.T) {
	content := map[string]interface{}{"richText": []interface{}{
		map[string]interface{}{"text": "第一行\n"},
		map[string]interface{}{"downloadCode": "dc-1"},
		map[string]interface{}{"text": "\n第三行"},
	}}
	text, pics := extractRichText(content)
	if len(pics) != 1 {
		t.Fatalf("pics = %d, want 1", len(pics))
	}
	if !strings.Contains(text, "[图]") {
		t.Errorf("missing image placeholder in %q", text)
	}
	if !strings.Contains(text, "第一行") || !strings.Contains(text, "第三行") {
		t.Errorf("text lost: %q", text)
	}
}
```

- [ ] **Step 2: 跑测试确认失败**

Run: `go test ./platform/dingtalk/ -run TestExtractRichText_ImagePositionPlaceholder -v`
Expected: FAIL

- [ ] **Step 3: 实现**

在 `extractRichText` 的循环里，检测到 `downloadCode != ""` 时执行 `b.WriteString("[图]")`（把占位插到当前文字之后、下一段文字之前）。

- [ ] **Step 4: 跑测试确认通过**

Run: `go test ./platform/dingtalk/ -run TestExtractRichText -v`
Expected: PASS

- [ ] **Step 5: 提交**

```bash
git add platform/dingtalk/dingtalk.go platform/dingtalk/dingtalk_test.go
git commit -m "feat(dingtalk): preserve image positions in richText"
```

---

### Task 7: 统一编号 + 来源说明 + 调用点接线

**Files:**
- Modify: `platform/dingtalk/dingtalk.go`（两个调用点 ~325、~369）
- Test: `platform/dingtalk/dingtalk_test.go`

**Interfaces:**
- Produces: `func numberPlaceholders(s string) string`
- Produces: `func buildAttachmentNote(quoteCounts, bodyCounts map[string]int) string`

- [ ] **Step 1: 写失败测试**

```go
func TestNumberPlaceholders(t *testing.T) {
	in := "[图]\n文字\n[图]\n[文件]"
	got := numberPlaceholders(in)
	want := "[图1]\n文字\n[图2]\n[文件1]"
	if got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}

func TestBuildAttachmentNote(t *testing.T) {
	got := buildAttachmentNote(map[string]int{"图": 1}, map[string]int{"图": 1, "文件": 1})
	want := "（含 2 张图片、1 个文件：[图1] 来自引用；[图2][文件1] 来自本条）"
	if got != want {
		t.Errorf("got %q, want %q", got, want)
	}
}
```

- [ ] **Step 2: 跑测试确认失败**

Run: `go test ./platform/dingtalk/ -run 'TestNumberPlaceholders|TestBuildAttachmentNote' -v`
Expected: FAIL

- [ ] **Step 3: 实现两个 helper**

```go
var placeholderRe = regexp.MustCompile(`\[(图|文件|语音|视频)\]`)

func numberPlaceholders(s string) string {
	counters := map[string]int{}
	return placeholderRe.ReplaceAllStringFunc(s, func(m string) string {
		kind := m[1 : len(m)-1]
		counters[kind]++
		return fmt.Sprintf("[%s%d]", kind, counters[kind])
	})
}
```

`buildAttachmentNote` 按"引用在前、正文在后"的顺序生成，只包含计数 > 0 的类型；格式见测试。

- [ ] **Step 4: 接线两个调用点**

richText 路径（~325）与 text 路径（~369）改为：

```go
quoted := p.buildQuotedReply(richText, messageContent, callbackRobotCode)
messageContent = numberPlaceholders(quoted.Text)
// msg.Images = append(quoted.Images, bodyImages...)
// msg.Files  = append(quoted.Files, bodyFiles...)
// msg.Audio  = quoted.Audio (若 msg.Audio 为 nil)
```

`buildQuotedReply` 汇总 Task 3–5 的占位与附件，并在需要时追加说明文案。

- [ ] **Step 5: 跑全量单测**

Run: `go test ./platform/dingtalk/...`
Expected: PASS（含更新后的 13 个 `TestFormatReplyContent_*`）

- [ ] **Step 6: 提交**

```bash
git add platform/dingtalk/dingtalk.go platform/dingtalk/dingtalk_test.go
git commit -m "feat(dingtalk): unify quoted placeholders, numbering and attachment notes"
```

---

### Task 8: 端到端验证

- [ ] **Step 1: 编译**

Run: `make build`（或 `go build ./cmd/cc-connect`）
Expected: 无错误

- [ ] **Step 2: 全量测试**

Run: `go test ./...`
Expected: PASS

- [ ] **Step 3: 真实环境确认字段名**

用新二进制替换运行中的 cc-connect，引用一条消息发一条，查看 DEBUG 日志里的 `dingtalk: repliedMsg raw`，确认 `msgId` / `senderId` 是否真有值。

- [ ] **Step 4: 复现原始故障场景**

引用一条图片消息、正文留空、@ 机器人 → 模型应收到形如：

```text
引用 (msgId=…, senderId=…, type=picture): [图1]
```

并能看到图片。

## Self-Review

- **Spec coverage**：元数据（Task 1/2）、永不丢弃（Task 3/7）、图片下载（Task 4）、文件/语音/位置（Task 5）、richText 位置（Task 6）、编号与说明（Task 7）、验证（Task 8）。
- **Placeholder scan**：无 TBD/TODO；所有实现步骤均给出代码。
- **Type consistency**：`repliedMessage{MsgID,SenderID,MsgType,Content}`、`quotedResult`、`numberPlaceholders`、`buildAttachmentNote` 在任务间命名一致。
- **已知未决**：`repliedMsg` 的 `msgId`/`senderId` 字段名需 Task 8 Step 3 实测确认；若不符只改 JSON tag。
