# DingTalk 引用消息：保留元数据与非文本内容

日期：2026-10-19
状态：已实现（2026-10-21，分支 `feat/dingtalk-quoted-message`）

## 背景

用户引用一条消息并 @ 机器人时，钉钉回调会在 `text` 对象里带上：

```json
{
  "content": "用户这轮的话",
  "isReplyMsg": true,
  "repliedMsg": { "msgType": "picture", "content": { ... } }
}
```

当前实现在 `platform/dingtalk/dingtalk.go` 里把引用信息拼成一行纯文本：

```go
return fmt.Sprintf("引用: \"%s\"\n\n%s", quotedText, content)
```

存在两个问题。

### 问题 1：元数据全部丢失

`repliedMessage` 结构体只解析了 `msgType` 和 `content`：

```go
type repliedMessage struct {
    MsgType string          `json:"msgType"`
    Content json.RawMessage `json:"content"`
}
```

被引用消息的 **消息 ID** 和 **发送者 ID** 从未进入模型上下文。当多轮对话中出现"引用的是哪条""谁说的"时，模型无从判断。

### 问题 2：非文本引用被整条丢弃

`extractQuotedMessageText` 只支持 `text` 和 `interactiveCard`：

```go
switch msg.MsgType {
case "text":            ...
case "interactiveCard": ...
default:                return ""     // picture / file / audio / richText 全落这里
}
```

`formatReplyContent` 随后丢弃空引用：

```go
quotedText := p.extractQuotedMessageText(richText.RepliedMsg)
if quotedText == "" {
    return content                     // 引用信息消失
}
```

**实际故障链**（用户实测）：引用一张图片、正文为空、直接 @ 机器人 →

1. 钉钉层：图片类型 → `quotedText == ""` → 正文仍是 `""`
2. 引用的图片从未下载，`msg.Images` 为空
3. `core/engine.go:3030` 判定空消息：

```go
if content == "" && msg.ExtraContent == "" &&
   len(msg.Images) == 0 && len(msg.Files) == 0 && msg.Location == nil {
    return                             // 整条消息被丢弃
}
```

4. **模型完全收不到这次请求。**

## 目标

1. 引用信息里带上被引用消息的 **msgId**、**发送者 ID**、**类型**。
2. 只要存在 `repliedMsg`，**永不丢弃引用**；非文本内容用占位符表达，并尽可能把真实内容作为附件提供给模型。
3. 图文混排（文字-图-文字）保留图片位置，用 `[图N]` 占位。

## 非目标

- 不改变其他平台（Feishu/Slack/Telegram 等）的行为。
- 不重构 `core/engine.go` 的空消息判定。
- 不引入视频内容理解能力。

## 设计

### 1. 数据模型

`repliedMessage` 增加两个字段：

```go
type repliedMessage struct {
    MsgID    string          `json:"msgId"`      // 新增，字段名待真实报文验证
    SenderID string          `json:"senderId"`   // 新增，字段名待真实报文验证
    MsgType  string          `json:"msgType"`
    Content  json.RawMessage `json:"content"`
}
```

> **风险**：钉钉 `repliedMsg` 的字段名目前只有推断，仓库和 SDK 均无样本。实现时同时加一条 DEBUG 日志打印原始 `repliedMsg` JSON，首次真实使用即可确认。若字段名不符，值为空，格式化时自动省略该段，不影响其余功能。

### 2. 统一占位符

| 钉钉 msgType | 占位符 | 附件目标 | 备注 |
|---|---|---|---|
| `text` | 原文 | — | |
| `picture` / `image` | `[图N]` | `msg.Images` | |
| `file` | `[文件N] 文件名` | `msg.Files` | 单文件上限 50 MiB（沿用现有约束） |
| `audio` | `[语音N]` + 转写文字 | `msg.Audio` | **优先使用钉钉的 `recognition` 转写文字** |
| `richText` | 片段展开，文字 + `[图N]` | `msg.Images` | |
| `video` | `[视频N]` | 不下载 | 无附件槽位，且模型无法处理视频 |
| `location` | `[位置]` | `msg.Location` | |
| 未知 | `[<msgType>]` | — | 至少保证不丢 |

### 3. 编号与顺序

- **每类独立编号**：`[图1]`、`[文件1]`、`[语音1]`。
- 编号按**最终正文从左到右**的出现顺序分配。
- `msg.Images` / `msg.Files` 的数组顺序**与编号严格一致**。

实现上分两阶段，避免"引用图"和"正文图"撞号：

```
① 解析阶段：占位先写为不编号的 [图]，各自维护有序附件列表
② 组装阶段：引用文本 + 正文文本拼好后，统一从左到右编号
③ 附件顺序：按同一遍历顺序生成 msg.Images / msg.Files
```

### 4. 输出格式

引用单张图片、正文为空：

```text
引用 (msgId=msg-2, senderId=user-1, type=picture): [图1]

（含 1 张图片：[图1] 来自引用）
```

引用图文混排 + 正文另带图片：

```text
引用 (msgId=msg-9, senderId=user-1, type=richText): "第一段
[图1]
第二段"

本条正文
[图2]

（含 2 张图片：[图1] 来自引用；[图2] 来自本条）
```

引用语音（优先转写文字）：

```text
引用 (msgId=msg-4, senderId=user-1, type=audio): "帮我查下这个病人"
```

元数据缺失时自动省略该段，不输出 `msgId=` 之类空壳：

```text
引用 (type=text): "原文"
```

### 5. 附件说明文案

- 统一放在**消息末尾**。
- 只统计**实际成功挂载**的附件；下载失败的不计入。
- 格式：`（含 <数量与类型>：<占位符> 来自引用/本条）`

示例：

```text
（含 1 张图片、1 个文件：[图1] 来自引用；[文件1] 来自本条）
```

### 6. 空引用与截断

- **只要 `RepliedMsg != nil` 就输出引用行**，即使提取文本为空。这是修复"图片引用导致消息被丢弃"的关键。
- 引用正文超过 `maxQuotedMessageRunes`（4000）时，**截断正文，保留元数据与占位符**。

### 7. 失败降级

| 情况 | 行为 |
|---|---|
| 图片下载失败 | 保留 `[图N]` 占位，WARN 日志，不计入附件说明 |
| 文件下载失败 / 超过 50 MiB | 保留 `[文件N] 文件名` 占位，不计入附件说明 |
| 元数据字段缺失 | 省略对应片段 |
| 未知 msgType | 输出 `[<msgType>]`，不阻断消息 |
| 引用文本超长 | 截断正文，保留元数据 |

## 改动点

| 文件 | 改动 |
|---|---|
| `platform/dingtalk/dingtalk.go` | `repliedMessage` 加字段；`extractRichText` 输出位置占位；新增 `formatReplyContent` 返回结构化结果（文本 + 图片 + 文件 + 音频）；两个调用点（richText 路径 ~325、文本路径 ~369）把附件写入 `core.Message` |
| `platform/dingtalk/dingtalk_test.go` | 更新 `TestFormatReplyContent_EmptyQuotedText`（由"跳过"改为"保留引用行"）；新增图片/文件/语音/richText/字段缺失/超长截断用例 |

### 函数签名

```go
type quotedResult struct {
    Text     string
    Images   []core.ImageAttachment
    Files    []core.FileAttachment
    Audio    *core.AudioAttachment
    Location *core.LocationAttachment
}

func (p *Platform) formatReplyContent(
    richText *richTextContent,
    fallback string,
    robotCode string,
) quotedResult
```

## 测试计划

1. **回归**：引用文本消息的输出格式保持向后兼容（现有用例调整后通过）。
2. **空引用**：`msgType=picture` + 空正文 → 输出非空引用行，且 `engine.go:3030` 不再丢弃。
3. **元数据**：msgId/senderId 存在时出现在引用行；缺失时省略。
4. **多图混排**：引用 1 图 + 正文 1 图 → 编号 `[图1]`/`[图2]`，`msg.Images` 顺序一致。
5. **文件/语音**：占位、文件名、转写文字正确。
6. **失败降级**：模拟下载失败，验证占位保留且说明文案不谎报。
7. **截断**：超 4000 字符只截断正文，元数据保留。

## 风险与未决

1. ~~**`repliedMsg` 字段名未经实测**~~ 已实测（2026-10-21）：钉钉实际下发 `createdAt / msgId / msgType / senderId` 四个字段，**没有** `senderStaffId` 或 `openDingTalkId`。因此引用行只能显示加密的 `senderId`；数字工号的解析留给 agent 层（按 `msgId` 反查）。
2. **多模态输入不保留图文交错位置**：图片作为一批先于文本传入。编号说明是模型区分图片的唯一依据，文案必须准确。
3. **引用图片/文件会引入额外网络请求**，可能延迟响应。缓解：失败快速降级，不阻断消息。
4. `msg.Audio` 是单槽位；若正文和引用同时有语音，引用语音只能保留转写文字，不再附加音频文件。
