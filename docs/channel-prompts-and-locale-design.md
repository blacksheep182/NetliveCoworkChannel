# Channel 操作引导与中英文适配方案

本文记录 Channel（尤其是 WeLink 聊天入口）的分步操作提示规范、中英文双语适配实现，以及面向 CoWork 桌面端的语言偏好同步接口方案。

## 1. 背景与问题

1. **缺少分步操作引导**：用户未按 `/workspaces` → `/workspace` → `/list` → `/use`（或 `/new`）顺序操作时，原有错误提示直接返回 `no target selected for this scope; use /use or pass an explicit target`，未给出前置步骤，且暴露了 `targetRef`、`sessionWorkspaceRef`、`taskRef`、`scope` 等内部术语。
2. **提示与实际校验不一致**：`/workspace` 选完后和斜杠菜单只提示“发送 `/new` 新建会话”，未说明必须附带首条消息；`/status` 在 WeLink 适配器中缺少 `OperationResult.SessionGet` 渲染分支，返回“操作已完成。”；没有 `/help` 命令。
3. **缺少中英文语言设置**：WeLink `@wecode/bridge-runtime-sdk` 的 `listSlashCommands`、`createSession`、`runMessage` 等回调入参不包含客户端语言字段，需要由 Channel 服务端维护用户级语言偏好，并支持聊天内切换和 CoWork 桌面端同步。

---

## 2. 分步操作引导规范

### 2.1 状态感知提示

L2 根据当前 `scope` 的导航绑定状态 `(sessionWorkspaceRef, targetRef)` 区分引导：

| 当前状态 | 触发动作 | 引导内容（中 / 英） |
| --- | --- | --- |
| 未选工作区、未选会话 | 直接发消息、`/status`、`/resume`、`/approve`、`/reject`、`/answer` | 完整 3 步引导：`1. /workspaces` → `2. /workspace 序号` → `3. /list 和 /use 序号` 或 `/new 首条消息`（附 `/help`、`/lang` 提示） |
| 已选工作区、未选会话 | 直接发消息、`/status`、`/resume`、`/approve`、`/reject`、`/answer` | 下一步引导：`1. /list` → `2. /use 序号`，或直接 `/new 首条消息`（不再重复要求选工作区） |
| 未选工作区 | `/new ...` | 引导先 `/workspaces` → `/workspace 序号` → `/new 首条消息` |
| 已选工作区 | `/new`（无首条消息） | 明确提示在 `/new` 后附带首条消息（如 `/new 帮我整理今天的任务`） |
| 未选工作区 | `/use`（空参数或序号无效） | 完整 4 步引导（`/workspaces` → `/workspace` → `/list` → `/use`） |
| 已选工作区 | `/use`（空参数或序号无效） | 提示先 `/list` 再 `/use 序号` |
| 任意 | `/workspace`（空参数或序号无效） | 提示先 `/workspaces` 再 `/workspace 序号` |
| 任意 | 跨工作区 `/use` | 提示先 `/workspaces` 和 `/workspace 序号` 切换工作区，再 `/list` 和 `/use 序号` |

### 2.2 命令成功回显闭环

- `/workspaces`：列出编号及 `[本地]`/`[云端]`（英文 `[Local]`/`[Cloud]`），尾部提示 `下一步：发送 /workspace 1 选择工作区。`
- `/workspace <n>`：回显已选工作区，尾部提示下一步可 `/list` + `/use 序号` 或 `/new 首条消息`。
- `/list`：有会话时尾部提示 `下一步：发送 /use 1 切换目标会话。`；空列表时提示 `/new 首条消息`、`/workspaces` 切换工作区或在 CoWork 中授权。
- `/use <n>`：回显已切换会话并提示可直接发送消息。
- `/status`：渲染 `OperationResult.SessionGet`，展示当前工作区、会话名、执行状态（中断时提示 `/resume`）及待处理事项数。
- `/help`：输出完整分步指引与全部可用命令，不暴露任何内部引用名。

---

## 3. 中英文语言适配设计

### 3.1 语言枚举与文案目录

- `channel-contract` 新增 `ChannelLocale`（`zh` / `en`，支持解析 `zh-CN`、`en-US`、`中文`、`english` 等常见输入）和 `ChannelMessages` 双语文案目录。
- `PlainTextRenderer` 与 `ChannelDelivery.CompletionReceipt` 新增带 `ChannelLocale` 的重载，保留无参/旧签名默认中文以保持向后兼容。
- WeLink L1（`BridgeRuntimeAdapterInstance`）缓存工作区和会话的 `(label, location)` 原始元组，在渲染时按当前语言动态拼接 `[云端]`/`[本地]` 或 `[Cloud]`/`[Local]`，切换语言后缓存展示同步生效。

### 3.2 存储与优先级

- **持久化**：使用 L2 现有通用键值表 `l2_kv_store`（`kind = 'USER_LOCALE'`、`k1 = principalRef`、`payload = 'zh' | 'en'`），无需新增表结构，兼容 SQLite 与 OpenGauss。
- **解析优先级**（`UserLocaleService`）：
  1. 显式保存的用户偏好（通过 `/lang zh|en` 或控制面 `/preferences` 接口设置）；
  2. L1 无发送人上下文时（例如 WeLink `listSlashCommands`），按托管入口所有者（`l2_entry_permissions.owner_principal_ref`）或该入口唯一绑定用户解析；
  3. 服务端默认语言 `channel.default-locale`（环境变量 `CHANNEL_DEFAULT_LOCALE`，默认 `zh`，海外部署可设为 `en`）。

### 3.3 聊天内命令 `/lang` 与 `/help`

- 在 `channel-contract` 中新增本地操作 `command.help`（`CommandHelp`）与 `locale.set`（`LocaleSet`），均由 L2 本地受理，不访问后端。
- 命令语法：
  - `/help`：按用户当前语言返回完整分步指引与命令列表；
  - `/lang`：查看当前语言及切换说明；
  - `/lang zh` / `/lang en`：持久化切换当前用户语言并立即以目标语言回复确认；
  - 已加入 WeLink 斜杠命令菜单（`handleListSlashCommands`）。

---

## 4. CoWork 桌面端语言同步接口方案（`/preferences`）

为使海外用户在英文版 CoWork 桌面端连接 WeLink 后无需手动发送 `/lang en`，Channel 控制面提供用户偏好接口：

### 4.1 接口定义

位置：`CoworkSessionAccessController`（路径前缀 `/api/v1/cowork/session-access/{serviceRef}`）

鉴权方式：与现有 `session-access` 接口完全一致：
- `Authorization: Bearer <serviceToken>`
- `X-Cowork-Delegation: <proof>`
- 可选 `X-Cowork-User-Jwt: <userJwt>`

#### 1) 查询当前用户偏好

- **请求**：`GET /api/v1/cowork/session-access/{serviceRef}/preferences`
- **成功响应（200）**：
  ```json
  {
    "locale": "zh"
  }
  ```

#### 2) 保存当前用户偏好

- **请求**：`POST /api/v1/cowork/session-access/{serviceRef}/preferences`
- **请求体**：
  ```json
  {
    "locale": "en"
  }
  ```
  - `locale` 支持 `"zh"` / `"en"`（兼容 `"zh-CN"`、`"en-US"` 等标准标签，服务端规范化存储为 `"zh"` 或 `"en"`）；非法值返回 `400 INVALID_ARGUMENT`。
- **成功响应（200）**：
  ```json
  {
    "locale": "en"
  }
  ```

### 4.2 桌面端后续接入建议（CoWork Desktop / `NetliveCoworkPy`）

1. **转发路由**：在 `src/netlivecowork/api/channel_management.py` 增加 `GET/POST /api/v1/channel-management/connections/{connection_id}/preferences`，沿用现有 `forward(...)` 转发至 Channel 控制面 `/preferences`。
2. **同步时机**：
   - 用户在桌面端 `i18n.tsx`（`setLang`）切换语言且当前已登录并启用了 Channel 连接时，异步静默调用 `POST .../preferences` 同步 `{ locale: lang }`（失败不阻塞本地 UI 切换）；
   - 用户首次在桌面端点击连接 WeLink（`connectManagedEntry`）时，顺带将当前桌面端 `lang` 同步一次，确保海外用户首次扫码连接后斜杠命令与首条引导即为英文。
3. **与 `/lang` 的协作规则**：
   - `/preferences` 与聊天内 `/lang` 读写同一份 `USER_LOCALE` 存储，以**最近一次显式操作**为准；
   - 若桌面端后续只希望“首次初始化同步、不覆盖用户在 WeLink 手动切换的语言”，可先 `GET .../preferences` 或按需只在用户手动切换桌面语言时 `POST`。
