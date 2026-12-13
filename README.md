# Otter Broker：裝置訊息中介

Cloudflare Worker 提供 HTTPS 指令與回報，以及供後端即時接收事件的 WebSocket。兩種入口共用同一個裝置路由與事件序列：每個裝置 ID 對應獨立的 SQLite Durable Object。舊 MQTT 路由已移除；舊 Durable Object binding 與 migration 保留，新資料走新的物件 ID，不讀寫既有 MQTT 狀態。

## 身分與設定

在部署環境的 Worker Secrets 設 `BACKEND_TOKEN`、`DEVICE_TOKENS_JSON`。後者是一個裝置 ID 到 token 的 JSON 字典，例如 `{"A":"<裝置 A 的 token>","B":"<裝置 B 的 token>"}`。每組 token 都要不同，建議使用至少 32 個隨機英數字元。不把實際 token 放進 Git。正式和測試環境分開用不同的 token。設定有重複 token 或格式錯誤時，受保護路由會回 `503 auth_not_configured`。

所有受保護路由都使用 `Authorization: Bearer <token>`。後端 token 能操作已登記裝置；裝置 token 只能查自己的待辦、收自己的即時指令、回報自己的指令。即使修改路徑中的裝置 ID，也不會取得其他裝置的權限。ID 與指令類型使用 1–64 個 ASCII 英數、底線或連字號。

### 一次性測試模式（不供正式裝置使用）

僅在尚未設定兩個正式驗證 Secrets、且 Worker 已有 `PASSWORD` 時，才允許以 HMAC 派生後端和兩個固定模擬裝置的獨立憑證。原值本身不是 bearer token；測試模式不接受其他裝置 ID。測試截止為 2026-12-13 11:30（台北時間），到期自動拒絕新請求。正式使用時設定上面的兩個 Secrets，並移除測試用 `PASSWORD`。

## HTTPS API

| 呼叫 | 使用者 | 行為 |
| --- | --- | --- |
| `PUT /devices/:deviceId/commands/:commandId` | 後端 | 排入 `{ "type": "...", "payload": ... }`。後端自行產生唯一 commandId。 |
| `GET /devices/:deviceId/commands` | 該裝置 | 依順序回傳前四筆未回報指令：`{ "commands": [...], "hasMore": false }`。不因讀取而刪除。 |
| `PUT /devices/:deviceId/results/:commandId` | 該裝置 | 回報 `{ "ok": true, "payload": ... }`。即使失敗，也可用 `ok:false` 完成這筆指令。 |
| `GET /devices/:deviceId/results/:commandId` | 後端 | `200` 回 `pending` 或 `reported`；指令查無或結果已過保留期限回 `404`。 |
| `GET /devices/:deviceId/events?after=0` | 後端 | 從游標之後依序回最多 50 筆；用 `nextCursor` 和 `hasMore` 翻頁。 |
| `GET /health` | 任何人 | Worker 存活，不測驗證或裝置狀態。 |

首次成功寫入回 `201`，同一 ID 重送同一份 JSON 回 `200` 和 `duplicate:true`，不重發事件；重送內容不同回 `409 id_conflict`。每台最多 64 筆未回報指令，滿了回 `409 device_queue_full`。每次寫入 JSON 最多 4096 bytes。待回報的指令不受事件歷史淘汰；結果與重試去重只在該筆完成事件仍保留時有效，不可把已使用的 commandId 當新指令 ID。

### 呼叫範例

請把 `BASE` 換成你已核對的測試 Worker 網址，先在本機測試。用你自己的方式在終端載入 `BACKEND_TOKEN` 與 `DEVICE_A_TOKEN`，不要把值寫進腳本。

```sh
curl -fsS -X PUT "$BASE/devices/A/commands/fan-001" \
  -H "Authorization: Bearer $BACKEND_TOKEN" -H 'Content-Type: application/json' \
  -d '{"type":"set_power","payload":{"on":true}}'
curl -fsS "$BASE/devices/A/commands" -H "Authorization: Bearer $DEVICE_A_TOKEN"
curl -fsS -X PUT "$BASE/devices/A/results/fan-001" \
  -H "Authorization: Bearer $DEVICE_A_TOKEN" -H 'Content-Type: application/json' \
  -d '{"ok":true,"payload":{"applied":true}}'
curl -fsS "$BASE/devices/A/results/fan-001" -H "Authorization: Bearer $BACKEND_TOKEN"
```

## WebSocket 與補收

裝置或後端可用 WebSocket client 連 `wss://<測試網域>/devices/A/stream?after=2`，握手加 `Authorization: Bearer <token>`。一條連線訂閱一台裝置；裝置只看自己的指令事件，後端能看該裝置的指令與回報。裝置看到的游標可能因省略回報而跳號。可在程式中用 `new WebSocket(url, { headers: { Authorization: 'Bearer ' + token } })`（Node 的 `ws` 套件）。原生瀏覽器 WebSocket 不能加該 header，請由後端代收，不把後端 token 放在網址或前端。

- 不帶 `after` 時，只收連線之後的新事件。服務先送例如 `{"type":"ready","after":2,"latestCursor":4}`，接著按升序送指定游標後的保留事件，再接續即時事件。
- 事件格式為 `{"type":"event","event":{"cursor":3,"kind":"command","deviceId":"A","commandId":"fan-001","at":"…","data":{…}}}`。回報的 `kind` 是 `result`。游標按裝置獨立，每個事件處理成功後才保存該游標；斷線重連帶最後處理好的 `after`。若重送，用裝置 ID 加游標去重。不把 `ready.latestCursor` 當作已處理。
- 每台保留最近 256 個事件。太舊時，在升級前回 HTTP `410`，JSON 包含 `error:"cursor_expired"`、`oldestCursor`、`latestCursor` 和 `resumeAfter`。用 `resumeAfter` 重連可取回仍在保留範圍內的全部事件；被淘汰的事件無法補回。後端應記錄缺口，不能把重連當成完整同步。超過最新的游標回 `409 cursor_ahead`。
- 即時串流用 Durable Object 的 WebSocket Hibernation API，不用應用層計時器來保持連線。網路或平台仍可能斷線，client 應實作重連。

## ESP8266 韌體

1. 移除 MQTT 連線與訂閱，保留 Wi‑Fi 初始化、命令對應的 GPIO 動作，以及安全預設狀態。加上 HTTPS client 和 JSON 解析。設定 broker 網域、裝置 ID、該裝置專屬 token，盒子的後端 token 不放進裝置。
2. 用 TLS 驗證伺服器憑證，先校時並準備信任根憑證，不關閉憑證驗證。用有上限的逾時、失敗退避及輪詢頻率；從小 JSON payload 開始測 ESP8266 實際記憶體。
3. 輪詢 `GET /devices/<id>/commands`，依指令 type 與 payload 執行原本的硬體操作，然後用相同 commandId 回報。斷線或回報遺失會再拉到同一筆；保存已執行的 commandId 與結果、重送回報，而不是重做動作。優先採「設為開／關」這種可安全重試的指令，不採「切換」。實體動作與本機記錄不能假設能原子完成，斷電恢復另做真機驗證。

## 本機驗證與部署界線

Node.js 24、OpenSSL：`npm ci && npm test`。測試會起本機 Wrangler 及隔離的 SQLite Durable Object，使用臨時 TLS 憑證與模擬裝置。不連正式站。不會把測試憑證或 token 帶進部署。WebSocket 測試預設閒置至少 35 秒，不送心跳，之後驗證即時收送及斷線補收。

線上驗證只在已授權的網域執行。線上測試程式要求兩個新建、尚無歷史的模擬裝置 ID，不會連實體裝置；測試憑證透過環境傳入，不寫進記錄或程式碼。
