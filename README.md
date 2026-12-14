# Otter Broker：WebSocket 主題中介

## 主題 Broker（v1）

公開端點為 `wss://broker.qqboxy.com/v1/ws`。只需在 Worker **Secrets** 設定 `BROKER_TOKEN`（至少 24 個 ASCII token 字元，建議 32 個隨機英數字元）。握手帶 `Authorization: Bearer <token>` 與固定 `X-Client-ID`（1–64 個英數、底線或連字號）。同一 Client ID 的新連線會替換舊連線；每個客戶端必須使用不同的值。這是共用憑證的信任模型，不提供客戶端間的存取隔離。不要把 token 交給瀏覽器前端或放在網址，瀏覽器 UI 應透過自己的後端接 broker。

每個文字訊框是一個 JSON 物件。主題比對區分大小寫，使用英數、底線、點、連字號與分隔用的斜線，不提供萬用字元。

| 動作 | 客戶端送出的 JSON | Broker 行為 |
| --- | --- | --- |
| 握手成功 | — | 回 `{"type":"ready"}` |
| 訂閱 | `{"type":"subscribe","topic":"duckfan/power/inTopic"}` | 回 `subscribed`，再推送可補送的歷史及即時訊息。 |
| 發布 | `{"topic":"duckfan/power/inTopic","payload":{"value":1}}` | 接受後回 `published`。不表示裝置已執行，也不保證重複發布會去重。 |
| 接收確認 | `{"type":"ack","topic":"duckfan/power/inTopic","deliveryId":42}` | 推進此 Client ID 在該主題的進度。按接收順序確認；確認某筆也涵蓋該 topic 較早送出的訊息。 |
| 取消訂閱 | `{"type":"unsubscribe","topic":"duckfan/power/inTopic"}` | 回 `unsubscribed`，同時清除該訂閱的進度。 |

Broker 發送的資料訊框為 `{"type":"message","topic":"duckfan/power/inTopic","payload":{"value":1},"deliveryId":42}`。發布和狀態回報都只傳 `topic` 與 `payload`；`deliveryId` 是收到後回 ACK 用的，不需要寫入韌體快閃記憶體，也不需要在重連時重傳。

訂閱第一次只收新訊息。重連時用原有的 Client ID 並重新訂閱，Broker 按儲存的進度補送 **30 秒內未確認**的訊息。期限從 Broker 收下算起，不保留最後一筆供新訂閱者讀取。未確認的訊息可能重送，裝置應用冪等的設定指令（例如設為開，而不是切換）。Broker 不解讀訊息，海獺盒子根據 `duckfan/power/outTopic` 回報更新 UI，撥回畫面不發布新指令。

## 部署與測試

Cloudflare Worker 部署指令：`npx wrangler deploy`。設定 Secret `BROKER_TOKEN` 後即可連線。HTTPS `GET /health` 只確認 Worker 存活，不驗證 WebSocket 握手或裝置狀態。客戶端應驗證 TLS 憑證。

本機測試（Node.js 24、OpenSSL）：`npm ci && npm test`。線上模擬測試：在終端安全載入 `BROKER_TOKEN` 後，執行 `node test/topic-smoke.mjs wss://broker.qqboxy.com/v1/ws`；使用每次新生成的模擬主題，不碰真機。
