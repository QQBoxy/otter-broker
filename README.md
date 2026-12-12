# Otter Broker

獨立 MQTT 3.1.1 over WSS 原型，使用 Cloudflare Worker 與 SQLite Durable Object。不依賴外部 MQTT broker，不包含發布端前端或設備韌體。

## 本機測試

Node.js 24 與 OpenSSL：`npm ci && npm test`。測試在本機迴路執行，使用假設備、假帳密和臨時憑證。

## Cloudflare 部署

1. 在 repo 根目錄執行 `npm ci`、`npx wrangler login`、`npx wrangler deploy`。這會建立獨立的 `otter-broker` Worker；Durable Object 由 Wrangler 設定及 migration 建立。
2. 在 Worker 的 Settings → Variables and Secrets 設定 `FAN_USER`、`FAN_SECRET`、`PUBLISH_TOKEN`、`BROKER_TOPIC`，或逐一用 `npx wrangler secret put <NAME>`。設備密碼與發布權杖用不同的高強度隨機值。不要將實際設定提交到 Git。
3. 在 Settings → Domains & Routes 新增專用 Custom Domain，再用 `wss://你的-broker-網域/mqtt` 測試。先用測試設備，勿直接接實體負載。

如要 GitHub 自動部署，從 Cloudflare 建立 Worker 時選 Import a repository，選本 repo，部署指令使用 `npx wrangler deploy`。秘密只在 Cloudflare 設定，不放 GitHub。

## 原型介面

- `GET /mqtt`：MQTT 3.1.1、subprotocol `mqtt`，需 Clean Session 和 MQTT 帳密。設備只能訂閱 `BROKER_TOPIC` 所指定的精確 topic，QoS 0；設備不能發布。
- `POST /publish`：發布端後端以 `Authorization: Bearer <PUBLISH_TOKEN>`、`X-MQTT-Topic`、`X-Fan-Command: 1`（開）或 `0`（關）發布。回傳的 `sent` 是送到的在線連線數，不代表設備已執行；無在線訂閱者回 409，不排隊。
- `GET /health`：只檢查程序存活，不代表設備在線。未設定必要變數時，MQTT 和發布入口回 503。

這是可行性原型，不是通用 broker。未含 QoS 1/2、retained、離線工作階段、Last Will、完整 keepalive 逾時、執行回報、正式流量防護。Cloudflare 線上休眠／喚醒與實體設備仍需驗證。
