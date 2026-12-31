# xaas-ingress

Worker cửa vào của XaaS Workflows: mọi cách khởi động một run từ bên ngoài đều đi qua đây. Ingress tạo dòng `runs` trong database rồi giao cho runner qua service binding `RUNNER`; runner chạy nó trên Cloudflare Workflows. Kiến trúc: `xaas-workflows/docs/kien-truc-upstash-cloudflare-hono.md`.

| Route | Ai gọi | Xác thực |
| --- | --- | --- |
| `POST /wh/<token>` | Hệ thống bên ngoài, cho trigger loại `webhook` | Token trong URL |
| `POST /internal/triggers/<id>/fire` | QStash Schedule, cho trigger loại `cron` | Chữ ký Upstash (signing keys) |
| `POST /runs` | App `xaas-workflows`, khi người dùng bấm Run | Bearer `INGRESS_API_TOKEN` |

Body của `POST /runs` có thể kèm `test` (`{}` hoặc `{ nodeId, outputRefs }`, `outputRefs[<node>]` là `{ pin: true }` hoặc `{ nodeRunId }` để runner tự đọc output) cùng `workflowVersionId` của bản **nháp**: đó là run thử từ editor (`env` luôn là `staging`, workflow không cần đã publish, không vào Runs, không phát sự kiện).
| `GET /health` | Uptime monitor | Không |

Toàn bộ code nằm trong `src/index.ts`.

## Deploy lên Cloudflare

Thứ tự giữa các Worker: **node → runner → ingress**. Ingress gọi runner qua service binding `RUNNER`, nên deploy runner trước (xem `../runner/README.md`).

### Lần đầu

1. Cài dependency và đăng nhập Cloudflare (một lần cho mỗi máy):

```bash
npm install
```

```bash
npx wrangler login
```

2. Deploy runner trước: ingress gọi nó qua service binding `RUNNER` trong `wrangler.jsonc`, và cả hai phải có cùng `CALLBACK_SIGNING_KEY`.

3. Đặt secret. Mỗi lệnh sẽ hỏi giá trị; nếu Worker chưa tồn tại, wrangler hỏi có tạo không, chọn có.

```bash
npx wrangler secret put DATABASE_URL
```

```bash
npx wrangler secret put QSTASH_TOKEN
```

```bash
npx wrangler secret put QSTASH_CURRENT_SIGNING_KEY
```

```bash
npx wrangler secret put QSTASH_NEXT_SIGNING_KEY
```

```bash
npx wrangler secret put INGRESS_API_TOKEN
```

| Secret | Lấy ở đâu |
| --- | --- |
| `DATABASE_URL` | Connection string của PlanetScale Postgres, cùng database với app và runner; giữ `?sslmode=verify-full`, bỏ `sslrootcert` |
| `QSTASH_TOKEN`, `QSTASH_CURRENT_SIGNING_KEY`, `QSTASH_NEXT_SIGNING_KEY` | Upstash console, mục QStash; cùng tài khoản QStash với runner |
| `INGRESS_API_TOKEN` | Tự sinh một chuỗi ngẫu nhiên dài; đặt cùng giá trị vào `.env` của app |
| `CALLBACK_SIGNING_KEY` | Cùng giá trị với runner: kiểm `callback_url` của node Async (`POST /callbacks/:nodeRunId/:attempt`) |
| `UPSTASH_REDIS_REST_URL`, `UPSTASH_REDIS_REST_TOKEN` | Redis của số dư credit (cột mốc 32), cùng giá trị với app. Số dư ≤ 0 thì không tạo run: trigger, API trả `402 { "status": "rejected", "reason": "credits_exhausted" }`, `POST /runs` trả `402 { "error": "credits_exhausted" }`, scheduled run thành `not_started`. Test trong editor không bị chặn. Thiếu thì không kiểm |
| `QSTASH_URL` (tùy chọn) | Chỉ khi QStash của bạn không ở endpoint mặc định (theo vùng) |
| `QSTASH_MAX_DELAY_DAYS` (tùy chọn, var) | Số ngày tối đa publish trước message của scheduled run (delay dài nhất của gói QStash: Free 7, Pay as you go 365); mặc định 7, xa hơn thì sweep của app publish sau. Cùng giá trị với app |

4. Deploy:

```bash
npm run deploy
```

Wrangler in ra URL của Worker, dạng `https://xaas-ingress.<subdomain>.workers.dev`. Đây là giá trị của `INGRESS_URL`.

5. Nối với app. Trong `.env` của `xaas-workflows`:

- `INGRESS_URL`: URL vừa có. App dùng nó làm đích cho QStash Schedule của các trigger `cron`, và để gọi `POST /runs`.
- `INGRESS_API_TOKEN`: cùng giá trị với secret ở bước 3.

Đổi `INGRESS_URL` sau này thì các schedule đã tạo vẫn trỏ về URL cũ; phải đồng bộ lại từng trigger `cron` (`syncTriggerSchedule` trong app).

### Kiểm tra sau khi deploy

```bash
curl https://xaas-ingress.<subdomain>.workers.dev/health
```

Kết quả mong đợi: `{"ok":true}`.

Chạy thử một workflow qua webhook (token lấy từ cột `webhook_token` của bảng `triggers`, hoặc từ output của script seed):

```bash
curl -X POST https://xaas-ingress.<subdomain>.workers.dev/wh/<token> -H "Content-Type: application/json" -d "{\"text\":\"hello\",\"again\":true}"
```

Kết quả mong đợi: `202` kèm `runId`. Sau vài giây, dòng tương ứng trong bảng `runs` chuyển sang `succeeded`.

| Trả lời | Nghĩa là |
| --- | --- |
| `404 not_found` | Không có trigger `webhook` nào dùng token đó |
| `409 skipped` | Trigger đang tắt, hoặc workflow chưa `active` / chưa có version đã publish |
| `500 could_not_start_run` | Không ghi được database hoặc runner từ chối nhận run; xem log. Thường do thiếu secret hoặc `CALLBACK_SIGNING_KEY` khác với runner |
| `503 api_token_not_configured` (ở `/runs`) | Chưa đặt secret `INGRESS_API_TOKEN` |

Nếu run được tạo nhưng đứng mãi ở `queued`, runner chưa nhận được nó: xem log của ingress và runner.

Mỗi lời gọi runner khi giao run chờ tối đa 8 giây. Không có trả lời thì ingress gọi lại; instance của Cloudflare Workflows có id là id của run, nên một run không bao giờ được khởi động hai lần. Vẫn không có trả lời thì run giữ slot, chưa có `engine_run_id`, và sweep `POST /dispatch-queued` giao lại sau 2 phút. Mọi request (và `email()`) được giữ bằng `waitUntil`, nên caller ngắt kết nối giữa chừng không làm run bị bỏ dở.

### Các lần sau

```bash
npm run typecheck
```

```bash
npm run deploy
```

- Deploy không gây gián đoạn và không ảnh hưởng tới run đang chạy: sau khi giao, run nằm ở runner.
- Secret giữ nguyên qua các lần deploy; chỉ đặt lại khi đổi giá trị.
- Ingress gọi runner ở `/engine/*` (`src/engine.ts`) và `/run/call` (`src/call.ts`). Đổi một route thì deploy runner nhận cả route cũ lẫn mới trước, rồi deploy ingress, sau đó mới bỏ route cũ.

### Quay lại bản trước và xem log

```bash
npx wrangler rollback
```

```bash
npx wrangler tail
```

Log cũng xem được trên dashboard Cloudflare (Workers → xaas-ingress → Observability).

### Tên miền riêng (tùy chọn)

URL webhook là thứ người dùng dán vào hệ thống khác, nên nên dùng tên miền ổn định. Thêm vào `wrangler.jsonc` rồi deploy lại, sau đó cập nhật `INGRESS_URL` trong app:

```jsonc
"routes": [{ "pattern": "hooks.example.com", "custom_domain": true }]
```

## Giới hạn hiện tại

- Webhook chỉ xác thực bằng token trong URL; chưa kiểm tra chữ ký của bên gửi, chưa có rate limit.
- Body phải là JSON object, tối đa 256 KB, và được dùng nguyên làm input của run.
- Chưa có chính sách concurrency của trigger (Skip / Queue / Parallel).

## Chạy ở local

Xem `../README.md`. Tóm tắt: chép `.dev.vars.example` thành `.dev.vars`, điền giá trị, rồi:

```bash
npm run dev
```

Ingress nghe ở cổng 8788.

## Triggers

| Ruta | Dùng cho | Xác thực |
| --- | --- | --- |
| `POST /wh/:token` | Chỉ trigger `webhook`; chạy nền | Token trong URL, cộng cấu hình của trigger: `hmac` (header `X-Xaas-Signature: sha256=<hex>` của body thô, hoặc của `<timestamp>.<body thô>` khi có `X-Xaas-Timestamp`, lệch tối đa 5 phút) hoặc `bearer` |
| `POST /api/:token/start` | Trigger `api`: chạy nền, trả `runId` và `statusUrl` | Như `POST /wh/:token` |
| `POST /api/:token/call` | Trigger `api` có `call_enabled`: chạy ngay trong request, trả kết quả, tối đa 25 giây (`src/call.ts`, cột mốc 29). Cần service binding `RUNNER` và secret `CALLBACK_SIGNING_KEY`; nhận `Idempotency-Key` | Như `POST /wh/:token` |
| `GET /api/:token/runs/:runId` | Trạng thái và kết quả một run của trigger `api` (`?wait=0..30` giữ câu trả lời tới khi run xong) | Như trên; `hmac` ký `<timestamp>.GET.<path>`, `X-Xaas-Timestamp` bắt buộc |
| `POST /api/:token/start` + `X-Xaas-Run-At` | Trigger `api`: lời gọi được kiểm tra rồi giữ lại thành scheduled run, chạy một lần lúc đó (cột mốc 21 của app). `202 { status: "scheduled", scheduledRunId, runAt, statusUrl }` | Như `POST /wh/:token` |
| `GET` / `DELETE /api/:token/scheduled-runs/:id` | Đọc / huỷ scheduled run của trigger `api` đó | Như `GET /api/:token/runs/:runId` (`hmac` ký `<timestamp>.<METHOD>.<path>.`) |
| `POST /internal/triggers/:id/fire` | Schedule QStash của trigger `cron` | Chữ ký Upstash |
| `POST /internal/scheduled-runs/:id/fire` | Message QStash của một scheduled run, tới giờ (app hoặc ingress publish với `notBefore`) | Chữ ký Upstash |
| `POST /internal/events/run-finished` | Runner báo run kết thúc: gửi result callback, chạy run đang chờ slot và bắn trigger `event`. App gửi `{ runId, callbackOnly: true }` khi tự kết thúc run (hủy, sweep run treo). Mọi trường hợp: đánh thức run đang chờ run này (node `core.run_workflow`) và nhờ app hủy các run mà nó đang chờ | Chữ ký Upstash |
| `POST /internal/runs/call-workflow` | Node `core.run_workflow` của runner: tạo run của workflow khác, mỗi attempt một run (`runs.cause_node_run_id`, `cause_attempt`); trả `started` hoặc `refused` kèm mã | HMAC `CALLBACK_SIGNING_KEY`, như `/internal/events/emit` |
| `POST /internal/runs/cancel-called` | Runner báo attempt đã hết Max wait: nhờ app hủy run nó chờ (`<APP_URL>/api/internal/cancel-called-runs`, ký như file API với purpose `cancel-called-runs`) | HMAC `CALLBACK_SIGNING_KEY` |
| `POST /internal/callbacks/deliver` | Một lần POST kết quả của run tới callback URL; trả 502 để QStash thử lại | Chữ ký Upstash |
| `POST /triggers/:id/fire` | "Fire now" từ app | Bearer `INGRESS_API_TOKEN` |
| `POST /runs/:id/stop` | App hủy run: engine không chạy thêm step nào | Bearer `INGRESS_API_TOKEN` |
| `POST /dispatch-queued` | Sweep của app: khởi động run đang xếp hàng khi trigger còn slot, và giao lại cho runner run đã lấy slot hơn 2 phút mà chưa có `engine_run_id` (không khởi động hai lần); kết thúc run mà engine đã dừng; hủy run con mà node `core.run_workflow` không còn chờ | Bearer `INGRESS_API_TOKEN` |
| `POST /runs` | Chạy workflow từ app | Bearer `INGRESS_API_TOKEN` |
| `POST /hooks/telegram/:botId` | Update của bot có connection bật sự kiện (app gọi `setWebhook`) | Header `X-Telegram-Bot-Api-Secret-Token`, so SHA-256 với `connection_subscriptions.secret_hash` |
| `GET /hooks/facebook` | Facebook xác minh webhook của app | `hub.verify_token` = secret `FACEBOOK_WEBHOOK_VERIFY_TOKEN` |
| `POST /hooks/facebook` | Webhook Page: comment, Messenger, Lead Ads | `X-Hub-Signature-256` (HMAC body bằng `FACEBOOK_APP_SECRET`) |
| `GET /v1/folders[/<folder>]`, `GET` / `POST /v1/files/<path>`, `POST /v1/uploads/<id>/complete` | File API (cột mốc 24 của app): liệt kê, đọc (signed URL), upload file của workspace | Key của authentication: bearer hoặc `hmac` ký `<timestamp>.<METHOD>.<path>.<body>` (path, không gồm query) |

### File API (`src/file-api.ts`)

App bên ngoài dùng key của một authentication (không phải `none`) để tới file của workspace. Ingress tìm secret theo key id, kiểm như trigger, áp rate limit của authentication (đếm chung lời gọi trigger và lời gọi file, `callsLastMinute`), ghi `file_api_calls` (kèm `file_access_id` mà app trả trong `X-Xaas-File-Access-Id`), rồi POST lời gọi sang `<APP_URL>/api/internal/file-api` dưới dạng envelope `{ authenticationId, workspaceId, method, path, query, body }`, ký `X-Xaas-Signature: sha256=hex(hmac(INGRESS_API_TOKEN, "file-api.<ts>.<envelope>"))` cùng `X-Xaas-Timestamp` (có `INGRESS_API_TOKEN_NEXT` thì thêm chữ ký thứ hai, cách bằng dấu phẩy). App kiểm folder được cho phép (grant của authentication) và làm phần file; câu trả lời của app (JSON) trả nguyên cho caller, không gọi được app thì `502 app_unavailable`. Byte của file không qua đây: đọc bằng signed URL, upload bằng PUT lên URL presigned rồi `complete`. Cần var `APP_URL` (`wrangler.jsonc`) và migration của cột mốc 24 (bảng `file_api_calls`) trước khi deploy, vì rate limit của trigger cũng đọc bảng này.

### Sự kiện của connection (`src/connection-events.ts`)

Mỗi delivery được chuẩn hóa thành sự kiện (`telegram.message`, `telegram.channel_post`, `telegram.callback_query`, `facebook.comment`, `facebook.message`, `facebook.postback`, `facebook.lead`), ghi `inbound_event_receipts` để delivery gửi lại không chạy trùng, rồi bắn trigger `event` của mọi connection của tài khoản đó đang phát loại sự kiện ấy (`connections.events`; sự kiện do chính tài khoản gửi, `sender.role = self`, chỉ tới connection bật `fromSelf`). Lỗi khi bắn: xóa receipt và trả 500 để dịch vụ gửi lại. Cần thêm secret (cùng giá trị với app):

```bash
npx wrangler secret put FACEBOOK_APP_ID
```

```bash
npx wrangler secret put FACEBOOK_APP_SECRET
```

```bash
npx wrangler secret put FACEBOOK_WEBHOOK_VERIFY_TOKEN
```

Sau khi deploy, trỏ webhook Page của app Facebook về đây một lần, từ thư mục `xaas-workflows`: `npx tsx scripts/setup-facebook-webhook.ts --yes`.

### Email inbox (`src/email-inbox.ts`)

Cột mốc 44 của app. Cloudflare Email Routing của domain `xaas.im` chuyển mọi email (catch-all) tới handler `email()` của Worker này. Ingress tìm connection `provider = 'email-inbox'` có `external_id` là phần trước `@`; không có thì từ chối (`setReject`, server gửi báo lại người gửi), quá 25 MB cũng từ chối. Còn lại: chép email vào `tmp/files/<id>` của bucket `xaas-private` (binding `FILES`), rồi POST `{ connectionId, uploadId, size, envelopeFrom, rcptTo }` sang `<APP_URL>/api/internal/email-inbox`, ký như file API. App lưu email vào Files rồi gọi lại `POST /internal/events/email` (bearer `INGRESS_API_TOKEN`) để chạy trigger `email.received` của inbox, qua `emitConnectionEvent` (khóa `<inbox>:<email>` trong `inbound_event_receipts`). App không trả 2xx thì handler ném lỗi: Cloudflare báo lỗi cho server gửi (thử lại hay không tùy server đó; chưa kiểm chứng).

Bật một lần trên Cloudflare, sau khi đã deploy Worker này (rule chỉ chọn được Worker có handler `email()`): **Compute → Email Service → Email Routing**, domain `xaas.im`, tab **Routing Rules**, **Catch-all** → Action **Send to a Worker** → `xaas-ingress`, bật Active. Catch-all chỉ có trên domain gốc, không có trên subdomain. Rule có địa chỉ cụ thể (`hello@xaas.im`, `privacy@xaas.im`) được ưu tiên và vẫn chạy như cũ; địa chỉ không phải inbox bị Worker từ chối, như trước khi bật. Var tùy chọn `EMAIL_INBOX_DOMAIN` (mặc định `xaas.im`), cùng giá trị với app.

### Kết quả của trigger `api` (`src/results.ts`, `src/callback-target.ts`)

- Câu trả lời 202 có `statusUrl` (`/api/:token/runs/:runId`). `GET` trả `{ runId, no, version, status, env, createdAt, startedAt, finishedAt, output, error, nodes, statusUrl }`; `nodes[]` là các node run đã tới (`{ id, label, type, status, startedAt, finishedAt, error }`, `id` là id của node trong graph của `version`), không có output của node; chỉ run thật của chính trigger đó (run test, run của trigger khác: 404).
- **Result callback** (`triggers.callback_*`): URL mặc định, hoặc header `X-Xaas-Callback-Url` khi origin nằm trong `callback_allowed_origins` (`https://*.host` khớp subdomain). Callback tắt mà gọi có header: `422 callbacks_off`; origin không được phép: `422 callback_url_not_allowed`. URL được chốt lúc nhận lời gọi: dòng `run_callbacks` tạo cùng transaction với run.
- Khi run kết thúc, `run-finished` chuyển `run_callbacks` từ `waiting` sang `sending` (một lần) và publish QStash tới `/internal/callbacks/deliver`, 3 lần thử lại. Mỗi lần thử ký lại: `X-Xaas-Timestamp` + `X-Xaas-Signature: sha256=<hex HMAC(secret của trigger, "<timestamp>.<body>")>`, cùng `X-Xaas-Event`, `X-Xaas-Delivery-Id`, `X-Xaas-Run-Id`; không theo redirect, timeout 15 s. Output trên 64 KB bị bỏ (`outputOmitted: true`).

Mỗi lượt gọi trigger qua các bước: bật, workflow `active`, rate limit, filter, input mapping, rồi chính sách concurrency; mọi kết quả ghi vào `trigger_events`. Secret HMAC / bearer lưu mã hóa; Worker cần secret `TRIGGERS_ENCRYPTION_KEY` (cùng giá trị với app). `src/graph.ts` giống từng byte với bản ở runner và app.
