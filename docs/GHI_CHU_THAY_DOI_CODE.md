# Ghi chú chi tiết các thay đổi code trên nhánh `develop` (local)

Tài liệu này tổng hợp toàn bộ những phần **đã chỉnh sửa**, **đã xử lý conflict** và **giữ nguyên** sau khi merge các nhánh tính năng vào `develop` local (**chưa push lên remote**).

## Tổng quan các commit đã tạo trên `develop` local

| Commit | Nội dung |
| :--- | :--- |
| `87daaa4` | Merge `origin/feature/framework-setup` vào `develop` (Authentication + Framework) |
| `6e3c9a8` | Merge `origin/module/messaging` vào `develop` (Core P2P Messaging) |
| `57bdb16` | Thêm giao diện `www/chat.html`, đồng bộ session auth, hỗ trợ header `X-Channel-Name`, sửa chia segment MSS trong `reliability.py` |
| `b16774d` | Merge lần 1 `origin/feature/tracker-peer-channel` (`6e9077a`) vào `develop` (Tracker + Peer của Nhân) |
| `fedb167` | Merge lần 2 `origin/feature/tracker-peer-channel` (`b0ddce3`) vào `develop` (bản cập nhật lifecycle tracker & cross-machine peer, không conflict) |

---

## 1. Phần Messaging (`module/messaging` & Chat UI)

### Code trong `modules/p2p/messaging/` — **Không sửa đổi**
- Khi merge nhánh `origin/module/messaging` (`f3b5222`) vào `develop` tại commit `6e3c9a8`, quá trình merge **không có conflict** và toàn bộ code trong `modules/p2p/messaging/` được **giữ nguyên 100%**:
  - `modules/p2p/messaging/__init__.py`
  - `modules/p2p/messaging/codec.py`
  - `modules/p2p/messaging/events.py`
  - `modules/p2p/messaging/models.py`
  - `modules/p2p/messaging/service.py`
  - `modules/p2p/messaging/store.py`
  - `modules/p2p/messaging/sync.py`
  - *(Nhánh gốc có sẵn 1 file nhị phân `modules/p2p/messaging/__pycache__/models.cpython-313.pyc`.)*

### Phần UI & API kênh chat liên quan (`SampleApp`) — **Đã thêm/sửa ở commit `57bdb16`**
- **`www/chat.html` (tạo mới):**
  - Tạo giao diện web chat tự chứa 100% HTML/CSS/JS thuần (không dùng CDN, chạy offline trên VM).
  - Hỗ trợ đăng nhập (JSON Login & Basic Auth), đăng xuất, quản lý kênh (`GET /channels`, `POST /channels/create`, `POST /channels/join`, `GET /channels/messages`, `POST /channels/send`), đăng ký/xem peer (`POST /submit-info`, `GET /get-list`) và gửi tin P2P (`POST /connect-peer`, `POST /send-peer`, `POST /broadcast-peer`).
  - Tắt auto-refresh mặc định (chỉ bật khi tick *Tự cập nhật 5s*) để tránh spam kết nối raw TCP trên VM.
- **`apps/channels.py`:**
  - Trong `handle_get_channel_messages()`, bổ sung đọc header `X-Channel-Name` (qua `extract_header_value(headers, "X-Channel-Name")`) khi request `GET /channels/messages` không có body JSON, vì trình duyệt cấm gửi request body với method `GET`. Vẫn giữ tương thích khi client gửi `channel_name` trong body JSON.
- **`tests/test_sampleapp_http.py`:**
  - Cập nhật `test_chat_ui_404_when_missing_and_200_when_present` để test cả trường hợp thiếu file (mock `load_ui_html -> None` -> `404`) lẫn file `www/chat.html` thật (`200 OK`).
  - Thêm `test_get_channel_messages_via_header_and_logout_revokes_session` kiểm tra `X-Channel-Name` và `POST /logout`.

---

## 2. Phần Authentication (`feature/framework-setup`)

### Các file giữ nguyên từ nhánh `feature/framework-setup`
- **`apps/authentication.py`:** Giữ nguyên logic HTTP Basic Auth (`USERS = {"user1": "password"}`), tạo/kiểm tra/xóa session token với `SESSION_LIFETIME = 3600`.
- **`www/login.html`:** Giữ nguyên form đăng nhập gửi `Authorization: Basic ...` tới `POST /login`.
- **`daemon/response.py`**, **`daemon/proxy.py`**, **`config/proxy.conf`:** Tự động merge sạch, giữ nguyên `Cache-Control: no-store` cho `Set-Cookie`/`WWW-Authenticate` và hỗ trợ `envelop_content`.

### Các file đã sửa để gộp & đồng bộ 2 cơ chế Authentication (`87daaa4` & `57bdb16`)
- **`apps/sampleapp.py`:**
  - Gộp conflict ở `POST /login`:
    - Nếu request có cookie hợp lệ trong `apps.authentication` -> trả `200 OK` (`Already logged in`).
    - Nếu request có header `Authorization` -> chạy luồng Basic Auth của `apps.authentication` (trả `401` kèm `WWW-Authenticate` nếu sai, hoặc `200` kèm `Set-Cookie` nếu đúng).
    - Nếu không có header `Authorization` -> chuyển sang `handle_login(headers, body)` (JSON / form-urlencoded của `apps/auth.py`).
  - Giữ route `POST /logout` và bổ sung gọi `revoke_session(token)` bên cạnh `authentication.delete_session(token)` để thu hồi session ở cả 2 kho.
- **`apps/auth.py`:**
  - Thêm hàm `revoke_session(session_id)` để xóa token khỏi `_ACTIVE_SESSIONS`.
  - Cập nhật `authenticate_session(headers)`: nếu `session_id` không có trong `_ACTIVE_SESSIONS`, kiểm tra tiếp qua `authentication.session_user(session_id)`. Nhờ vậy user đăng nhập từ `login.html` (Basic Auth) có thể gọi thẳng `/chat`, `/channels`, `/get-list`, `/submit-info`.
- **`daemon/http_protocol.py`:**
  - Trong `extract_header_value()`, đổi `isinstance(headers, dict)` thành `isinstance(headers, Mapping)` (`from collections.abc import Mapping`) vì `CaseInsensitiveDict` kế thừa `MutableMapping`, không kế thừa trực tiếp `dict`.
- **`daemon/request.py`:**
  - Dùng `CaseInsensitiveDict` cho `self.headers` và `http.cookies.SimpleCookie` để parse `self.cookies` (từ `feature/framework-setup`).
  - Giữ `raise ValueError("Invalid HTTP request line") from exc` trong `extract_request_line()` để `handle_client_raw()` trả `400 Bad Request` khi request line lỗi.
  - Giữ phần tách query string `route_path = self.path.split("?", 1)[0]` khi tra `self.routes` (từ `develop`).
- **`daemon/httpadapter.py`:**
  - Trong `_dispatch_request()`, kiểm tra chữ ký hàm route (`inspect.signature(req.hook).parameters`) để truyền thêm `cookies=req.cookies` khi handler có tham số `cookies`.
  - Hỗ trợ trả về dạng 3-tuple `(json_str, status_code, headers)` qua `resp.build_response(req, envelop_content=content)` để giữ nguyên `Cache-Control: no-store`.

---

## 3. Phần Reliability / Transport (`modules/transport_control/reliability.py`)

### Vấn đề phát hiện khi chạy thử trên VM
- Khi tải `http://<VM_IP>:8000/chat` (`www/chat.html` ~25 KB), hàm `send_reliable()` cũ đẩy toàn bộ payload vào **1 gói raw IP/TCP duy nhất** trong `send_tcp_data_segment()`.
- Vì kích thước vượt quá MTU 1500 byte của Ethernet, kernel Linux báo lỗi `OSError: [Errno 90] Message too long` (`EMSGSIZE`), bị khối `except Exception: return -1` nuốt mất, sau đó server gọi `close_connection()` gửi `FIN` -> trình duyệt báo **`ERR_EMPTY_RESPONSE`**.

### Các thay đổi đã thực hiện (commit `57bdb16`)
- **`modules/transport_control/reliability.py`:**
  - Thêm hằng `MAX_SEGMENT_SIZE = 1400` (nhỏ hơn MSS 1460 byte để đảm bảo gói IP + TCP không vượt MTU 1500 byte).
  - Tách phần gửi một segment thành hàm nội bộ `_send_segment_reliable(s, conn_info, payload)`.
  - Hàm `send_reliable(s, conn_info, payload)`:
    - Nếu payload `<= 1400` byte (hoặc rỗng): gọi thẳng `_send_segment_reliable()` (giữ nguyên 100% hành vi cũ).
    - Nếu payload `> 1400` byte: cắt thành từng đoạn tối đa `1400` byte, gửi tuần tự và chờ ACK cho từng đoạn, cập nhật `server_seq` liên tục và trả tổng số byte đã gửi (`total_sent`), hoặc `-1` nếu một đoạn thất bại.
  - Đặt ngưỡng tối thiểu cho deadline chờ ACK: `deadline = sent_at + max(session.rto, 0.25)` để tránh timeout giả do Windows delayed-ACK (~40–200 ms) khi gửi nhiều segment liên tiếp trên LAN (vẫn giữ nguyên công thức tính `update_timeout()`).
  - Bổ sung dòng log `print("[Reliability] send_reliable error: {}".format(exc))` trong khối `except Exception` để dễ debug nếu `sendto` gặp lỗi.
- **`tests/test_reliability_send.py`:**
  - Thêm unit test `test_large_payload_is_segmented_within_mss` kiểm tra gửi payload `3500` byte được chia thành 3 segment (`1400 + 1400 + 700` byte) với sequence number đúng thứ tự (`2001`, `3401`, `4801`) và xóa `waiting` sau ACK cuối.

---

## 4. Phần Tracker và Peer (`feature/tracker-peer-channel` — commits `b16774d` & `fedb167`)

### Các file của nhánh Nhân được **giữ nguyên hoàn toàn** (không chỉnh sửa)
- **Tracker & Peer từ lần merge 1 (`b16774d`, commit `6e9077a`):**
  - `start_tracker_app.py`, `apps/tracker_app.py`, `apps/tracker_modules/__init__.py`, `apps/tracker_modules/models.py`, `apps/tracker_modules/registry.py`, `apps/tracker_modules/channels.py`
  - `start_peer.py`, `apps/peer.py`, `apps/peer_modules/__init__.py`, `apps/peer_modules/client.py`, `apps/peer_modules/connections.py`, `apps/peer_modules/protocol.py`
  - `daemon/route_helpers.py`
  - `tests/test_tracker.py`, `tests/test_tracker_app.py`, `tests/test_tracker_http.py`, `tests/test_peer.py`, `tests/test_http_routes.py`
- **Bản cập nhật từ lần merge 2 (`fedb167`, commit `b0ddce3` — không conflict, giữ nguyên 100%):**
  - Thêm mới: `apps/tracker_modules/server.py`, `tests/peer_worker.py`, `tests/test_processes.py`.
  - Cập nhật từ nhánh Nhân: `README.md`, `apps/peer.py`, `apps/peer_modules/connections.py`, `apps/tracker_app.py`, `apps/tracker_modules/channels.py`, `apps/tracker_modules/models.py`, `apps/tracker_modules/registry.py`, `start_peer.py`, `start_tracker_app.py`, `tests/test_peer.py`, `tests/test_tracker.py`, `tests/test_tracker_http.py`.
- **Các file tự động merge sạch ở lần merge 1 (giữ nguyên cải tiến từ nhánh Nhân):**
  - `apps/__init__.py`: Lazy import cho `create_sampleapp` và bổ sung `create_tracker_app`.
  - `daemon/backend.py`: Thay `asyncio.run(...)` bằng `asyncio.new_event_loop()` để tương thích Python 3.6.
  - `start_backend.py`: Thay `capture_output=True, text=True` bằng `stdout=PIPE, stderr=PIPE, universal_newlines=True` cho Python 3.6.
  - `streaprous_socket/streaprous_raw_connection.py`: Bọc `import netifaces` trong `try/except ImportError` (`netifaces = None`) và kiểm tra `if netifaces` trước khi dùng.

### Các file đã sửa để giải quyết conflict khi merge nhánh Nhân (`b16774d`; lần merge 2 `fedb167` không phát sinh conflict mới)
- **`apps/tracker.py` (`CONFLICT add/add`):**
  - Hai nhánh đều tạo file `apps/tracker.py` nhưng **không có symbol nào trùng tên**.
  - Gộp cả hai phần vào cùng file:
    - Phần từ nhánh Nhân: `DEFAULT_PEER_TTL_SECONDS = 60`, import `Channel`, `Peer`, `TrackerError`, `PeerRegistryMixin`, `ChannelMixin`, và lớp `TrackerService`.
    - Phần từ `develop` (`SampleApp`): `_TRACKER_LOCK`, `_PEER_REGISTRY`, `parse_peer_endpoint`, `register_peer`, `get_online_peers`, `handle_submit_info`, `handle_add_list`, `handle_get_list`.
- **`daemon/httpadapter.py` (`CONFLICT content`):**
  - Giữ cả import `.http_protocol` (`parse_cookie_header`, `format_hook_response`) lẫn `.route_helpers` (`RouteHelpers`), và giữ kế thừa `class HttpAdapter(RouteHelpers)` để phương thức `_run_route()` phục vụ trực tiếp các test của Nhân (`test_http_routes.py`, `test_tracker_http.py`).
  - Nâng cấp `_dispatch_request(self, req, resp)` để tương thích đồng thời cả 3 chuẩn route trên repo:
    1. Tạo `headers = CaseInsensitiveDict(self._route_headers(req))` để luôn tiêm `x-remote-ip`, `x-remote-port` (phục vụ `tracker_app.py`) mà vẫn tra header không phân biệt hoa thường.
    2. Truyền `cookies=req.cookies` nếu handler khai báo tham số `cookies` (phục vụ Basic Auth `/login`, `/logout`).
    3. Xử lý kết quả trả về:
       - 2-tuple `(payload, status)` -> gọi `self._serialize_hook_response(result)` (`tracker_app.py`).
       - 3-tuple `(payload, status_int, headers)`: nếu `payload` là `dict`/`list` -> `self._serialize_hook_response(result)`; nếu `str`/`bytes` -> `resp.build_response(req, envelop_content=content)` (`feature/framework-setup`).
       - Các kiểu khác (`b"HTTP/1.1 ..."`, raw `bytes`, `dict`, `str`) -> `format_hook_response(result)` (`SampleApp`).
  - Giữ `try/except` trả `500 Internal Server Error` ở cả `handle_client()` và `handle_client_raw()`, và giữ `time.sleep(0.5)` trước `close_connection()` ở `handle_client_raw()`.
- **`daemon/request.py` (`CONFLICT content`):**
  - Giữ `raise ValueError("Invalid HTTP request line") from exc` trong `extract_request_line()` (thay vì trả `None, None, None`) để giữ chức năng trả HTTP 400.
  - Bỏ dòng `print("[Request] Parsed headers: ...")` trong `prepare()` để tránh in `Authorization`/`Cookie` ra log.

---

## 5. Tích hợp hoàn chỉnh theo Hướng 2 (Hybrid Client–Server + P2P)

Để kết nối trọn vẹn cả 4 phần (**Authentication + Tracker/Peer của Nhân + `modules/p2p/messaging/` + Web UI `chat.html`**) đúng kiến trúc đa tiến trình trong đề CO3094 (mỗi người dùng chạy 1 Peer daemon giao tiếp P2P trực tiếp, tin nhắn không đi qua Tracker), mình đã thực hiện các thay đổi sau (giữ **nguyên 100%** mã nguồn trong `modules/p2p/messaging/`):

### 5.1. Gắn Authentication & liệt kê kênh vào Tracker Server và `TrackerClient`
- **`apps/tracker_app.py`:**
  - Thêm route `POST /login` (hỗ trợ cả HTTP Basic Auth qua `apps/authentication.py` và JSON/form qua `apps/auth.py`) và `POST /logout` (thu hồi session ở cả 2 kho).
  - Thêm cờ `REQUIRE_AUTH` (mặc định `False` để không làm gãy các test cũ của Nhân; bật bằng `--require-auth` trên `start_tracker_app.py`). Khi bật `REQUIRE_AUTH = True`, mọi route `/tracker/*` và `/channels/*` đều kiểm tra cookie `session_id` qua `_session_user(headers)` (trả `401` nếu chưa đăng nhập, `403` nếu đăng ký `user_id` lệch với phiên đăng nhập).
  - Thêm route `POST /channels/list` trả về toàn bộ các kênh hiện có kèm trạng thái `joined`.
- **`apps/tracker_modules/channels.py`:**
  - Thêm phương thức `list_all_channels(peer_id=None)` phục vụ route `POST /channels/list`.
- **`apps/tracker_modules/server.py`:**
  - Đổi `adapter._run_route(adapter.request)` thành `adapter._dispatch_request(adapter.request, adapter.response)` để `TrackerServer` hỗ trợ đầy đủ cookie, `Set-Cookie`, `Cache-Control: no-store` và cả 3 kiểu trả về của route.
- **`start_tracker_app.py`:**
  - Thêm cờ `--require-auth` để bật xác thực bắt buộc cho Tracker server.
- **`apps/peer_modules/client.py`:**
  - Bổ sung lưu cookie `session_id` (`self.cookie`, `_capture_cookie()`), tự đính kèm header `Cookie` vào mọi request `POST` tới Tracker, và thêm 2 phương thức `login(username, password, mode="json"|"basic")` và `logout()`.

### 5.2. Cầu nối `PeerNode` <-> `MessagingService` & Web UI cục bộ cho từng Peer
- **`apps/peer_modules/messaging_bridge.py` *(tạo mới)*:**
  - `id_to_u32()` và `_IdRegistry`: ánh xạ hai chiều ổn định (`CRC32`) giữa `peer_id`/`channel_id` dạng chuỗi (`str`, của Nhân) và `uint32` (`int`, của `modules/p2p/messaging/`).
  - `PeerTransportPort(TransportPort)`: gửi gói tin đã mã hóa từ `MessagingService` sang frame JSON `{"type": "msg_body", "body": "<base64>"}` trực tiếp qua `PeerNode.send(...)` (không qua Tracker).
  - `PeerDirectoryPort(DirectoryPort)`: cung cấp `connected_peers()`, `channel_members()` và `is_channel_member()` từ `PeerNode.connections` + cache thành viên kênh lấy từ Tracker.
  - `HybridPeerApp`: điều phối trọn vòng đời (`login`, `logout`, `start`, `stop`, `refresh_peers`, `connect_peer`, `disconnect_peer`, `refresh_channels`, `create_channel`, `join_channel`, `leave_channel`, `send_direct`, `send_group`, `get_history`, `sync_with_peer`, `sync_all`, `poll_events`). Tự động refresh cache thành viên kênh và thử lại 1 lần nếu nhận tin kênh mới khi peer kia vừa join; tự động gọi `SyncManager.request_sync()` khi kết nối lại với peer.
- **`apps/peer_modules/web_ui.py` *(tạo mới)*:**
  - Viết `PeerWebUIServer` thuần thư viện chuẩn Python 3.6+ (`asyncio`), phục vụ `GET /chat` (`www/chat.html`) và bộ REST API cục bộ (`/api/state`, `/api/login`, `/api/logout`, `/api/peers*`, `/api/channels*`, `/api/messages*`, `/api/sync`, `/api/events`).
- **`start_peer.py`:**
  - Giữ nguyên chế độ CLI cũ (để `test_processes.py` chạy không đổi) và bổ sung các cờ mới cho Hướng 2: `--ui-port`, `--ui-host`, `--db-path`, `--password`, `--auth-mode`, `--auto-start`.
- **`apps/peer.py`:**
  - Sửa thứ tự đóng trong `PeerNode.close()`: đóng các kết nối peer (`disconnect_peer`) và hủy các task **trước** khi gọi `await self.server.wait_closed()`, tránh deadlock trên Python 3.12+ khi một peer đóng trong lúc có peer khác đang kết nối tới socket lắng nghe của nó.

### 5.3. Nâng cấp giao diện `www/chat.html` & bổ sung test tích hợp
- **`www/chat.html`:**
  - Tự nhận diện chế độ chạy qua `GET /api/state`:
    - **Hybrid P2P Mode (`start_peer.py --ui-port`):** Hiển thị thông tin Peer + cổng P2P, hỗ trợ đăng nhập Tracker (JSON / Basic Auth), thanh bên gồm **Broadcast P2P**, **Kênh chat** (tạo/vào/rời/xem thành viên) và **Online Peers** (Connect/Disconnect/Nhắn riêng Direct P2P), nút **Đồng bộ (Sync)**, đánh dấu tin nhắn bất biến (không sửa/xóa), và **hệ thống Notification** poll `/api/events` từ `EventBus` cục bộ để bật Toast thông báo + chấm đỏ chưa đọc + đổi tiêu đề tab khi có tin mới.
    - **SampleApp Mode (`start_sampleapp.py`):** Tự fallback giữ tương thích ngược 100% với chế độ cũ.
- **`tests/test_hybrid_p2p_integration.py` *(tạo mới)*:**
  - Kiểm thử end-to-end đầy đủ: chặn request chưa login (`401`) -> Alice đăng nhập JSON & Bob đăng nhập Basic Auth -> Discovery & kết nối TCP P2P trực tiếp -> Nhắn Direct P2P -> Tạo/vào kênh & nhắn Channel P2P -> Broadcast P2P -> Ngắt kết nối, gửi tin lúc offline, kết nối lại & tự động Sync bù tin -> Kiểm tra `EventBus` notifications -> Kiểm tra các endpoint Web UI `/chat`, `/api/state`, `/api/messages` -> Logout thu hồi cookie (`401`).

---

## 6. Trạng thái kiểm thử hiện tại

Toàn bộ **135/135 unit & integration test** trên toàn bộ repository đều **PASS**:
- **Transport (94 tests):** `test_reliability_send.py`, `test_reliability_receive.py`, `test_flow_congestion.py`, `test_flow_congestion_hooks.py`, `test_transport_integration.py`.
- **Tracker, Peer, HTTP Routes & Cross-process (22 tests):** `test_http_routes.py`, `test_tracker.py`, `test_tracker_app.py`, `test_peer.py`, `test_tracker_http.py`, `test_processes.py`.
- **SampleApp, Auth, Channels & Chat UI (18 tests):** `test_sampleapp_http.py`.
- **Hybrid P2P End-to-End Integration (1 test tổng hợp 10 bước):** `test_hybrid_p2p_integration.py`.

---

## 7. Lệnh chạy demo nhanh Hướng 2 (3 Terminal)

```sh
# Terminal 1 — Tracker + Authentication Server (có thể thêm --transport raw nếu chạy sudo trên VM Linux)
python3 start_tracker_app.py --server-ip 0.0.0.0 --server-port 2027 --require-auth

# Terminal 2 — Peer Alice (mở trình duyệt vào http://<IP_MAY_ALICE>:8101/chat, đăng nhập JSON: alice / 123)
python3 start_peer.py --peer-id peer-a --user-id alice --tracker http://<TRACKER_IP>:2027 --listen-port 9100 --advertised-ip <IP_MAY_ALICE> --ui-port 8101

# Terminal 3 — Peer Bob (mở trình duyệt vào http://<IP_MAY_BOB>:8102/chat, đăng nhập Basic Auth: user1 / password hoặc JSON)
python3 start_peer.py --peer-id peer-b --user-id user1 --tracker http://<TRACKER_IP>:2027 --listen-port 9101 --advertised-ip <IP_MAY_BOB> --ui-port 8102
```
