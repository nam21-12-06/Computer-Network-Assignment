# Tổng Hợp Các Chỉnh Sửa & Dọn Dẹp Repository

Tài liệu này tổng hợp toàn bộ các thay đổi đã thực hiện trên nhánh `develop` kể từ commit `0330eeb`, nhằm đồng bộ hóa kiến trúc Hybrid P2P, đáp ứng đầy đủ các yêu cầu trong đề bài (`CO3094_assignment_streaprous`), chuẩn hóa mã nguồn theo PEP 8 / PEP 257 và tinh gọn bộ kiểm thử tự động.

---

## 1. Merge tính năng Transport Streaming (`origin/transport-streaming`)
- Merge commit `c30cad9` (*"Add streaming for transport layer"*) vào nhánh `develop` (merge commit `ab2bf18`, không xung đột):
  - `modules/transport_control/flow_control.py`: hỗ trợ nhận và ghép lại gói đến sai thứ tự (`out_of_order` và `ReceiveBuffer.on_segment()`).
  - `modules/transport_control/reliability.py`: nâng cấp từ Stop-and-Wait sang **pipelined sliding-window streaming** (`PendingSegment`, `pending = deque()`), thăm dò cửa sổ 0 (`zero-window probing`) theo exponential backoff (tối đa `MAX_RTO = 60.0s`), quy tắc Karn và trần `MAX_ATTEMPTS = 5`.
  - `modules/transport_control/tcp_state.py`: bổ sung `threading.Condition`, `send_lock`, `pending`, trạng thái `peer_finished` và theo dõi cửa sổ cập nhật.
  - `streaprous_socket/streaprous_raw_connection.py`: thống nhất cơ chế đọc/xử lý/gửi ACK cho kết nối raw socket mà vẫn giữ nguyên các giao diện công khai cho `daemon/`.

---

## 2. Chuẩn hóa RESTful API thống nhất (1 `@app.route` cho mỗi handler)
- **`daemon/request.py`**: tự động chuẩn hóa dấu gạch chéo cuối URL (`route_path = route_path.rstrip("/") or "/"`), giúp loại bỏ hoàn toàn các decorator chồng lặp.
- **`apps/tracker_app.py`**: gỡ bỏ các route alias trùng lặp (`/login/`, `/submit-info*`, `/add-list*`, `/get-list*`...), chỉ giữ duy nhất 1 `@app.route` cho từng endpoint theo quy ước `/login`, `/logout`, `/tracker/*`, `/channels/*`.
- **`apps/peer_modules/web_ui.py`**: gom toàn bộ Local Peer UI API về một quy ước duy nhất `/api/*` kèm trang `GET /chat`.

---

## 3. Dọn sạch nhóm file `sampleapp` không còn sử dụng
Hệ thống tập trung gọn vào 2 bề mặt API chính (**Tracker API** + **Peer Local UI API**), xóa bỏ mã nguồn thừa của `sampleapp`:
- **Đã xóa (5 file):**
  - `start_sampleapp.py`
  - `apps/sampleapp.py`
  - `apps/channels.py` *(Tracker sử dụng `apps/tracker_modules/channels.py`)*
  - `apps/p2p.py` *(Peer thật sử dụng `apps/peer.py`, `apps/peer_modules/`, `modules/p2p/`)*
  - `tests/test_sampleapp_http.py`
- **Đã dọn gọn:**
  - `apps/__init__.py`: bỏ `create_sampleapp`, chỉ giữ `create_tracker_app`.
  - `apps/tracker.py`: xóa các hàm legacy chỉ dùng cho `sampleapp` (`handle_submit_info`, `handle_add_list`, `handle_get_list`, `_PEER_REGISTRY`...), chỉ giữ `TrackerService`.

---

## 4. Hoàn thiện 3 điểm theo yêu cầu đề bài PDF
1. **Reverse Proxy `round-robin` & xử lý `Host` an toàn (`daemon/proxy.py`):**
   - Triển khai cân bằng tải `round-robin` an toàn đa luồng (`_RR_LOCK` + `_RR_INDEX`) cho các virtual host có từ 2 backend `proxy_pass` trở lên (ví dụ `app2.local`).
   - Khởi tạo `hostname = ""` để request thiếu header `Host:` trả về `404 Not Found` gọn gàng thay vì gây ngoại lệ.
   - Đóng socket backend trong khối `finally` và bật `SO_REUSEADDR` khi lắng nghe.
2. **Tự động chặn kernel RST cho Tracker chế độ Raw Socket (`start_tracker_app.py`, `daemon/streaprous.py`, `apps/tracker_app.py`):**
   - Khi khởi chạy `start_tracker_app.py --transport raw --server-ip <IP_VM>`, tự động gọi `setup_rst_block(ip, port)` để chặn gói TCP RST của Linux/macOS kernel.
   - Hỗ trợ thêm tùy chọn `--interface` truyền xuống `create_tracker_app()` → `app.run(interface=...)` → `create_backend()`.
3. **Chuẩn hóa Auth theo RFC 7235 / RFC 6265 (`apps/auth.py`, `apps/tracker_app.py`):**
   - Mọi phản hồi `401 Unauthorized` trên Tracker đều kèm header `WWW-Authenticate: Basic realm="StreapRous", charset="UTF-8"`.
   - Phản hồi `POST /login` kèm `Cache-Control: no-store` cùng `Set-Cookie`.
   - Thay thế các chuỗi log/docstring `SampleApp` cũ bằng `StreapRous` / `[Auth]`.

---

## 5. Chuẩn hóa mã nguồn theo PEP 8 & PEP 257
Kiểm tra và chuẩn hóa toàn bộ **46 file nguồn Python** trong `apps/`, `daemon/`, `modules/`, `streaprous_socket/` và `start_*.py`:
- **PEP 8:**
  - Chuyển toàn bộ ký tự tab sang 4 khoảng trắng (`daemon/request.py`).
  - Xóa toàn bộ khoảng trắng thừa cuối dòng và đảm bảo dòng kết thúc file (`EOF newline`) trên 12 file.
  - Gỡ bỏ wildcard import `from .response import *` không sử dụng trong `daemon/backend.py` và `daemon/proxy.py`.
  - Ngắt các dòng vượt quá 100 ký tự trên toàn bộ `apps/`, `daemon/`, `modules/`, `start_*.py`, và `streaprous_socket/streaprous_packet_dispatcher.py`.
- **PEP 257:**
  - Bổ sung đầy đủ module docstring, class docstring và public function/method docstring theo thể mệnh lệnh kết thúc bằng dấu chấm (`.`) cho toàn bộ 46/46 file nguồn.
  - Chuẩn hóa dòng tóm tắt đầu tiên cho các docstring nhiều dòng trong `daemon/` và `start_backend.py`.

---

## 6. Tinh gọn và đồng bộ bộ kiểm thử (`tests/`)
- **Đã xóa 12 file test cũ/trùng lặp/lỗi thời** bên ngoài `tests/core_suite/`:
  - 3 file transport lỗi thời theo cơ chế Stop-and-Wait cũ: `test_flow_congestion_hooks.py`, `test_reliability_receive.py`, `test_reliability_send.py`.
  - 9 file trùng lặp hoàn toàn với `tests/core_suite/`: `test_flow_congestion.py`, `test_transport_integration.py`, `test_http_routes.py`, `test_tracker.py`, `test_tracker_app.py`, `test_tracker_http.py`, `test_peer.py`, `test_hybrid_p2p_integration.py`, `test_processes.py`.
- **Giữ lại & cập nhật:**
  - `tests/peer_worker.py` (worker chạy tiến trình OS độc lập cho test đa tiến trình).
  - Toàn bộ 6 file kiểm thử MECE trong `tests/core_suite/` (`test_req1` → `test_req6`) chuyển sang dùng trực tiếp `tracker_app.app.routes` (`dispatch_http_tracker`) và cập nhật cho khớp với `transport-streaming` mới (out-of-order reassembly, pipelined sliding-window `[1400, 60, 140]`, Karn's algorithm, `round-robin` proxy, `WWW-Authenticate`, `Cache-Control: no-store`).

---

## 7. Kết quả xác minh cuối cùng
- **Toàn bộ bộ test:** `python3 -m unittest discover -s tests -v` → **14/14 PASS** trong `0.73s` (`OK`).
- **Biên dịch bytecode:** `python3 -m compileall` → sạch toàn bộ 46 file nguồn (`COMPILE_OK`).
- **Chuẩn style:** 46/46 file đạt chuẩn PEP 257, 45/46 file sạch hoàn toàn PEP 8 (chỉ giữ nguyên log debug khung gốc ở nửa đầu `streaprous_raw_connection.py`).
