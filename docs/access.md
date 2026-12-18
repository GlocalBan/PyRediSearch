# Phân quyền trên kết nối RESP2

Với cấu hình mặc định, bất kỳ tiến trình nào kết nối được đều có thể gửi lệnh. Dùng `--acl-file` để yêu cầu xác thực trên từng kết nối. PyRediSearch hỗ trợ bốn tài khoản cố định và hai dạng [AUTH](https://redis.io/docs/latest/commands/auth/). Không hỗ trợ lệnh ACL của Redis hay giới hạn theo từng khóa.

## Tạo bộ mã dùng thử

Chạy trên máy cục bộ tin cậy. Đặt dữ liệu và mã truy cập ngoài kho mã. Ví dụ dùng một thư mục tạm cho buổi thử nghiệm. Với dữ liệu lâu dài, dùng nơi lưu an toàn, bền vững do người vận hành quản lý.

```bash
export PYTHONPATH=src
work=$(mktemp -d)
python3.13 -m pyredisearch.access "$work/accounts"
python3.13 -m pyredisearch --acl-file "$work/accounts/users.acl" \
  --aof "$work/log.aof" --replication-port 6390
```

Lệnh đầu tạo thư mục mới với quyền 0700. Mỗi tài khoản có một tệp `.token` riêng. Tệp `users.acl` chỉ chứa tên và SHA-256 của từng mã. Dùng mã ngẫu nhiên do công cụ sinh từ 32 byte qua [secrets](https://docs.python.org/3.13/library/secrets.html). Công cụ không in mã và từ chối ghi đè thư mục có sẵn. Tệp tài khoản và tệp mã phải là tệp thường, không phải liên kết tượng trưng, chỉ chủ sở hữu có quyền đọc và ghi. Máy chủ đọc cấu hình khi khởi động, từ chối dòng sai định dạng, tên lặp hoặc giá trị băm trùng.

| Tài khoản | Phạm vi |
|---|---|
| `default` | Đọc mọi khóa, TTL, PTTL, EXPIRETIME, PEXPIRETIME, DBSIZE, INFO, FT.SEARCH, FT.SUGGEST, PING, ECHO và khởi tạo client. Dùng pipeline với `transaction=False`. |
| `writer` | Thêm lệnh ghi, WATCH, MULTI, EXEC, DISCARD, UNWATCH và Pub/Sub. |
| `admin` | Thêm CONFIG GET, BGREWRITEAOF và REPLICAOF theo các điều kiện của node. |
| `replica` | Chỉ dùng ở cổng đồng bộ riêng, có thể nhận toàn bộ dữ liệu. Không dùng cho ứng dụng. |

Trong terminal khác, dùng `redis-cli -2 --askpass PING` với mã của `default`. Dùng `redis-cli -2 --user writer --askpass SET k v` với mã của `writer`. Nhập mã khi client hỏi. Không đặt mã trên dòng lệnh, trong URL hoặc trong Git. Chỉ cấp cho ứng dụng tệp của tài khoản cần dùng.

## Bản sao và sao lưu

Khi có ACL, cổng dữ liệu luôn từ chối mở luồng đồng bộ. Muốn sao lưu hoặc chạy bản sao, mở `--replication-port` trên node chính. Các ví dụ sau dùng cùng giá trị `work` với ví dụ trên. Trong terminal khác, đặt biến này trỏ về thư mục đã tạo.

```bash
export PYTHONPATH=src
python3.13 -m pyredisearch.backup create "$work/snapshot.aof" \
  --port 6390 --token-file "$work/accounts/replica.token"
python3.13 -m pyredisearch --port 6380 --replicaof 127.0.0.1 6390 \
  --acl-file "$work/accounts/users.acl" \
  --upstream-token-file "$work/accounts/replica.token"
```

Node phụ dùng `--acl-file` cho client đọc và `--upstream-token-file` khi xác thực với node chính. Mỗi lần nối lại đều xác thực từ đầu. Lệnh REPLICAOF trên kết nối dữ liệu không nhận mã truy cập. Nếu đổi mã, tạo bộ mới trong thư mục riêng, cấp lại tệp cho client cần thiết và khởi động lại các node. Có thể bỏ hẳn một dòng trong tệp tài khoản để vô hiệu hóa tài khoản tương ứng sau khi khởi động lại.

## Giới hạn

Các lệnh AUTH trên TCP thường truyền mã dưới dạng rõ. CLI chỉ nhận cấu hình ACL trên địa chỉ loopback khi không mã hóa. Chỉ cấp quyền cho tiến trình cục bộ tin cậy. Tệp AOF và bản sao không được mã hóa. Bảo vệ chúng như dữ liệu gốc.

## Mã hóa kết nối bằng TLS

Dùng cùng cặp `--tls-cert` và `--tls-key` để bật TLS cho cả cổng dữ liệu và cổng đồng bộ. Khi bật, hai cổng từ chối TCP thuần. TLS và ACL là hai tùy chọn độc lập. Dùng cả hai để kiểm tra danh tính máy chủ và giới hạn lệnh theo tài khoản.

Chuẩn bị chuỗi chứng chỉ PEM cho node và khóa riêng PEM không mã hóa, chỉ chủ sở hữu được đọc. Đặt các tệp này ngoài Git. Ví dụ dưới đây giả định `work` đã chứa các tệp của bộ thử, gồm `server.crt`, `server.key` và CA tin cậy `ca.crt`. Chứng chỉ cần có địa chỉ IP 127.0.0.1 trong Subject Alternative Name để xác minh kết nối loopback. Dừng node thử nghiệm trước khi dùng lại cổng và tệp nhật ký.

```bash
python3.13 -m pyredisearch --acl-file "$work/accounts/users.acl" \
  --aof "$work/log.aof" --replication-port 6390 \
  --tls-cert "$work/server.crt" --tls-key "$work/server.key"
```

Từ terminal khác, dùng client hỗ trợ TLS với CA tin cậy của node.

```bash
redis-cli -2 --tls --cacert "$work/ca.crt" --askpass PING
python3.13 -m pyredisearch.backup create "$work/tls-copy.aof" \
  --port 6390 --token-file "$work/accounts/replica.token" --tls-ca "$work/ca.crt"
```

Trên bản sao, thêm `--upstream-ca "$work/ca.crt"` để xác minh node chính trước khi gửi AUTH, kể cả khi kết nối lại. Cặp `--tls-cert` và `--tls-key` của bản sao chỉ cấu hình cổng nhận client của chính nó. Dùng chứng chỉ và khóa riêng của từng node. Không có chế độ bỏ qua xác minh hoặc thử lại bằng TCP thuần khi có lỗi TLS. Công cụ sao lưu cũng không tạo tệp đích khi xác minh nguồn thất bại.

Các kết nối dùng [SSLContext của Python](https://docs.python.org/3.13/library/ssl.html) với TLS tối thiểu 1.2. Chứng chỉ được đọc trước khi mở dịch vụ. Khởi động lại để nạp chứng chỉ mới. Giới hạn bắt tay là 5 giây và giới hạn đóng phiên TLS là 2 giây. Số kết nối đang bắt tay chưa tính vào giới hạn phiên RESP2. Không có xác thực hai chiều bằng chứng chỉ client.

## Bảng theo dõi

Dùng tệp `default.token` của tài khoản chỉ đọc. Đặt `PYREDIS_TLS_CA` khi máy chủ bật TLS. Ví dụ dưới đây dành cho node có cả hai tính năng.

```bash
PYREDIS_HOST=127.0.0.1 PYREDIS_PORT=6379 \
PYREDIS_TOKEN_FILE="$work/accounts/default.token" PYREDIS_TLS_CA="$work/ca.crt" \
uv run --group dashboard uvicorn dashboard.app:app --host 127.0.0.1 --port 8000
```

Ứng dụng Python đọc tệp và xác thực với cơ sở dữ liệu. Trình duyệt không nhận mã hoặc đường dẫn tệp. Không gửi mã ra ngoài loopback nếu thiếu CA. TLS ở đây bảo vệ kết nối tới cơ sở dữ liệu. Bản thân trang HTTP không có đăng nhập. Chỉ cho người được đọc dữ liệu truy cập cổng 8000.

Trang gửi truy vấn bằng POST tới `/search` với hai trường JSON `q` và `noaccents`. Các ứng dụng đang dùng GET vẫn hoạt động, nhưng nội dung có thể đi vào nhật ký URL. Kết quả trả tối đa 10 ID và điểm. Mỗi phần tử trong `hits` có `id`, `id_hex` và `score`. Dùng `bytes.fromhex(hit["id_hex"])` để khôi phục ID gốc, kể cả khi ID không phải UTF-8. Nếu nhiều ID hiển thị giống nhau, giao diện tự bật **Hiện ID dạng hex**.

Khi dừng gõ khoảng 220 ms ở cuối ô tìm kiếm, trang chỉ gửi từ cuối cùng đến `POST /suggest` với `q` và `noaccents`. API gọi `FT.SUGGEST` bằng cùng tài khoản chỉ đọc và trả trường `words` chứa tối đa 5 từ. Gợi ý giữ nguyên dấu của từ trong chỉ mục. Chọn một từ để thay phần đang gõ. Bấm Esc để ẩn gợi ý hoặc Enter để tìm kiếm. Khi đổi nội dung hay tùy chọn, trình duyệt bỏ các phản hồi cũ.

Khi mở dashboard, luồng `/events` đọc INFO mỗi giây. Nếu mất kết nối, máy chủ web gửi trạng thái ngoại tuyến và nạp lại thông tin kết nối khi thử lại. Cổng giám sát hiển thị vị trí đồng bộ, số bản ghi chờ ghi AOF và số lệnh dở quá hạn. Bảng còn cho biết dung lượng AOF, số lần thu gọn thành công và thất bại, giới hạn công việc tìm kiếm và số truy vấn bị từ chối do vượt ngưỡng.

## Kiểm tra với redis-cli

Chạy `uv run pytest -q tests/integration/test_tls.py -k redis_cli` với OpenSSL và redis-cli hỗ trợ TLS. Bài thử tạo chứng chỉ và tài khoản tạm, ghi một tài liệu bằng `writer`, thử xóa bằng `default` rồi kiểm tra tìm kiếm và gợi ý có dấu. Chỉ tiến trình con của client nhận mã tạm qua `REDISCLI_AUTH`. CI cài client khi cần. Máy phát triển thiếu công cụ sẽ bỏ qua bài thử này.

## Quyền tệp dữ liệu

Dùng một thư mục riêng của tài khoản chạy dịch vụ. [Quy tắc mở nhật ký](../contracts/aof-format.md#replay-và-rewrite) áp dụng cả khi tắt xác thực. Máy chủ giới hạn quyền của tệp mới, không đổi quyền các tệp hiện có khi mở lại. Khi nâng cấp, kiểm tra cả AOF, tệp khóa và thư mục cha. Nếu AOF đang dùng đường dẫn qua liên kết tượng trưng, chuyển cấu hình sang đường dẫn tệp thật khi máy chủ đã dừng. Dùng [bản sao độc lập](backup.md) để phục hồi. Không dùng liên kết cứng tới tệp đang ghi. TLS chỉ bảo vệ đường truyền, dữ liệu trên đĩa vẫn ở dạng đọc được.
