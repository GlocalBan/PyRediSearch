# PyRediSearch

Cơ sở dữ liệu trong RAM kết hợp tìm kiếm toàn văn tiếng Việt và tiếng Anh. Lõi chỉ dùng thư viện chuẩn Python 3.13 trên Linux. Dùng trực tiếp `redis-cli -2` hoặc `redis-py` với `protocol=2`. Đây là bản 0.1.0 cho học tập và kiểm nghiệm hệ thống trên mạng tin cậy.

[20 nguồn và bài học](docs/20-nguon-python.md) · [Kiến trúc](docs/architecture.md) · [Báo cáo thực nghiệm](docs/benchmark.md) · [Lộ trình phát triển](docs/roadmap.md)

## Khởi động

Cần Linux hoặc WSL2 và Python 3.13+. Chạy từ thư mục có `pyproject.toml`. Nếu đã có Python 3.13 thì chạy được server mà không cần cài thư viện.

```bash
PYTHONPATH=src python3.13 -m pyredisearch --port 6379 --fsync everysec
```

Để phát triển, dùng [uv](https://docs.astral.sh/uv/). Chọn một trong hai cách chạy server. Lần đầu với uv cần tải các gói phát triển.

```bash
uv sync --locked --all-groups
uv run pyredisearch --port 6379 --fsync everysec
```

Mặc định chương trình lắng nghe ở loopback, lưu trạng thái vào `data/appendonly.aof`. Dùng `--no-aof` để chạy thuần RAM. Dùng `--fsync always` khi muốn chờ đồng bộ đĩa trước ACK. Cấu hình `--maxmemory 268435456` tính theo byte logic. Nhấn Ctrl+C để xả hàng đợi và dừng. Mặc định không yêu cầu mật khẩu. Dùng [tài khoản đọc, ghi, quản trị và sao chép](docs/access.md) với `--acl-file` để giới hạn lệnh. Có thể [bật TLS](docs/access.md#mã-hóa-kết-nối-bằng-tls) cho cả dữ liệu, bản sao và sao lưu. Chỉ chạy trên mạng tin cậy.

Bật [tự động thu gọn AOF](contracts/aof-format.md#tự-động-thu-gọn) bằng `--auto-rewrite-min-bytes 67108864` để bắt đầu xét khi nhật ký đạt 64 MiB và lớn gấp đôi mốc gần nhất. Mặc định chỉ thu gọn theo lệnh.

Dùng [`--max-search-work`](contracts/search-query-dsl.md#giới-hạn-công-việc-tìm-kiếm) để chặn truy vấn quá rộng trước khi xếp hạng. Mặc định tắt. Theo dõi `search_limit_rejections` trong INFO khi chọn ngưỡng cho dữ liệu thực.

## Demo tại một terminal khác

```bash
redis-cli -2 PING
redis-cli -2 SET lesson "storage" EX 60
redis-cli -2 TTL lesson
redis-cli -2 FT.ADD doc:1 "Python và cơ sở dữ liệu"
redis-cli -2 FT.ADD doc:2 "Dữ liệu phân tán với Python"
redis-cli -2 --raw FT.SEARCH "python AND dữ NOT phân" WITHSCORES
redis-cli -2 --raw FT.SEARCH "du lieu" NOACCENTS WITHSCORES LIMIT 0 10
redis-cli -2 --raw FT.SEARCH "du lieu" NOACCENTS LIMIT 0 0
redis-cli -2 --raw FT.SUGGEST "dữ"
redis-cli -2 --raw FT.SUGGEST "du" NOACCENTS 5
redis-cli -2 EXPIRE doc:1 0
redis-cli -2 --raw FT.SEARCH "python"
redis-cli -2 BGREWRITEAOF
redis-cli -2 INFO
```

Trên cơ sở dữ liệu mới, lượt tìm đầu trả `doc:1`. Câu `du lieu` với `NOACCENTS` tìm được cả hai tài liệu. Dùng `LIMIT 0 0` để chỉ đếm số tài liệu khớp, bỏ qua xếp hạng. Gợi ý với `du` và `NOACCENTS` trả về `dữ`. Mặc định vẫn phân biệt dấu vì [bỏ dấu có thể thay đổi nghĩa](docs/relevance.md). Sau khi xóa bằng EXPIRE, lượt tìm cuối chỉ còn `doc:2`. Khởi động lại với cùng đường dẫn AOF để kiểm tra index được dựng lại. `FT.*` là DSL của dự án. Dùng `execute_command` của redis-py để gọi trực tiếp.

```python
from redis import Redis

with Redis(host="127.0.0.1", port=6379, protocol=2) as client:
    print(client.execute_command("FT.SEARCH", "python", "WITHSCORES"))
```

## Bộ đếm dùng chung

Mỗi lần tăng hoặc giảm là một thao tác nguyên tử. Ví dụ dưới đây khởi tạo bộ đếm trong 60 giây, sau đó tăng 1 rồi cộng thêm 4. Hai lệnh tăng giữ nguyên thời điểm hết hạn.

```bash
redis-cli -2 SET requests 0 EX 60
redis-cli -2 INCR requests
redis-cli -2 INCRBY requests 4
redis-cli -2 TTL requests
```

## Đọc và ghi nhiều khóa

Trên cơ sở dữ liệu trống, lệnh thứ nhất tạo cả hai khóa. Lệnh thứ hai trả 0 vì `room:1` đã tồn tại, nên `room:3` vẫn trống. MGET trả giá trị đúng thứ tự yêu cầu. MSET cuối cùng thay cả hai giá trị trong một lần ghi.

```bash
redis-cli -2 MSETNX room:1 free room:2 free
redis-cli -2 MSETNX room:1 held room:3 held
redis-cli -2 MGET room:2 room:1 room:3
redis-cli -2 MSET room:1 held room:2 held
```

Xem [giới hạn số khóa, kích thước và quy tắc LRU](contracts/resp2-protocol.md#đọc-và-ghi-nhiều-khóa).

## Ghi có điều kiện và quản lý hạn dùng

Ví dụ giữ dữ liệu đệm trong 60 giây. Lệnh thứ hai chỉ thay giá trị khi khóa còn sống, trả về chuỗi cũ và giữ hạn ban đầu. Lệnh thứ ba chỉ kéo dài hạn. Xem [cú pháp và điều kiện](contracts/resp2-protocol.md#ghi-có-điều-kiện).

```bash
redis-cli -2 SET cache:page v1 NX EX 60
redis-cli -2 SET cache:page v2 XX GET KEEPTTL
redis-cli -2 EXPIRE cache:page 120 GT
redis-cli -2 PEXPIRETIME cache:page
redis-cli -2 PERSIST cache:page
redis-cli -2 DEL cache:page
```

## Bảng theo dõi và bản sao

```bash
uv run --group dashboard uvicorn dashboard.app:app --host 127.0.0.1 --port 8000
```

Mở [bảng theo dõi cục bộ](http://127.0.0.1:8000). Đổi biến môi trường `PYREDIS_PORT` và `PYREDIS_HOST` nếu cần. Bảng chỉ đọc INFO, gợi ý và tìm kiếm. Bật **Không phân biệt dấu** rồi gõ `du lieu AND kh` để nhận gợi ý cho từ cuối. Dùng **Hiện ID dạng hex** với khóa nhị phân. Khi node dùng ACL hoặc TLS, [cấu hình tệp mã chỉ đọc và CA](docs/access.md#bảng-theo-dõi). Chỉ mở dashboard trên máy cục bộ. [Gợi ý từ trên điện thoại](docs/dashboard-mobile.png).

Hai ảnh chụp dùng [32 tài liệu tiếng Việt mẫu](benchmarks/vietnamese.py) và lượt đọc, ghi trên máy chủ thử nghiệm.

![Bảng theo dõi và kết quả tìm không dấu trên máy chủ thử nghiệm](docs/dashboard.png)

Trong terminal riêng, tạo node phụ đọc từ node chính đang chạy. Khi phát hiện mất kết nối, node phụ tạm từ chối đọc và tự yêu cầu các thay đổi còn thiếu. Nếu không còn đủ lịch sử, node phụ tải lại toàn bộ. Nâng cấp node chính trước các bản sao. Không dùng cùng tệp nhật ký cho hai tiến trình.

```bash
uv run pyredisearch --port 6380 --replicaof 127.0.0.1 6379
```

```bash
redis-cli -2 -p 6380 INFO
redis-cli -2 -p 6380 FT.SEARCH python
```

Có thể [tách cổng đồng bộ](contracts/replication.md#tách-cổng-đồng-bộ) bằng `--replication-port 6390` trên node chính. Khi đó node phụ và lệnh sao lưu kết nối tới 6390 trên loopback, ứng dụng vẫn dùng cổng dữ liệu.

## Sao lưu khi máy chủ đang chạy

[Quy trình sao lưu và phục hồi thử](docs/backup.md) dùng `python -m pyredisearch.backup create` để lấy ảnh từ node chính trên loopback. Công cụ thử đọc lại dữ liệu và dựng chỉ mục trước khi tạo tên đích. Dùng `check --sha256` để xác minh một bản sao mà không sửa tệp. Dùng `restore nguồn đích --sha256 mã` để tạo AOF độc lập và kiểm tra lại trước khi khởi động. Cần tên đích mới trong thư mục có sẵn.

## Bằng chứng kiểm thử

```bash
uv run ruff format --check .
uv run ruff check .
uv run mypy --strict
uv run pytest -q
uv run pytest -q tests/chaos tests/integration/test_transactions.py
uv run python -m benchmarks.run --quick --runs 1
uv run python -m benchmarks.run --runs 3
uv run python -m benchmarks.mixed --runs 3
uv run python -m benchmarks.memory
uv run python -m benchmarks.reconnect --quick --runs 1
uv run python -m benchmarks.relevance
uv run python -m benchmarks.accents --quick --runs 1
uv run python -m benchmarks.soak --seconds 10 --interval 3
uv run python -m benchmarks.idle
```

Benchmark dựng server riêng trên cổng tạm và kiểm nội dung phản hồi. `benchmarks.mixed` đo độ trễ GET khi tìm kiếm và thu gọn AOF, có thể thêm `--quick --runs 1` để chạy nhanh. Chaos test chỉ gửi SIGKILL đến tiến trình con do chính test tạo. Bộ test không cần Redis server cài sẵn. Xem [dữ liệu KV và tìm kiếm](docs/benchmark-final.json) và [kết quả tải hỗn hợp](docs/benchmark-mixed.csv).

## Docker

```bash
docker compose -f docker/compose.yaml config --quiet
docker compose -f docker/compose.yaml up -d --build --wait
docker image inspect pyredisearch:local --format '{{.Size}}'
docker compose -f docker/compose.yaml down
```

Dừng server chạy từ source trước khi dùng cổng 6379 cho Compose. Compose chạy node chính với UID 10001, root filesystem chỉ đọc và volume riêng cho `/data`. Dashboard chạy bên ngoài container. Compose chỉ công bố cổng dữ liệu 6379 trên loopback máy chủ. Cổng 6390 dành riêng cho [đồng bộ và sao lưu trong container](docs/backup.md#sao-lưu-với-compose). Job Docker kiểm tra UID, cấu hình bộ nhớ 768 MiB và phục hồi bản sao trên tiến trình riêng bằng redis-cli. [Kích thước image đo trên runner](docs/benchmark.md#4-khôi-phục-bộ-nhớ-và-tính-đúng) là 43,14 MB.

## Đọc mã

| Câu hỏi | Vị trí |
|---|---|
| Một byte đến giữa gói TCP được giữ ở đâu? | [Đặc tả RESP2](contracts/resp2-protocol.md) · [Parser](src/pyredisearch/protocol/resp.py) |
| Client nào được thấy dữ liệu đang đồng bộ? | [TCP](src/pyredisearch/server/tcp.py) · [Journal](src/pyredisearch/persistence/journal.py) |
| Key biến mất thì ai gỡ chỉ mục và WATCH? | [Store](src/pyredisearch/storage/store.py) · [Sessions](src/pyredisearch/server/sessions.py) |
| Ghi dở, CRC lỗi hay compact gặp sự cố thì sao? | [AOF v1](contracts/aof-format.md) · [Disk](src/pyredisearch/persistence/disk.py) |
| Tại sao thứ tự kết quả thay đổi? | [DSL](contracts/search-query-dsl.md) · [Index](src/pyredisearch/search/index.py) |
| Node đọc bị chậm được xử lý ra sao? | [Replication](contracts/replication.md) · [Mã đồng bộ](src/pyredisearch/server/replication.py) |

Xem các thay đổi mới nhất trên nhánh `main`. Mỗi mốc PR trong lộ trình là một bước phát triển nội bộ.

## Danh tính và kiểm tra dữ liệu trước khi push

Chủ kho cài hook một lần cho mỗi bản clone. Lệnh cài đặt giữ nguyên tên và email Git hiện có. Hook trên `main` yêu cầu cả tác giả và người tạo commit mới dùng tên tài khoản chủ kho cùng địa chỉ GitHub `noreply` tương ứng. Các commit đã công khai đến `7157ae3` giữ nguyên danh tính ban đầu.

```bash
python3.13 tools/privacy.py install
git project-commit -m "Describe the reviewed change"
python3.13 tools/privacy.py audit
```

Lệnh cài đặt chỉ thay cấu hình trong repo này. Hook kiểm tra author, committer, múi giờ UTC, nội dung đã stage, thông điệp và toàn bộ lịch sử sắp đẩy lên main. Tệp nhị phân không nhận diện hoặc ảnh chưa được duyệt bằng SHA-256 sẽ bị chặn. Khi audit báo lỗi, dùng mã blob cục bộ để rà soát, tránh dán nội dung riêng tư vào log. Công cụ nhận diện một số mẫu thông tin nhạy cảm. Cần đọc lại nội dung tự do, tên riêng và ảnh trước khi công bố. CI bổ sung kiểm tra sau khi nhận commit.
