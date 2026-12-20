# Báo cáo kiểm chứng · PyRediSearch 0.1.0

**Ngày đo 18/12/2026, giờ Việt Nam.** Linux x86_64, CPython 3.13.5, 9 CPU logic nhìn thấy trong môi trường, Xeon Platinum 8573C. Dùng TCP loopback, chạy client và server ở hai tiến trình trên cùng máy. AOF bật `everysec` cho KV và search. Không dùng dashboard trong benchmark chính.

## 1. Đọc ghi KV

Lệnh tái lập là `uv run python -m benchmarks.run --runs 3`. Mỗi độ sâu dùng 50 kết nối, 1.024 thao tác trên mỗi kết nối trong một lượt, 50% SET và 50% GET, value 32 byte, 128 key mỗi client. Nạp trước và làm nóng 8 lô mỗi client. Client đợi trả lời đủ lô trước khi gửi lô kế tiếp, đồng thời so sánh byte trả về. Mỗi ô là trung vị của ba số đo cùng loại theo từng lượt. Phân vị theo quy tắc nearest rank, không gộp mẫu của ba lượt.

| Lệnh mỗi lô | Lệnh/giây | p50 của lô | p95 của lô | p99 của lô |
|---:|---:|---:|---:|---:|
| 1 | 20.128 | 2,37 ms | 3,96 ms | 6,71 ms |
| 4 | 41.444 | 4,52 ms | 6,88 ms | 10,62 ms |
| 16 | 58.153 | 13,13 ms | 19,35 ms | 26,08 ms |

Mục tiêu 10.000–20.000 lệnh/s với pipeline đã đạt ở đây. Với lệnh đơn, p95 của từng lượt là 3,965, 4,335 và 3,882 ms, đều dưới 5 ms. Hai cấu hình pipeline có p95 lô trên 5 ms. Một lượt pipeline 16 có p99 **144,34 ms**. Chưa cô lập nguyên nhân. Không chia thời gian cả lô cho số lệnh để suy ra latency từng lệnh. Tải vòng kín có thể bỏ sót tình trạng tích lũy hàng đợi dưới tải đến theo tốc độ cố định.

Đối chiếu bên ngoài bằng `redis-benchmark` 8.0.2 với `-n 20000 -c 50 -t set,get -P 16 --csv`. SET đạt 43.103 lệnh/s, GET đạt 102.041 lệnh/s. Đây là hai workload tách rời, key mặc định, khác với benchmark luân phiên nêu trên. [CSV gốc](redis-benchmark.csv).

## 2. Tìm kiếm trên 50.000 tài liệu

Mỗi truy vấn dùng một client redis-py, 10 lần làm nóng, 120 mẫu có điểm và LIMIT 0 10. Corpus tổng hợp có cấu trúc lặp, chứa token tiếng Việt, Python, topic, code và part. Kiểm tra số hit trước khi ghi nhận. Ba kiểu truy vấn chạy riêng sau giai đoạn nạp.

| Truy vấn | Số hit | p50 | p95 | p99 |
|---|---:|---:|---:|---:|
| `code17` | 50 | 0,14 ms | 0,35 ms | 1,15 ms |
| `topic7 AND dữ NOT mạng OR topic8` | 500 | 3,59 ms | 5,58 ms | 8,93 ms |
| `python` | 50.000 | 10,62 ms | 18,67 ms | 28,07 ms |

Cả ba p95 thấp hơn 25 ms trong điều kiện trên. Chưa có bằng chứng cho truy vấn đồng thời với ghi nặng, tài liệu dài khác biệt hoặc nhiều toán tử phủ định. Phép đo này kiểm tra tốc độ. Xem [đánh giá chất lượng bằng nDCG@10 và Recall@10](relevance.md) trên bộ truy vấn tiếng Việt có nhãn.

### Đo lại sau khi giảm sao chép tập ID

Với `topic7 AND dữ NOT mạng OR topic8`, máy chủ có thể đối chiếu trực tiếp các ID ứng viên với danh sách của một từ phổ biến. Khi không có từ dương nào có điểm, máy chủ chỉ cần chọn ID theo thứ tự byte. Dùng cùng hàm `benchmarks.run.search` như trên với 50.000 tài liệu, 120 mẫu mỗi lượt, 3 lượt cho mỗi phiên bản. Các lượt chạy theo thứ tự trước, sau, sau, trước, trước, sau.

| Phiên bản | p95 lượt 1 (ms) | p95 lượt 2 (ms) | p95 lượt 3 (ms) | Trung vị p95 (ms) |
|---|---:|---:|---:|---:|
| Trước (`829e91d`) | 4,0805 | 2,6434 | 4,7866 | 4,0805 |
| Sau | 0,6358 | 0,5874 | 0,8165 | 0,6358 |

Đã so sánh thêm năm trang, mỗi trang 100 kết quả. Cả sáu lượt trả cùng 500 ID, thứ tự và điểm BM25. Mức giảm độ trễ phụ thuộc vào tỷ lệ tài liệu khớp từng từ.

## 3. Điều gì thay đổi qua các lần đo?

| Phiên bản | p95 từ phổ biến | p95 KV đơn lệnh | Thay đổi |
|---|---:|---:|---|
| [Ban đầu](benchmark-before.json) | 39,17 ms | 6,62 ms | Dựng set rồi tra cứu lại posting, một lượt KV |
| [Sau tối ưu search](benchmark-optimized.json) | 14,95 ms | 6,45 ms | Duyệt trực tiếp posting cho query một từ |
| [Bản cuối](benchmark-final.json) | 18,67 ms | 3,96 ms | Chia sẻ Event theo lô, quét idle tập trung, hạn chế timer thừa |

Có nhiễu giữa các lần chạy. Lần đầu và hai lần sau có số lượt KV khác nhau. Số liệu phù hợp với giả thuyết rằng bớt sao chép và giảm callback giúp hạ chi phí. Cần lặp A/B xen kẽ trên máy ổn định để ước lượng riêng tác dụng của từng thay đổi.

## 4. Khôi phục, bộ nhớ và tính đúng

- Khởi chạy mới từ 100.000 frame SET riêng biệt, value 32 byte, từ lúc tạo tiến trình đến READY, lần lượt 0,4698, 0,4879 và 0,4922 giây. Sau mỗi lượt kiểm DBSIZE và giá trị cuối. Có thể tận dụng page cache, chưa đo cold boot hoặc replay 100.000 document.
- Chế độ always phục hồi đủ 10.000 key có ACK sau SIGKILL, so cả giá trị từng key. Lô ghi thêm không nhận ACK có thể tồn tại một phần. Kiểm thử riêng cắt từng vị trí frame cuối, lật bit, lỗi đồng bộ và thay file khi có ghi mới.
- Chạy `uv run pytest -q tests/chaos/test_kill.py -k interrupted` với `always`. Client gửi 256 giao dịch theo lô 64, dừng tiến trình bằng SIGKILL khi đã đọc 205 phản hồi EXEC. Mỗi giao dịch tăng bộ đếm, cập nhật hai khóa, tạo một biên nhận bằng MSETNX và thay nội dung tài liệu. Sau khi mở lại AOF, bộ đếm phải nằm trong khoảng 205 đến 256. Cả hai khóa phải bằng bộ đếm, chỉ các biên nhận từ 1 tới số đó được tồn tại và truy vấn phải tìm được phiên bản tài liệu cuối, không còn phiên bản trước. Cả năm lần lặp đều đạt. Các giao dịch chưa đọc được phản hồi vẫn có thể đã lưu bền.
- Chạy `uv run pytest -q tests/chaos/test_rewrite_crash.py` để [ngắt tiến trình ở sáu điểm thu gọn](../tests/chaos/test_rewrite_crash.py). Sau khi chụp ảnh, một client bên ngoài gửi giao dịch gồm ghi đè, xóa tài liệu và thêm tài liệu mới. Khi nhận đủ phản hồi EXEC ở chế độ `always`, tiến trình thử gửi SIGKILL lần lượt lúc ảnh đã sẵn sàng, trước và sau fsync phần ghi thêm, trước và sau thay tên, sau fsync thư mục. Năm lượt chạy độc lập đều phục hồi đúng ở cả sáu điểm. Mỗi ca kiểm tra inode, dọn tệp tạm, toàn bộ key, giá trị và tìm không dấu sau replay. Hệ điều hành vẫn chạy trong suốt phép thử.
- Mô hình mất điện giữ phần dữ liệu đã qua fsync. Trong khoảng trống trước lần đồng bộ tiếp, lệnh đã xác nhận được giữ ở `always` và có thể mất ở `everysec` hoặc `no`.
- Thử nghiệm [viết lại AOF qua TCP](../tests/chaos/test_power_model.py) theo dõi riêng nội dung đã đồng bộ của từng tệp và tên tệp đã đồng bộ trong thư mục. Sau khi ghi ảnh chụp, client thêm một key và xóa một key trong lúc nhật ký cũ vẫn nhận ghi. Với `always`, mô hình phục hồi đúng các lệnh đã xác nhận trong năm trường hợp gồm gián đoạn ngay trước hoặc sau `fsync` phần ghi thêm, lỗi đổi tên, lỗi đồng bộ thư mục sau đổi tên và chuyển tệp thành công. Kiểm tra lại sau khi khởi động lại và ghi thêm một key.
- Thử nghiệm [tạo đường dẫn AOF](../tests/unit/test_aof.py) chèn lỗi đồng bộ ngay sau khi tạo từng cấp của `data/db`. Lần mở lại phải đồng bộ tên thư mục còn thiếu trước khi tạo nhật ký. Chạy cả hai nhóm bằng `uv run pytest -q tests/chaos/test_power_model.py tests/unit/test_aof.py`. Chưa thử ngắt điện thiết bị thật.
- 20 client cùng đọc số dư ban đầu, mỗi client trừ 5 lần bằng WATCH và retry. Kết quả 100 về 0 cả trước lẫn sau replay, có ít nhất 19 lần xung đột.
- Tập 50.000 tài liệu dùng 82.601.920 byte logic (78,78 MiB), RSS đỉnh tiến trình server 107.339.776 byte (102,37 MiB). RSS đỉnh trên Linux có thể chịu ảnh hưởng high-water mark của tiến trình cha khi fork. Chi phí logic của mỗi key là `128 + len(key) + len(body)` cộng `96 + 16 × len(term)` cho từng từ phân biệt của tài liệu. Đây là quy tắc hạch toán có thể tái lập. Để chặn RSS thực cần thêm giới hạn từ OS hoặc container và khoảng trống cho allocator, socket, index, snapshot và journal.
- Bốn chu kỳ tạo rồi xóa 2.500 tài liệu đều trả key, từ, nhánh trie và byte logic về 0. `tracemalloc` ghi chênh lệch còn sống 1.847 byte ở cuối so với sau vòng đầu. Phép thử ngắn chưa chứng minh hoàn toàn không rò bộ nhớ. [Kết quả](memory.txt).
- `uv run python -m benchmarks.memory` còn đo thời gian gọi `Store.expire` khi một key trong 100.000 key liên tục được gia hạn. Mỗi lượt lấy riêng 100 lần gọi có dựng lại heap trong 6.601 lần đặt hạn. Trung vị ba lượt trên lõi `01898bd` lần lượt là 2.149,49, 2.210,22 và 2.131,78 µs. Khi chỉ xét các key từng hẹn giờ ở mật độ thấp, kết quả là 3,80, 3,94 và 3,85 µs. Phép đo dùng đồng hồ TTL cố định, tắt `tracemalloc` và không tính TCP hay ghi AOF.
- Docker Compose 2.26.1 chấp nhận cấu hình cục bộ. Trên GitHub Actions, job `container` của commit `7157ae3` chạy `docker compose up -d --build --wait`, nhận trạng thái Healthy qua PING và kiểm tra UID 10001 trong container. Trường `.Size` của `docker image inspect` trên runner `ubuntu-latest` là 43.136.664 byte, dưới ngưỡng 150.000.000 byte. Con số này phụ thuộc bản image nền và cách Docker lưu các lớp trên runner. Dùng lệnh trong README để đo lại trên máy đích.

## 5. Độ trễ GET khi tìm kiếm và thu gọn AOF

Trên 20.000 tài liệu, khi một kết nối gửi liên tiếp 16 truy vấn khớp toàn bộ tập dữ liệu, p99 của GET ở kết nối khác giảm từ 68,04 xuống 12,66 ms. Máy chủ kiểm tra thời gian sau mỗi lệnh và nhường event loop nếu lượt xử lý đã dùng 2 ms. Một lệnh đơn hoặc một EXEC có thể vượt mốc này.

![So sánh p99 GET với hai tải tìm kiếm rộng](get-p99.svg)

| Tải đồng thời | p99 GET trước (ms) | p99 GET sau (ms) | p50 lô tìm kiếm trước (ms) | p50 lô tìm kiếm sau (ms) |
|---|---:|---:|---:|---:|
| Chỉ GET | 1,55 | 1,78 | — | — |
| Từ hiếm, 200 kết quả | 1,91 | 2,02 | 1,78 | 1,85 |
| Từ phổ biến, 20.000 kết quả | 68,04 | 12,66 | 54,54 | 55,87 |
| Từ phổ biến và BGREWRITEAOF | 52,45 | 12,62 | 54,02 | 56,81 |

Chạy `uv run python -m benchmarks.mixed --runs 3`. Mỗi lượt tạo một server TCP riêng với `everysec`, nạp xen kẽ tài liệu 8 và 64 token, làm nóng rồi chạy bốn ca. Kết nối thứ nhất phát GET mỗi 2 ms trong 2 giây, tiếp tục gửi khi còn phản hồi chưa về. Độ trễ tính từ thời điểm dự kiến gửi đến lúc đọc đủ phản hồi. Kết nối thứ hai phát 16 lệnh FT.SEARCH mỗi 250 ms, kiểm tổng số kết quả và ID đứng đầu với LIMIT 0 1. Ca cuối gửi một BGREWRITEAOF qua kết nối thứ ba ở mốc 995 ms và kiểm tra trạng thái hoàn tất.

Mỗi ô là trung vị của ba lượt. Dùng cùng chương trình đo với lõi trước thay đổi (`238c5a0`) và sau thay đổi, chạy theo thứ tự trước, sau, sau, trước, trước, sau. [Dữ liệu từng lượt](benchmark-mixed.csv) có cả p99 độ trễ phát lệnh phía client. Một lượt có p99 phát GET chậm 11,01 ms. Các ca nhẹ và thời gian hoàn thành cả lô tìm kiếm có trung vị cao hơn sau thay đổi. Mỗi lượt chỉ có tám lô tìm kiếm, vì vậy cần đo dài hơn để đánh giá các chênh lệch nhỏ. Kết quả ca cuối đo toàn bộ cửa sổ 2 giây, bao gồm cả thời gian trước và sau khi thu gọn.

## 6. Cách diễn giải số đo

Dashboard hiển thị thời gian thực thi lệnh trong RAM của tối đa 2.048 mẫu gần nhất. Benchmark KV đo từ lúc gửi tới khi đọc xong phản hồi. Chỉ số trong RAM loại trừ chờ đĩa, phần lớn chi phí mạng và chờ trước khi phân phối lệnh. Thao tác INFO định kỳ tự phát sinh lưu lượng. Chỉ dùng số từ phía client cho mục tiêu latency đầu cuối.

## 7. Thử tải kéo dài và phục hồi bản sao nhật ký

Trên Linux, chạy thử nhanh với `uv run python -m benchmarks.soak --seconds 10 --interval 3 --fsync always`. Để theo dõi trong hai giờ, dùng `uv run python -m benchmarks.soak --seconds 7200 --interval 60`. Mặc định là `everysec`. Mỗi lượt tự tạo một máy chủ loopback và thư mục tạm riêng. Kết quả là từng dòng JSON để giữ được các mẫu nếu lượt chạy bị ngắt.

Chương trình thay vòng 1.024 tài liệu, mỗi lần ghi tạo 32 từ riêng biệt. Mỗi lô gồm 16 lần ghi và một INFO, nghỉ 100 ms giữa các lô. Đỉnh số frame chờ và số byte chưa ghi chỉ tính trên các mẫu INFO trong khoảng vừa qua. RSS hiện tại đọc từ `/proc/<pid>/statm` của tiến trình máy chủ. Tốc độ tăng kích thước tệp là chênh lệch ròng, có thể âm sau thu gọn.

Mỗi khoảng đo kiểm tra số khóa, tài liệu, từ và ID trả về cho từ đầu tiên của từng phiên bản còn sống. Sau đó yêu cầu BGREWRITEAOF nếu lượt trước đã xong và còn thời gian chạy. Khi hết thời gian, đo từ lúc yêu cầu dừng đến khi tiến trình thoát, sao chép nhật ký đã đóng, khởi động tiến trình mới từ bản sao, kiểm tra lại các điều kiện và nội dung tệp. Thời gian khởi động kết thúc khi nhận READY. Thử nghiệm này có dừng ghi trước khi sao lưu và không mô phỏng mất điện.

Để giữ tệp khi tiến trình bị ngắt, chọn một thư mục **chưa tồn tại** trên ổ lưu trữ bền vững. Thư mục cha phải có sẵn. Ví dụ trên Linux, chạy từ thư mục dự án với đường dẫn nằm ngoài Git.

```sh
uv run python -m benchmarks.soak --seconds 900 --interval 30 --state-dir ../soak-01 > ../soak-01.log
uv run python -m pyredisearch.backup check ../soak-01/soak.aof
uv run python -m pyredisearch.backup check ../soak-01/soak.aof.copy
```

Thư mục mới chỉ cho chủ sở hữu truy cập. Mỗi lần đo cần một thư mục riêng. Chỉ kiểm tra tệp sau khi máy chủ đã dừng. Bản sao được tạo sau khi ghi xong. Chương trình so sánh SHA-256 của hai tệp sau phục hồi. Dòng JSON cuối có `verified_documents` và `sha256` khi thành công. Nếu bị ngắt giữa chừng, giữ nguyên bản gốc để kiểm tra phần đuôi. Không cộng thời gian giữa các lần chạy.

### Nối dữ liệu từ lượt bị ngắt

Khi máy chủ cũ đã dừng, có thể bắt đầu một lượt mới từ AOF nguyên vẹn của bài thử. Chỉ dùng nhật ký thử tải do mình tạo.

```sh
uv run python -m benchmarks.soak --resume-from ../soak-01/soak.aof --state-dir ../soak-02 --seconds 900 --interval 30 > ../soak-02.log
```

Chương trình đọc nguồn ở chế độ chỉ đọc và phục hồi sang thư mục mới. Trước khi ghi tiếp, chương trình kiểm tra từng ID và toàn bộ 32 từ trong mỗi tài liệu còn sống, kể cả khi lô cuối chưa đủ 16 lệnh. Từ chối tệp rỗng, frame dở dang, khoảng trống trong vòng hiện tại, sai nội dung, sai kiểu hoặc có TTL. Không tự sửa tệp nguồn. Nếu thiếu nguyên một số frame cuối mà vòng còn lại vẫn hợp lệ, cần đối chiếu với số đo hoặc SHA-256 độc lập để biết có mất dữ liệu hay không.

Mỗi dòng JSON của lượt nối có `source_sha256` và `initial_writes`. Số lần ghi mới bằng `writes - initial_writes`. Thời gian, RSS và số lần yêu cầu thu gọn tính riêng cho tiến trình mới. Hai lượt nối dữ liệu không chứng minh bộ nhớ ổn định trong một tiến trình chạy liên tục.

### Kết quả 15 phút trên Linux x86-64

Lượt độc lập tại `83e7823`, Python 3.13.5, `everysec`, 900 giây, lấy mẫu mỗi 30 giây. Đã [ghi lại 30 mẫu](benchmark-soak.csv). Phiên bản này dùng thư mục riêng do người chạy chuẩn bị. SHA-256 được đối chiếu riêng bằng `backup check`.

| Phép đo | Kết quả |
|---|---:|
| Thời gian và số lần ghi | 900,084 giây, 135.456 lần |
| Số yêu cầu thu gọn | 29 |
| RSS thấp nhất và cao nhất | 38.486.016 – 40.550.400 byte |
| Dung lượng logic tại cả 30 mẫu | 11.700.138 byte |
| Kích thước AOF tại các mẫu | 2.639.954 – 3.210.268 byte |
| Đỉnh hàng đợi quan sát được | 16 frame, 9.200 byte |
| Dừng máy chủ | 164,567 ms |
| Khởi động từ bản sao đến READY | 1.174,157 ms |

RSS ở cả 10 mẫu cuối là 40.550.400 byte. Sau phục hồi có đủ 1.024 tài liệu và 32.768 từ. Hai tệp có cùng SHA-256 và kích thước 2.971.178 byte. Kết quả chỉ mô tả một lượt 15 phút với tải giới hạn, chưa đủ để kết luận về rò rỉ bộ nhớ khi chạy dài ngày.

## 8. Đồng bộ lại khi bỏ lỡ một giao dịch

Chạy `uv run python -m benchmarks.reconnect --runs 3`. Trong một tiến trình Python, tạo node chính và bản sao dùng TCP loopback qua một kết nối trung gian đếm byte. Nạp trước 20.000 tài liệu, đợi bản sao sẵn sàng rồi chủ động ngắt kết nối. Cảnh báo mất liên kết ở bước này là dự kiến. Trong thời gian gián đoạn, thực hiện một EXEC gồm thay tài liệu, xóa khóa và đổi tài liệu khác thành chuỗi. Kiểm SHA-256 trên các cặp khóa và giá trị đã mã hóa theo thứ tự khóa sau khi đồng bộ, đồng thời kiểm tra kết quả tìm kiếm. Không bật AOF trong phép đo này.

| Giao thức | Lần đầu (byte) | Nối lại (byte) | Thời gian ngừng đọc từng lượt (ms) | Trung vị (ms) |
|---|---:|---:|---|---:|
| v1 tại `c27e7f8` | 997.803 | 997.758 | 948,43 · 1.015,58 · 846,83 | 948,43 |
| v2 | 1.157.848 | 166 | 504,39 · 501,44 · 503,20 | 503,20 |

Số byte tính một chiều từ node chính đến bản sao, gồm mô tả và mốc kết thúc, chưa tính tiêu đề TCP/IP. V2 thêm 8 byte cho mỗi bản ghi và 45 byte cố định ở lần đầu. Khi nối lại, cả ba lượt chỉ truyền một frame giao dịch. Thời gian tính từ lúc quan sát bản sao mất liên kết đến khi quan sát thấy sẵn sàng, gồm khoảng chờ thử lại 500 ms. Không tính thời gian phát hiện sự cố. Khi mất nhiều cập nhật hơn sức chứa cửa sổ hoặc node chính khởi động lại, vẫn cần tải toàn bộ.

## 9. Bộ nhớ còn giữ khi kết nối ngừng gửi

Chạy `uv run python -m benchmarks.idle` trên Python 3.13. Tạo 24 kết nối TCP loopback rồi mới bật `tracemalloc`. Từng kết nối lần lượt ghi 1 MiB vào cùng khóa `same`, nhận OK và giữ socket mở. Đợi 100 ms, thu gom rác và đo chênh lệch so với lúc trước ghi. Mỗi hàng dưới đây là trung vị ba lượt, xen kẽ mã tại `69a72bc` và bản đã sửa. Cả hai đều giữ một giá trị sống với chi phí logic 1.048.708 byte.

| Cấu hình | Byte còn giữ trước | Byte còn giữ sau | Đỉnh trước (byte) | Đỉnh sau (byte) |
|---|---:|---:|---:|---:|
| Tắt AOF | 53.343.507 | 1.094.798 | 53.607.315 | 3.281.621 |
| AOF với fsync no | 78.568.574 | 1.089.706 | 79.619.400 | 4.329.898 |

Bản cũ giữ lại dữ liệu đã phân tích, hiệu ứng và bản ghi cuối trên từng kết nối. Worker đĩa cũng giữ tham chiếu tới bản ghi cuối sau khi xong lô. Giải phóng các tham chiếu này trước lần chờ kế tiếp giảm 98,6% số byte còn giữ với AOF trong phép đo trên. Số đo gồm phân bổ Python của cả client lẫn server trong cùng tiến trình. RSS, bộ đệm kernel và trường hợp ghi đồng thời cần đo riêng.

## 10. Phủ định lồng nhau trên 50.000 tài liệu

Máy chủ giữ tập ID cần loại cho mỗi biểu thức phủ định. Khi hai lần phủ định triệt tiêu nhau, có thể dùng lại danh sách của từ gốc. Với `NOT a AND NOT b`, máy chủ gộp hai tập loại trước khi duyệt tài liệu sống. Khi cần chấm điểm, các từ dương vẫn lấy từ cây truy vấn gốc.

Chạy `uv run python -m benchmarks.boolean`. Mỗi lượt tạo máy chủ loopback riêng, AOF `everysec`, cùng tập dữ liệu mục 2. Một client redis-py qua TCP, 10 lần làm nóng và 120 mẫu mỗi truy vấn với `WITHSCORES LIMIT 0 10`. Mỗi ô là trung vị của ba giá trị p95. Đo theo thứ tự trước, sau, sau, trước, trước, sau. Mốc trước là `3943667`. Có một tiến trình thử ghi dài hạn riêng chạy song song trên cùng máy Linux x86-64 với Python 3.13.5.

| Truy vấn | Số kết quả | p95 trước (ms) | p95 sau (ms) |
|---|---:|---:|---:|
| `NOT NOT code17` | 50 | 9,9757 | 0,2233 |
| `NOT (NOT code17 AND NOT topic8)` | 550 | 10,8814 | 0,5153 |
| `NOT topic7 AND NOT topic8` | 49.000 | 14,0597 | 5,8158 |
| `NOT python` | 0 | 4,1809 | 0,1427 |
| `NOT missing` | 50.000 | 9,4712 | 3,3871 |
| `topic7 AND dữ NOT mạng OR topic8` | 500 | 0,7352 | 0,6778 |

[Đủ 10 truy vấn và 6 lượt đo](benchmark-boolean.csv). Với mỗi truy vấn, SHA-256 tính trên chuỗi `repr` của các phản hồi liên tiếp, gồm cả lần làm nóng và các trang 100 kết quả đến hạng 1.000 hoặc hết tập khớp. Tính mã băm và kiểm tra phân trang ngoài khoảng đo. Cả sáu lượt đều cho cùng chữ ký từng truy vấn. Để đối chiếu, dùng cùng phiên bản Python và redis-py.

Kết quả cải thiện rõ nhất khi phủ định lồng nhau trên tập nhỏ. Truy vấn phủ định khớp gần như mọi tài liệu vẫn phải duyệt nhiều ID. Có dao động giữa các lượt, ví dụ p95 của truy vấn 500 kết quả sau thay đổi dao động từ 0,6747 đến 2,5321 ms. Không suy rộng thành cam kết độ trễ dưới tải đồng thời.

## 11. GET khi truy vấn nhiều từ

Chạy `uv run python -m benchmarks.wide` trên Linux x86-64, Python 3.13.5, AOF `everysec`. Máy chủ có 20.000 tài liệu cùng độ dài. Mỗi ca phát 1.000 GET cách nhau 2 ms và 10 truy vấn FT.SEARCH cách nhau 200 ms từ kết nối khác. Độ trễ tính từ thời điểm dự kiến gửi. Một lượt truy vấn làm nóng cung cấp 10 ID và điểm cần đối chiếu cho cả ca. Đã so SHA-256 của phản hồi giữa các lượt. Tất cả truy vấn khớp 20.000 tài liệu.

| Truy vấn | p99 GET trước (ms) | p99 GET sau (ms) | p50 tìm trước (ms) | p50 tìm sau (ms) |
|---|---:|---:|---:|---:|
| Một từ chung | 21,71 | 7,44 | 6,50 | 6,83 |
| 12 từ chung, mỗi từ xuất hiện một lần | 107,81 | 4,88 | 72,26 | 5,57 |
| Một từ chung và 20 từ hiếm | 59,84 | 17,26 | 57,24 | 10,80 |
| 20 từ chia đều các tài liệu, mỗi tài liệu khớp một từ | 62,48 | 24,92 | 53,38 | 20,99 |
| Phủ định từ vắng và ba từ hiếm | 12,42 | 3,03 | 12,43 | 1,12 |

Các từ nối bằng OR. Bảng dùng trung vị của từng phân vị trong ba lượt mỗi phiên bản. [CSV của sáu lượt](benchmark-wide.csv), mốc gốc `3653b7c`. Thứ tự sau, trước, trước, sau, sau, trước. Các lượt chạy tuần tự sau một cặp làm nóng, có tải ghi dài hạn trên cùng máy. Đường xử lý một từ giữ nguyên và dùng làm đối chứng. Dao động ở ca này cho thấy p99 GET cũng chịu ảnh hưởng từ máy chạy thử. Chỉ có 10 mẫu tìm kiếm mỗi ca mỗi lượt. Không dùng p95 của 10 mẫu này làm mục tiêu vận hành.

Khi mọi từ có điểm đều xuất hiện đúng một lần trong mọi tài liệu và truy vấn khớp toàn bộ kho, BM25 giảm theo độ dài. Có thể chọn theo độ dài và ID rồi chỉ tính điểm trang cần trả. Với truy vấn mà tối đa một phần ba số cặp từ và tài liệu cần chấm có mặt trong chỉ mục, máy chủ có thể cộng trực tiếp từ danh sách ID của từng từ theo thứ tự cố định. Bảng điểm tạm giới hạn 65.536 ID. Khi không thỏa các điều kiện trên, máy chủ vẫn chấm theo từng ứng viên. Các ca có tần suất và độ dài khác nhau được kiểm riêng về tính đúng. Không áp dụng trực tiếp mức giảm trong bảng cho dữ liệu tự nhiên.

## Phát lại nhiều lần thay đổi TTL trên cùng tài liệu

Chạy `uv run python -m benchmarks.expiry_replay`. Với tài liệu còn hạn, mỗi lượt giải mã 256 frame AOF, mỗi frame 7.090 byte, cùng tài liệu 512 từ khác nhau và hạn tuyệt đối tăng dần. Phép đo gồm đọc header, kiểm tra CRC, giải mã và áp dụng vào Store. Chế độ replica kiểm tra thêm ngân sách bộ nhớ. Sau mỗi lượt, kiểm tra nội dung, thời hạn và việc dọn chỉ mục khi hết hạn.

| Trung vị 3 lượt trên cùng máy, Python 3.13.5 | Trước (µs/frame) | Tái sử dụng chỉ mục (µs/frame) |
|---|---:|---:|
| Replica | 1.307,836 | 5,763 |
| AOF | 1.279,286 | 5,762 |

Mốc trước là `6606c9a`. Chỉ tận dụng chỉ mục khi cả hai giá trị đều là tài liệu còn hạn với nội dung trùng từng byte. Kết quả đo riêng chi phí CPU trong bộ nhớ, không bao gồm TCP, đọc đĩa hay fsync. Dung lượng trên đường truyền và trong AOF vẫn như cũ.

Cùng lệnh trên còn đo `expired-aof` bằng cách phát lại 1.024 frame trong bộ nhớ với đồng hồ cố định sau hạn cuối. Trên cùng máy, trung vị ba lượt giảm từ 390,028 µs/frame ở `121308f` xuống 5,891 µs/frame. Mỗi lần phục hồi chỉ giữ nội dung của tài liệu hết hạn vừa kiểm tra thành công, tối đa 64 KiB. Nội dung trùng từng byte có thể dùng lại kết quả kiểm tra. Từng frame vẫn được kiểm tra CRC và cấu trúc. Lợi ích này phụ thuộc vào mức độ lặp nội dung trong nhật ký.

## Bộ nhớ khi trả kết quả giao dịch lớn

Chạy `uv run python -m benchmarks.replies`. Client gửi một EXEC gồm 16 MGET, mỗi MGET đọc hai lần cùng một chuỗi nhị phân 1 MiB. Client kiểm tra header, từng khối dữ liệu, CRLF, thứ tự mảng lồng nhau và phản hồi QUIT cuối pipeline. Máy chủ và client đều chạy trong một tiến trình Python 3.13.5 qua TCP loopback.

| Phép đo trên 3 lượt, 32 MiB dữ liệu mỗi lượt | Đỉnh cấp phát thêm trung vị |
|---|---:|
| Ghép toàn bộ phản hồi ở `0159ce3` | 100.674.466 byte |
| Gửi từng khối tối đa 64 KiB | 574.161 byte |

`tracemalloc` bắt đầu sau khi đã tạo giá trị và kết nối. Phép đo gồm bộ đệm Python của cả hai phía. Kết quả không đo RSS hay bộ đệm của kernel. Lợi ích lớn nhất ở đây đến từ việc tái sử dụng cùng một giá trị bất biến cho nhiều vị trí trong phản hồi. Với các khóa khác nhau bị thay thế trong lúc gửi, dữ liệu cũ vẫn phải tồn tại đến khi không còn tham chiếu.

## Đếm và xếp hạng truy vấn một từ

Chạy `uv run python -m benchmarks.term` trên Python 3.13.5 với 20.000 tài liệu có độ dài khác nhau. Mỗi truy vấn đo 100 lần trong bộ nhớ. Bảng lấy trung vị của ba trung vị, xen kẽ mã ở `1b3041e` và mã tối ưu trên cùng máy. Đơn vị là µs mỗi truy vấn. Không tính TCP, dọn TTL hay định dạng RESP2. Công cụ đối chiếu tổng, điểm và thứ tự ID với sắp xếp đầy đủ ở bốn cặp offset và count trước khi đo.

| Từ | Số tài liệu khớp | Lấy 10 trước | Lấy 10 sau | Chỉ đếm sau |
|---|---:|---:|---:|---:|
| base | 20.000 | 3.115,941 | 1.308,383 | 1,773 |
| sample | 19.800 | 3.015,823 | 1.631,219 | 1,823 |
| other | 17.777 | 2.747,193 | 2.786,032 | 1,792 |
| rare | 200 | 36,775 | 25,132 | 1,792 |

Khi từ xuất hiện đúng một lần trong từng tài liệu khớp, điểm BM25 giảm theo độ dài tài liệu. Với từ có ít nhất 128 tài liệu khớp, máy chủ kiểm tra điều kiện này rồi chọn trang theo độ dài và ID trước khi tính điểm. Trường hợp `other` có tần suất khác nhau nên vẫn tính điểm trên mọi tài liệu khớp. Thời gian đo của trường hợp này tăng khoảng 1,4%. Truy vấn `LIMIT 0 0` không xếp hạng. Trong bảng, mỗi từ đã có danh sách ID riêng nên chỉ cần đọc độ dài. Biểu thức Boolean và gộp nhiều cách viết khi tìm không dấu vẫn có thể cần duyệt tập ID.

### Tái sử dụng thứ tự khi truy vấn lặp lại

Nếu tất cả từ có điểm đều xuất hiện đúng một lần trong từng tài liệu và toàn bộ kho khớp truy vấn, các truy vấn này có chung thứ tự theo độ dài rồi ID. Chỉ mục giữ tối đa 1.000 cặp độ dài và ID, theo trang lớn nhất đã yêu cầu. Thêm, xóa, thay thế hay làm hết hạn tài liệu đều xóa danh sách này. Mỗi truy vấn vẫn kiểm tra tần suất, tính lại điểm cho trang trả về và chịu cùng giới hạn công việc. Không lưu câu truy vấn hay điểm BM25.

Trong một lần chạy `benchmarks.term` với Python 3.13.5, trung vị 100 lần lấy 10 kết quả cho `base` giảm từ 1.310,863 µs ở `8936747` xuống 77,409 µs sau khi đã dựng thứ tự. Danh sách và 1.000 tuple chiếm 64.856 byte theo `sys.getsizeof`, dùng lại các đối tượng độ dài và ID sẵn có. Truy vấn đầu tiên sau khi dữ liệu thay đổi vẫn phải chọn lại trang. Không áp dụng số đo này cho từ chỉ khớp một phần kho hay xuất hiện nhiều lần trong cùng một tài liệu.

## Đo lại với fsync always ngày 20/12/2026

Chạy `uv run python -m benchmarks.run --fsync always --runs 3` trên cùng máy Linux, Python 3.13.5, filesystem ext4, qua TCP loopback. So sánh [mốc 573d0da](benchmark-always-base.json) và [bản đã tối ưu xử lý lệnh](benchmark-always.json). Tệp `benchmarks/run.py` giống nhau ở hai lần đo. Mỗi lượt KV có 50 kết nối, 51.200 lệnh chia đều SET và GET. Bảng dùng trung vị của ba lượt cho từng chỉ số. p95 và p99 tính bằng ms của cả lô.

| Pipeline | Lệnh/s trước | Lệnh/s sau | p95 trước | p95 sau | p99 trước | p99 sau |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 31.498 | 34.201 | 2,323 | 2,098 | 3,899 | 3,273 |
| 4 | 72.667 | 71.234 | 3,541 | 4,080 | 5,985 | 4,880 |
| 16 | 96.959 | 97.115 | 10,326 | 11,432 | 25,508 | 23,736 |

Ở pipeline 4, thông lượng giảm khoảng 2%. p95 của lô 4 và 16 tăng dù p99 giảm. Thời gian trung vị khởi động và phát lại 100.000 bản ghi tăng từ 383,0 lên 392,9 ms. Ba lượt trên máy dùng chung chưa đủ để tách ảnh hưởng của lịch CPU, cache hệ điều hành và độ trễ thiết bị.

Phần tìm kiếm dùng một client, 50.000 tài liệu, 10 lượt làm nóng và 120 mẫu cho mỗi câu hỏi. Truy vấn `python` khớp cả 50.000 tài liệu và lấy 10 kết quả có điểm. p95 giảm từ 13,595 xuống 4,555 ms. Đây là trường hợp mỗi tài liệu chứa từ đó đúng một lần. Xem mục trên để đối chiếu với tần suất thay đổi.

### RESP2 với khóa ngắn

So với b8ff977, bộ phân tích đọc trực tiếp độ dài một chữ số và dùng lát cắt cho đối số tối đa 256 byte. Đo bằng `benchmarks.run.load(port, 50, depth, 2048)`, mỗi lượt khởi động máy chủ riêng với AOF mới và fsync always. Sáu cặp lượt trên loopback, đổi thứ tự hai phiên bản sau mỗi cặp. Bảng ghi trung vị thông lượng và trung vị các phân vị độ trễ mỗi lô, 102.400 lệnh mỗi lượt.

| Pipeline | Lệnh/s trước | Lệnh/s sau | p95 trước (ms) | p95 sau (ms) | p99 trước (ms) | p99 sau (ms) |
|---:|---:|---:|---:|---:|---:|---:|
| 4 | 66.669 | 77.538 | 4,697 | 3,661 | 8,115 | 5,741 |
| 16 | 97.814 | 104.936 | 11,263 | 10,697 | 18,508 | 17,490 |

Máy dùng chung có biến động. Trong lần đo ban đầu chạy riêng từng phiên bản ba lượt với 1.024 lệnh mỗi client, p95 pipeline 4 tăng từ 3,663 lên 3,978 ms. Cần đo lại trên tải thực tế trước khi chọn độ sâu pipeline.

### Bộ nhớ cây tiền tố

Chạy `python -m benchmarks.memory` trên Python 3.13.5. Tạo sẵn 40.000 từ trước khi bật tracemalloc vì bảng posting đã giữ các chuỗi này. Đo phần cấp phát còn sống ngay sau khi chèn, rồi kiểm tra thứ tự toàn bộ từ và xóa hết. Mốc so sánh là 0989368 với cùng dữ liệu và phép đo, dùng `trie.words("")` để duyệt cây cũ.

| Bộ từ | Trước (byte) | Sau (byte) | Giảm |
|---|---:|---:|---:|
| `tìmkiếm` nối số từ 0 đến 39.999 | 5.313.916 | 3.328.768 | 37,4% |
| 16 chữ cái ASCII ngẫu nhiên, seed 1234 | 119.681.728 | 6.626.818 | 94,5% |

Cây nén giữ một nút tại điểm phân nhánh hoặc nơi kết thúc từ. Nút lá chỉ tạo bảng con khi được mở rộng. Mức giảm phụ thuộc độ dài và mức dùng chung tiền tố. Các số này chỉ tính phần cây, chưa gồm tài liệu, danh sách posting và bộ nhớ khác của tiến trình. Cách tính maxmemory không đổi.

### Bộ nhớ tài liệu và chỉ mục

Chạy `python -m benchmarks.memory` trên CPython 3.13.5. Phần `document_memory` đo bằng `tracemalloc` từ trước khi tạo tài liệu đến ngay sau khi nạp xong. Mỗi mẫu dùng một kho mới và đường nạp replay, gồm nội dung gốc, các nút LRU và chỉ mục. Bảng so sánh với `0944bb8` chạy cùng hàm đo. Đơn vị là byte cấp phát Python còn sống, không phải RSS.

| Dữ liệu | Số tài liệu | Số từ phân biệt | Trước | Sau | Giảm |
|---|---:|---:|---:|---:|---:|
| 5 từ, mã lặp theo chu kỳ 1.000 | 50.000 | 1.004 | 59.369.025 | 37.745.059 | 36,4% |
| 38 từ, nhiều từ dùng chung | 10.000 | 134 | 53.533.159 | 21.494.125 | 59,8% |
| 64 từ riêng cho mỗi tài liệu | 1.200 | 76.800 | 35.730.314 | 35.087.114 | 1,8% |

Mỗi tài liệu giữ một tham chiếu cho mỗi từ phân biệt để gỡ khi xóa. Các tài liệu dùng chung chuỗi từ đã chuẩn hóa. Tần suất từng từ theo ID chỉ lưu trong bảng posting. Với nhóm đầu, số đối tượng chuỗi trong danh sách từ của tài liệu giảm từ 250.000 xuống 1.004. Khi mọi từ đều riêng, chi phí quản lý từng posting gần bằng phần tiết kiệm được. Trong ba lượt đo riêng không bật `tracemalloc`, trung vị thời gian nạp nhóm toàn từ riêng tăng từ 191 lên 212 ms. Cách tính dung lượng logic và ngưỡng đuổi LRU không đổi.
