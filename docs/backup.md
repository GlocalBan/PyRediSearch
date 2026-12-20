# Sao lưu khi đang phục vụ và phục hồi thử

Cần một node chính PyRediSearch hỗ trợ đồng bộ v2 trên máy cục bộ. Chạy các lệnh từ thư mục dự án bằng Python 3.13 trở lên. Ví dụ giữ dữ liệu ngoài kho mã và dùng một thư mục riêng cho mỗi lần sao lưu.

Khi bật ACL, dùng [cổng riêng và tệp mã của replica](access.md#bản-sao-và-sao-lưu).

Với node bật TLS, thêm [tệp CA tin cậy](access.md#mã-hóa-kết-nối-bằng-tls) bằng `--tls-ca` cho lệnh `create`. Hai lệnh `check` và `restore` làm việc trên tệp cục bộ.

## Tạo bản sao

```bash
export PYTHONPATH=src
backup_dir=$(mktemp -d)
python3.13 -m pyredisearch.backup create "$backup_dir/snapshot.aof" --port 6379 > "$backup_dir/report.json"
cat "$backup_dir/report.json"
```

Chỉ tiếp tục khi lệnh trả mã 0. Giữ tệp JSON ở nơi tin cậy riêng với bản sao. Báo cáo có kích thước tệp, SHA-256, số khóa và tài liệu còn sống lúc dựng thử, số byte logic và offset tại thời điểm chụp. Nếu cơ sở dữ liệu lớn hơn ngân sách mặc định 256 MiB, truyền cùng `--maxmemory` tính bằng byte khi tạo, kiểm tra và chạy thử.

Lệnh `create` dùng một kết nối đồng bộ trong số bốn kết nối tối đa. Lần yêu cầu v2 đầu tiên bật cửa sổ lịch sử trên máy chủ, tối đa 16 MiB. Máy chủ giữ tham chiếu đến dữ liệu đang truyền. Tiến trình sao lưu cần RAM cho một lần dựng thử đầy đủ và đủ chỗ đĩa cho ảnh mới. Nếu bị ngắt trước khi nhận đủ ảnh, lệnh thất bại. Dùng tên tệp mới khi chạy lại và giữ bản gần nhất đã kiểm tra. Thư mục tạm trong ví dụ có thể bị hệ điều hành dọn, hãy lưu bản sao dài hạn ở nơi khác.

## Kiểm tra và khởi động bản phục hồi riêng

```bash
expected=$(python3.13 -c 'import json, sys; print(json.load(sys.stdin)["sha256"])' < "$backup_dir/report.json")
python3.13 -m pyredisearch.backup check "$backup_dir/snapshot.aof" --sha256 "$expected"
```

Lệnh `check` tính SHA-256 trên chính các byte đã dùng để dựng dữ liệu và chỉ mục trong một lượt đọc. Công cụ kiểm tra độ dài, mtime và ctime của tệp trước và sau lượt đọc. Nếu phát hiện thay đổi, lệnh dừng và không xuất báo cáo thành công. Dùng bản sao tĩnh vì kiểm tra metadata không khóa tiến trình khác đang ghi.

Dùng `restore` để dựng một AOF độc lập trong thư mục mới và khởi động ở cổng chưa có dịch vụ nào lắng nghe. Ví dụ dùng cổng 6381.

```bash
drill=$(mktemp -d)
python3.13 -m pyredisearch.backup restore "$backup_dir/snapshot.aof" \
  "$drill/appendonly.aof" --sha256 "$expected" &&
python3.13 -m pyredisearch --port 6381 --aof "$drill/appendonly.aof" --fsync always
```

Công cụ chép từng khối tối đa 1 MiB vào tệp tạm riêng trong thư mục đích. Sau khi đồng bộ xuống đĩa, công cụ phát lại tệp tạm, dựng chỉ mục, kiểm tra ngân sách và so SHA-256 với nội dung đã chép từ nguồn. Khi dùng `--sha256`, công cụ còn đối chiếu với báo cáo gốc. Nên giữ báo cáo ở nơi tin cậy vì nếu chỉ so hai tệp, một bản nguồn hợp lệ nhưng sai phiên bản vẫn có thể vượt qua kiểm tra.

Tệp đích chỉ xuất hiện sau khi kiểm tra thành công. Nếu tên đích đã tồn tại, kể cả liên kết tượng trưng hoặc tệp xuất hiện trong khi kiểm tra, công cụ không thay thế. Nếu đồng bộ thư mục cuối cùng gặp lỗi, tên đích có thể đã xuất hiện. Kiểm tra nguyên nhân trước khi dùng tệp đó. Không chạy hai tiến trình máy chủ trên cùng một tệp.

Trong terminal khác, kiểm số khóa, truy vấn đặc trưng và TTL đã biết. Thay `example` và câu tìm bằng dữ liệu có thật trong ứng dụng.

```bash
redis-cli -2 -p 6381 DBSIZE
redis-cli -2 -p 6381 TTL example
redis-cli -2 -p 6381 FT.SEARCH "du lieu" NOACCENTS
```

TTL giữ hạn tuyệt đối nên số khóa có thể giảm theo thời gian dù SHA-256 của ảnh vẫn đúng. Dừng tiến trình phục hồi bằng Ctrl+C. Chỉ mở bản chép để chạy thử vì máy chủ có thể nối thêm dữ liệu hoặc xử lý phần đuôi khi khởi động. Mỗi lần chạy lại quy trình cần thư mục mới. Tệp báo cáo và bản sao có thể chứa thông tin riêng của ứng dụng, không đưa chúng vào Git.

## Sao lưu với Compose

Compose của dự án tách cổng đồng bộ 6390 và giữ nó trên loopback trong container. Khi dịch vụ đang chạy, tạo bản sao với tên mới trong volume, sao chép ra máy chủ rồi kiểm tra lại SHA-256 bằng công cụ ở trên.

```bash
backup_dir=$(mktemp -d)
name="snapshot-$(date -u +%Y%m%dT%H%M%SZ).aof"
docker compose -f docker/compose.yaml exec -T db python -m pyredisearch.backup create "/data/$name" --port 6390 > "$backup_dir/report.json" &&
docker compose -f docker/compose.yaml cp "db:/data/$name" "$backup_dir/snapshot.aof"
```

Mỗi lần thành công sẽ để lại một ảnh trên volume. Theo dõi dung lượng trống và chỉ dọn ảnh cũ khi đã có bản sao bên ngoài được kiểm tra. Nếu chạy trực tiếp bằng Python với `--replication-port`, thay cổng 6379 ở ví dụ tạo bản sao bằng cổng riêng đó.
