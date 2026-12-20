# Bản sao chỉ đọc và đồng bộ tiếp sau khi mất kết nối

Dùng `--replicaof HOST PORT` trên tiến trình phụ hoặc `REPLICAOF 127.0.0.1 port` trên node RAM rỗng chạy `--no-aof`. Lệnh runtime chỉ cho phép loopback. Node có dữ liệu, journal, kết nối đang phát hoặc đã là bản sao không được đổi vai trò. Không ghi AOF trên bản sao. Hai phía cần đồng hồ và maxmemory phù hợp. Chỉ sử dụng trên mạng tin cậy. Chưa hỗ trợ quorum hay tự động chuyển vai trò.

## Tách cổng đồng bộ

Khi không bật ACL, mặc định node chính nhận PY.SYNC làm yêu cầu đầu tiên trên cổng dữ liệu. Khi đặt `--replication-port 6390`, chỉ cổng riêng trên `127.0.0.1` nhận PY.SYNC v1 và v2, kể cả khi cổng dữ liệu lắng nghe trên địa chỉ khác. Yêu cầu mở luồng trên cổng dữ liệu bị từ chối bằng NOPERM. Cổng riêng từ chối lệnh dữ liệu, quản trị và pipeline. Nếu không mở được cả hai cổng, máy chủ nhả các socket cùng khóa AOF trước khi báo lỗi.

Ví dụ trên cùng máy, chạy node chính với `--port 6379 --replication-port 6390`, node phụ với `--port 6380 --replicaof 127.0.0.1 6390`. Ứng dụng tiếp tục gửi lệnh đến 6379 hoặc đọc tại 6380. Dùng cổng 6390 khi sao lưu. Các tiến trình cùng máy có thể kết nối loopback. Chỉ dùng cấu hình này trong môi trường cục bộ tin cậy.

Khi [bật ACL](../docs/access.md), cổng dữ liệu từ chối mở luồng ngay cả khi chưa cấu hình cổng riêng. Trên cổng riêng, client gửi `AUTH replica token` và phải nhận `+OK` trước khi gửi PY.SYNC. Nếu cùng lần đọc đã có byte sau AUTH, máy chủ trả lỗi và đóng kết nối trước khi cấp luồng. TCP có thể chia dữ liệu thành nhiều lần đọc, nên phía gửi luôn phải tự đợi phản hồi. Nếu thiếu AUTH hoặc sai thông tin, máy chủ báo lỗi và đóng socket. Không mở ảnh hay hàng delta trước khi xác thực thành công. Các quy tắc dưới đây áp dụng sau bước này.

Khi bật TLS, bản sao dùng `--upstream-ca` và công cụ sao lưu dùng `--tls-ca` để kiểm tra chứng chỉ và tên hoặc IP nguồn trước mọi AUTH và PY.SYNC. Không có bản tin bắt tay dạng rõ trên cổng TLS. Chỉ tùy chọn khởi động mới nhận đường dẫn tệp CA và mã truy cập, lệnh REPLICAOF vẫn chỉ phục vụ trường hợp loopback không yêu cầu chúng.

## Trạng thái và giới hạn

Mỗi lệnh làm thay đổi dữ liệu sinh một frame chứa các hiệu ứng cuối cùng. Một EXEC làm thay đổi nhiều khóa cũng chỉ tăng offset một lần. Không tăng offset cho GET, heartbeat, thu gọn AOF hoặc TTL tự hết hạn. Hạn chót trong frame là thời điểm tuyệt đối. Offset đếm frame của phiên chạy, không phải vị trí byte trong tệp hay bằng chứng fsync.

Sau yêu cầu v2 hợp lệ đầu tiên, máy chủ giữ một ID lịch sử ngẫu nhiên 16 byte và tối đa 4.096 frame gần nhất với tổng dung lượng tối đa 16 MiB. Chỉ loại frame nguyên vẹn từ đầu hàng. Một frame lớn hơn ngân sách làm rỗng cửa sổ. Giới hạn này độc lập với maxmemory của kho và áp dụng cả khi mất mọi kết nối. Mỗi máy chủ nhận tối đa bốn kết nối phát đồng thời. Hàng gửi riêng của từng kết nối cũng giới hạn 4.096 frame và 16 MiB. Nếu hàng đầy, máy chủ ngắt kết nối chậm.

Trước khi áp dụng một frame, bản sao phân tích mọi tài liệu rồi chốt một mốc thời gian chung để dọn khóa cũ đã hết hạn, tính dung lượng và xét hạn các giá trị mới. Trừ chi phí các khóa bị thay thế hoặc xóa, cộng chi phí giá trị mới còn hạn, kể cả chỉ mục. Một lệnh xóa ở cuối frame có thể giải phóng chỗ cho lệnh thêm ở đầu frame. Nếu vượt hạn mức, giữ các khóa còn sống, điểm tìm kiếm và hạn dùng trước frame. Không chọn nạn nhân LRU ở bản sao. Bỏ con trỏ để lần kết nối sau xin ảnh đầy đủ. Giới hạn này tính theo dung lượng logic, chưa tính bộ đệm mạng và RAM tạm khi phân tích. Khi đọc AOF từ đĩa, chỉ kiểm tra dung lượng sau khi phát lại hết nhật ký vì các frame sau có thể giải phóng dung lượng.

Khi phát hiện mất kết nối, bản sao trả MASTERDOWN cho truy vấn dữ liệu và thử nối lại sau 0,5 giây. PING và INFO vẫn dùng được. Không cho ghi hoặc thực thi giao dịch trên bản sao. Không nhân bản Pub/Sub. ACK của node chính không đợi bản sao nên việc đọc có thể trễ.

## Giao thức nội bộ v2

Yêu cầu mở luồng là mảng RESP2 gồm `PY.SYNC`, ID lịch sử dạng bytes và offset đã áp dụng dạng số nguyên không dấu 8 byte. Khi chưa có trạng thái dùng ID rỗng và offset 0. Luồng sau đó chỉ đi từ node chính đến node phụ. Mọi số nguyên nhị phân dùng thứ tự byte mạng.

1. Node chính chốt offset đích và đăng ký hàng nhận thay đổi mới trong cùng lượt event loop. Nếu ID khớp và toàn bộ phần thiếu nằm trong cửa sổ, nó chọn các frame sau offset đã nhận đến đích, kể cả trường hợp không thiếu gì. Nếu máy chủ vừa khởi động lại, ID khác, offset vượt đích hoặc thiếu lịch sử, nó chụp lại toàn bộ tập giá trị sống.
2. Sau khi các lệnh tới mốc chốt đạt điều kiện xác nhận AOF, gửi `+PYRSYNC2\r\n`, tiếp theo là phần mô tả dài 33 byte gồm chế độ một byte (0 toàn bộ, 1 nối tiếp), ID 16 byte, offset đích và số frame, mỗi số 8 byte. Cuối phần mô tả là CRC32 của 33 byte đó, dài 4 byte.
3. Mỗi bản ghi gồm số thứ tự 8 byte và một [frame AOF](aof-format.md). Với ảnh toàn bộ, đánh số cục bộ từ 1. Mỗi frame của ảnh chứa đúng một giá trị, cấm tombstone và cấm lặp khóa trên toàn ảnh, kể cả khóa hết hạn trong lúc truyền. Tổng kích thước các frame của ảnh không được vượt maxmemory của bên nhận. Bản sao và công cụ sao lưu dành trước tối thiểu 29 byte cho mỗi frame còn lại (12 byte header và 17 byte hiệu ứng). Nếu số lượng trong manifest hoặc độ dài trong header vượt phần còn trống, bên nhận từ chối ngay trước khi đọc payload. Các delta sau ảnh có thể sửa lại khóa hoặc xóa nó. Với phần nối tiếp, số đầu tiên bằng offset đã áp dụng cộng 1. Kết thúc bằng offset đích và 12 byte 0. Từ đây, mỗi thay đổi trực tiếp mang offset kế tiếp và chỉ được gửi sau khi đạt điều kiện ACK của journal. Heartbeat gồm offset mới nhất đã gửi và 12 byte 0.
4. Bản sao kiểm tra ID, số lượng, thứ tự, CRC, hạn mức và mốc kết thúc. Ảnh toàn bộ được dựng trong Store riêng và chỉ công bố khi nhận đủ. Khi nối tiếp, bản sao áp dụng lên Store đang bị khóa đọc và chỉ tăng offset sau mỗi frame hoàn chỉnh. Nếu đứt giữa chừng, có thể nối từ frame cuối đã áp dụng. Khi việc áp dụng gây lỗi hoặc vượt bộ nhớ, bỏ con trỏ để buộc tải lại toàn bộ. Không mở đọc cho tới khi nhận đúng mốc kết thúc.
5. Máy chủ vẫn phục vụ client v1 gửi mảng một phần tử `PY.SYNC`. Phản hồi v1 bắt đầu bằng `+PYRSYNC1\r\n`, gồm các frame AOF không có số thứ tự, 12 byte 0 kết thúc ảnh rồi các thay đổi và heartbeat 12 byte 0. V1 luôn tải toàn bộ. Nâng cấp node chính trước các bản sao vì bản sao mới yêu cầu v2.

## Quan sát

`INFO` có `replica_link_up`, `replica_full_syncs`, `replica_partial_syncs`, `replica_deltas`, `replication_offset`, `replication_backlog_frames` và `replication_backlog_bytes`. Số delta trên bản sao gồm cả frame bù sau khi nối lại. Trên node chính, offset đã cấp và cửa sổ có thể bao gồm lệnh đang chờ đĩa. Máy chủ không gửi các lệnh đó qua mốc đồng bộ khi journal báo lỗi. Xem [kết quả đo](../docs/benchmark.md) và [các ca ngắt luồng](../tests/unit/test_sync.py).
