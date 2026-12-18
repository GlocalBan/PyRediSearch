# Nhật ký hiệu ứng AOF · v1

Tệp riêng của PyRediSearch trên Linux/POSIX, chỉ một writer. Header tệp là 8 byte `PYRAOF\x01\n`. Số nguyên dùng big-endian unsigned. Không dùng pickle. Một frame tương ứng một phép thay đổi hoặc một EXEC, có thể chứa nhiều hiệu ứng.

| Phần | Định dạng | Quy tắc |
|---|---|---|
| Header frame | `!III` | N byte payload, N XOR 0xffffffff, CRC32 của payload, 1 ≤ N ≤ 64 MiB |
| Một hiệu ứng | `!BIIQ` + key + body | opcode, số byte key, số byte body, hạn Unix ms. 0 nghĩa là không TTL |
| Opcode | 0, 1, 2 | xóa, chuỗi nhị phân, tài liệu UTF-8. Với xóa, body rỗng và hạn bằng 0 |

Đọc hiệu ứng đến đúng N byte. Mỗi key xuất hiện tối đa một lần cho trạng thái cuối của một lệnh. Nếu thay thế đuổi LRU, frame chứa tombstone của nạn nhân. TTL tự hết được xác định bởi thời gian tuyệt đối. Cache thứ tự đọc không lưu bền. Khôi phục xây lại index từ tài liệu, bỏ key đã hết hạn và từ chối khởi động nếu ngân sách hiện tại không đủ. Không tính lại nạn nhân LRU khi replay.

## Xác nhận

| Chế độ | Điều kiện trả thành công | Rủi ro |
|---|---|---|
| `always` | ghi đủ batch và fsync thành công | mục tiêu không mất lệnh đã ACK nếu ngăn xếp lưu trữ tôn trọng fsync |
| `everysec` | ghi đủ vào kernel. Worker đồng bộ định kỳ kể cả khi không phát sinh lệnh mới | khoảng 1 giây ở điều kiện bình thường, có thể dài hơn nếu I/O chậm |
| `no` | ghi đủ vào kernel, để OS quyết định thời điểm đồng bộ | không có RPO cố định |

Worker tuần tự nhận hiệu ứng bất biến. Giới hạn cả số frame và byte chờ. Không bỏ lệnh khi đầy hàng. Lệnh đọc phụ thuộc trạng thái chưa xác nhận đợi cùng mốc ghi. Nếu I/O ghi thất bại, khóa truy cập trạng thái, báo MISCONF và yêu cầu khởi động lại từ log đã kiểm tra. Không suy ra lệnh chưa có ACK chắc chắn thất bại. Một retry có thể gặp lệnh đã được lưu.

Nếu nhật ký chính lỗi trong lúc ghi ảnh chụp, hủy bước thay tệp. Không gửi phần ghi lỗi tới bản sao. Mỗi lệnh trong lô còn đợi ghi nhận một phản hồi lỗi theo [hợp đồng RESP2](resp2-protocol.md). Khi phục hồi, một frame EXEC bị cắt mất phần cuối phải bị loại toàn bộ. Frame đủ và hợp lệ có thể được áp dụng trọn vẹn dù lần đồng bộ báo lỗi.

## Replay và rewrite

Khi chưa có AOF, worker tạo từng cấp thư mục từ trên xuống và gọi `fsync` trên thư mục cha sau mỗi `mkdir`, trước khi tạo cấp tiếp theo. Worker cũng đồng bộ tên thư mục sâu nhất đã tồn tại vì lần khởi động trước có thể dừng ngay sau `mkdir`. Nếu đồng bộ lỗi, dừng trước khi tạo nhật ký. Cần quyền mở các thư mục cha này để đọc. Giả định thư mục làm việc, thư mục gốc và phần đường dẫn do người vận hành chuẩn bị đã bền vững.

Mỗi lần mở AOF, worker phải đồng bộ thư mục chứa tệp trước khi máy chủ nhận kết nối, kể cả khi đã có nhật ký hợp lệ. Tiến trình trước có thể đã thay tên tệp nhưng chưa kịp đồng bộ thư mục. Nếu thao tác này thất bại, dừng khởi động và nhả khóa để lần mở tiếp theo thử lại. Quy tắc này áp dụng cho cả ba chế độ và không thêm lần đồng bộ nào vào từng lệnh ghi.

1. Kiểm tra magic, độ dài, phần bù, CRC, opcode và biên tất cả payload trước khi áp dụng. EOF thiếu header frame hoặc payload cuối cho phép cắt tại đầu frame dở, fsync và log vị trí. Sai checksum dù ở frame cuối phải dừng với lỗi và giữ tệp. Không dùng CRC để xác thực đầu gửi.
2. Ở ranh giới lệnh, chụp tham chiếu đến giá trị bất biến. Lưu offset tương ứng của log cũ tại writer. Worker ghi ảnh vào tệp tạm cùng thư mục trong khi cho phép ghi mới vào log cũ.
3. Khi writer tuần tự chuyển file, chép đuôi từ offset kể trên, flush, fsync, `os.replace` rồi fsync thư mục. Ghi mới sau đó dùng file mới. Trước thay tên có thể bỏ tệp tạm mà vẫn đọc được log cũ. Khóa tiến trình riêng phải vẫn còn hiệu lực qua lần thay tên.
4. Kiểm chứng bằng truncate từng vị trí, đảo bit, ghi đồng thời với rewrite, SIGKILL sau ACK và replay 100.000 lệnh. SIGKILL không mô phỏng mất điện. Khi đánh giá không đếm lệnh còn trên đường truyền vào mẫu ACK và không dùng key bị TTL hay LRU loại.
