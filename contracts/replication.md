# Bản sao đọc thử nghiệm · v1

Dùng `--replicaof HOST PORT` trên tiến trình phụ hoặc `REPLICAOF 127.0.0.1 port` trên node RAM rỗng chạy `--no-aof`. Lệnh runtime chỉ cho phép địa chỉ loopback và không cho chuyển đổi trên node đang có dữ liệu hay journal. Chế độ bản sao không ghi AOF cục bộ. Cần đặt đồng hồ và maxmemory phù hợp ở cả hai phía. Chưa hỗ trợ nâng bản sao thành node ghi.

1. Mở TCP riêng và gửi mảng RESP2 một phần tử `PY.SYNC` làm request đầu tiên. Đây là giao thức nội bộ. Dùng trên mạng tin cậy, chưa có TLS và xác thực. Từ thời điểm chuyển chế độ, stream chỉ đi từ node chính đến node phụ.
2. Node chính chụp tập giá trị bất biến còn sống và đăng ký hàng delta trong một lượt loop. Sau khi các lệnh trước đó đạt điều kiện xác nhận của AOF, gửi `+PYRSYNC1\r\n`, từng frame đúng codec journal, sau đó gửi 12 byte 0 kết thúc ảnh. Trong quá trình này thay đổi mới tiếp tục được xếp vào hàng. Mỗi kết nối có hạn mức, client chậm phải đồng bộ lại.
3. Bản sao dựng Store riêng và chỉ công bố nguyên tử khi nhận mốc kết thúc ảnh. Tiếp theo áp dụng các frame thay đổi theo thứ tự, bảo toàn transaction. Mỗi bản ghi đợi điều kiện xác nhận của node chính trước khi gửi. Heartbeat là 12 byte 0 trong luồng delta.
4. Khi mất kết nối, từ chối đọc dữ liệu cũ bằng MASTERDOWN sau khi phát hiện, kết nối lại và đồng bộ toàn bộ. Trong lúc đồng bộ, PING và INFO vẫn sẵn sàng. Không nhận ghi và giao dịch trên bản sao. Không nhân bản Pub/Sub. Đọc có thể trễ ngay sau ghi vì ACK của node chính không đợi bản sao.
5. Test riêng snapshot, TTL, DEL, FT.ADD, READONLY và tái kết nối. Đây là bản sao đọc bất đồng bộ, không có quorum, đồng thuận, failover tự động hoặc bảo đảm đọc ngay sau ghi.
