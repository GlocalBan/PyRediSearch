# Lộ trình phát triển sâu cho một người

Không gắn mốc với số tuần. Mỗi bước có một tiêu chí dừng và một bằng chứng có thể đưa vào báo cáo. Giữ nhánh chính chạy được sau từng thay đổi.

## Học lại từ phiên bản 0.1

| Mốc đã có | Việc nên tự làm | Cách kiểm tra |
|---|---|---|
| PR-00 | Viết lại bằng lời điều kiện ACK của từng mode | Dự đoán kết quả mô hình mất điện |
| PR-01 | Vẽ trạng thái khi byte cuối payload là CR | Cho parser nhận từng byte, gồm CRLF rỗng của redis-cli |
| PR-02 | Tự lần theo A, B, đọc A rồi thêm C | Kiểm nạn nhân và tổng chi phí từng bước |
| PR-03 | Tưởng tượng crash ở ba điểm trong rewrite | Đối chiếu file cũ, đuôi delta và thư mục |
| PR-04 | Tính tay IDF hai tài liệu, xóa một tài liệu | So thứ tự, score, trie và df trước sau |
| PR-05 | Dự đoán WATCH khi key vắng bị tạo rồi xóa | Chạy test ABA và 20 client |
| PR-06 | Chọn pipeline theo mục tiêu độ trễ | Đọc p99 từng lượt và đồ thị thật |
| PR-07 | Ngắt TCP giữa hai node | Xác minh MASTERDOWN và chỉ đọc sau full sync |

## Những mốc nên làm tiếp

1. **PR-08 · Độ bền trước lỗi thiết bị.** Dùng máy ảo cô lập và mô hình filesystem có thể chèn lỗi. Ghi các vị trí crash trước, trong, sau replace và fsync thư mục. Đạt khi mọi ACK ở always sống sót theo mô hình lỗi đã định và các lỗi có thể tái lập từ seed. Không thử mất điện trên máy có dữ liệu cá nhân.
2. **PR-09 · Latency dưới tải hỗn hợp.** Sinh yêu cầu theo tốc độ cố định, thay đổi độ dài văn bản và độ phổ biến term. Vẽ p99 GET khi đang query rộng và compact. Chỉ cân nhắc process riêng với snapshot có phiên bản khi đã xác định CPU search là nút thắt.
3. **PR-10 · Chất lượng tìm kiếm tiếng Việt.** Tạo tập truy vấn có nhãn liên quan và quyền sử dụng rõ ràng. So sánh tách âm tiết, ghép cụm, tìm không dấu và BM25F nhiều trường. Giữ thay đổi khi nDCG@10, Recall@10 cải thiện đủ bù chi phí RSS và p95.
4. **PR-11 · Bộ nhớ và vận hành.** Chạy soak test nhiều giờ, theo dõi RSS, độ dài hàng, tốc độ tăng AOF và thời gian dừng. Đo cả tài liệu chứa nhiều từ duy nhất. Xác minh Docker non-root, hạn mức và kiểm tra bản sao lưu qua phục hồi định kỳ.
5. **PR-12 · Bản sao theo offset.** Định danh lịch sử ghi, thêm backlog hữu hạn và partial resync. Phát hiện trùng, thiếu hoặc sai thứ tự frame. Thử đứt kết nối ở mọi ranh giới batch và so digest trạng thái sau hội tụ.
6. **PR-13 · Biên tin cậy.** Trước khi triển khai trên mạng chia sẻ, thêm TLS, xác thực, phân quyền lệnh quản trị, giới hạn truy vấn và tách endpoint replication. Kiểm chứng tài khoản chỉ đọc không thể thay đổi topology.

Chưa có cam kết ACID tổng quát, quorum hoặc tự động bầu primary. Nếu mục tiêu tiếp theo là tính nhất quán mạnh, hãy đặc tả mô hình lỗi, quorum và định nghĩa ACK đa node trước khi chọn thuật toán.
