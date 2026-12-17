# Điều cần nhớ

- `drain` có thể hoàn thành tức thì. Đếm lệnh mỗi lượt.
- LRU phụ thuộc lịch sử đọc. Nhật ký phải ghi nạn nhân thực tế.
- Một Event xác nhận lô có thể có nhiều người chờ. Hủy một kết nối không được hủy tín hiệu chung.
- Tách timeout đơn điệu khỏi hạn tuyệt đối được lưu.
- SIGKILL chỉ dừng tiến trình. Mất điện cần mô hình lỗi khác.
- Đếm ACK từ ngoài tiến trình, luôn ghi rõ workload của phân vị.
