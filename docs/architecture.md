# Quyết định kiến trúc

## ADR-01 · Một event loop sở hữu trạng thái

Luồng xử lý một lệnh là parse, kiểm tra, thực thi đồng bộ, phát sinh bản ghi rồi đợi mốc ghi trước khi trả kết quả. Những hàm thay đổi KV, TTL, LRU, index và WATCH không có điểm treo coroutine. Cách này giảm tranh chấp khóa, vẫn phải giới hạn chi phí truy vấn CPU. Không chia sẻ dict động với worker.

## ADR-02 · Tách I/O và bảo toàn thứ tự

Worker nhận việc tuần tự, gom lệnh để chia chi phí fsync. Khi ghi chậm, ngừng nhận thêm việc vào hàng đợi. Giao việc ghi đĩa qua `asyncio.to_thread`. Thời gian đợi xác nhận có thể tăng dù PING vẫn phản hồi nhanh. Một lần chụp ảnh bất biến đánh đổi dung lượng tạm và chi phí duyệt dữ liệu để rút ngắn thời gian khóa đường ghi khi compact.

## ADR-03 · RESP2 và TCP

Dùng giao thức có khung theo độ dài, hỗ trợ client chuẩn, pipeline và dữ liệu nhị phân. Mỗi kết nối có parser riêng, giới hạn đầu vào và đầu ra. Chỉ hỗ trợ tập lệnh trong contracts. Dashboard là client quan sát độc lập.

## ADR-04 · Vòng đời key

KV là nguồn dữ liệu gốc. Posting, trie, số liệu độ dài tài liệu đều là cấu trúc dẫn xuất. Mỗi mutation phải gỡ thông tin cũ, thay dữ liệu và thông báo người đang WATCH trong cùng lượt. TTL có hai đường xử lý, kiểm tra tại lúc truy cập và dọn chủ động theo deadline bằng heap. Việc sắp hạn thay cho lấy mẫu cho phép gỡ đúng hạn và kiểm thử xác định, đổi lại là chi phí heap O(log n).

## ADR-05 · Mở rộng theo bằng chứng

Một người có thể vận hành một node, không phải phối hợp triển khai nhiều dịch vụ. Chỉ mở rộng sang bản sao đọc sau khi có kiểm thử nhất quán trên node chính. Đồng bộ bất đồng bộ chấp nhận đọc trễ. Chưa coi bản sao là cơ chế failover bảo toàn mọi ACK.

## Sơ đồ PlantUML

[Tổng thể](architecture.puml) · [Xác nhận AOF](sequence-aof.puml) · [TTL trước BM25](sequence-search.puml).

Khi bắt đầu, worker có quyền sử dụng Store riêng để replay trước khi mở socket. Sau thời điểm READY, event loop tiếp quản độc quyền. Bản sao xây một Store tạm trước khi thay tham chiếu. Worker rewrite chỉ nhận tập tham chiếu tới Value bất biến.

## Giới hạn tài nguyên

- Tối đa 512 kết nối. Sau mỗi lệnh, máy chủ kết thúc lượt của kết nối khi đạt 32 lệnh, khoảng 256 KiB phản hồi hoặc 2 ms xử lý. Một lệnh riêng lẻ có thể vượt ngưỡng. EXEC luôn chạy trọn giao dịch trước khi nhường event loop. Ngắt client không hoạt động sau khoảng 120 giây, trừ subscription và stream replica.
- Hàng journal chứa tối đa 4.096 frame chờ. Ngưỡng 32 MiB tính cả lô đang ghi để tạm dừng lệnh kế tiếp. Có thể vượt ngưỡng thêm một frame, mỗi frame tối đa 64 MiB. Đây là backpressure theo ngưỡng, không phải trần RSS.
- Mỗi phiên theo dõi tối đa 256 key và 256 kênh. Một transaction có tối đa 16 lệnh và tổng nội dung request 2 MiB. Không cho lồng MULTI hoặc chèn lệnh quản trị, WATCH và Pub/Sub vào transaction. Đóng socket người nhận Pub/Sub quá chậm.
- Tối đa bốn kết nối nhận replication, mỗi kết nối chịu giới hạn 4.096 delta và 16 MiB chờ. Sau khi có kết nối v2, node chính giữ thêm cửa sổ chung tối đa 4.096 frame và 16 MiB. Khi nối lại, [giao thức bản sao](../contracts/replication.md) chỉ tải toàn bộ nếu không thể bù phần thiếu.
- Mỗi 50 ms, lấy tối đa 128 mục đã đến hạn ra khỏi heap. Trước tìm kiếm, DBSIZE và chụp ảnh, dọn hết hạn đã đến. Khi xóa key cuối cùng có TTL, xóa luôn các mục hẹn giờ cũ, kể cả lúc phục hồi hoặc nhận thay đổi từ node chính.
- Khi số mục trong heap lớn hơn hai lần số key có TTL cộng 64, dựng lại heap từ các hạn hiện tại. Nếu số mục không quá 1/16 tổng số key, chỉ tra cứu các key phân biệt trong heap. Với mật độ cao hơn, duyệt trực tiếp các node để tránh cấp phát tập key lớn. Nhiều key hết hạn cùng lúc vẫn có thể kéo dài một lượt.
