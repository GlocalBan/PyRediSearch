# Đánh giá tìm kiếm tiếng Việt

Chạy `uv run python -m benchmarks.relevance`. [Bộ dữ liệu](../benchmarks/vietnamese.py) gồm 32 tiêu đề và đoạn văn ngắn, truy vấn và nhãn tự soạn riêng cho dự án. Có thể chạy và chỉnh sửa thử nghiệm ngay trong kho. Không lấy văn bản bên ngoài, nhật ký truy vấn hay dữ liệu người dùng.

Mỗi truy vấn có các mức liên quan từ 3 (đáp ứng trực tiếp) đến 1 (có ích một phần). Tài liệu không liệt kê nhận 0. Mỗi truy vấn trong 12 chủ đề có một bản gõ thiếu toàn bộ dấu, dùng chung nhãn. Tám truy vấn khác kiểm tra sự mơ hồ khi bỏ dấu, gồm cả từ đối chứng. Ví dụ, tìm “má” cần trả về cách gọi trong gia đình, “ma” cần bài về truyện ma, còn “mã” cần tài liệu về phần mềm. Tất cả truy vấn đều dùng phép AND ngầm.

## Kết quả trên tập nhỏ

Mỗi ô lần lượt ghi nDCG@10 và Recall@10, lấy trung bình đều giữa các truy vấn trong một nhóm. DCG cộng `(2^mức − 1) / log2(vị trí + 1)` cho 10 vị trí đầu, bắt đầu từ 1. nDCG chia cho DCG của thứ tự lý tưởng. Recall chia số tài liệu có nhãn dương trong 10 kết quả đầu cho tổng số tài liệu có nhãn dương của truy vấn. Trả về rỗng được 0 ở cả hai chỉ số.

| Cách tính | 12 câu có dấu | 12 câu không dấu | 8 câu dễ nhầm và đối chứng |
|---|---:|---:|---:|
| BM25 hiện tại | 0,9207 / 0,8889 | 0 / 0 | 1 / 1 |
| BM25 cộng điểm cho cặp âm tiết liền nhau | 0,9345 / 0,8889 | 0 / 0 | 1 / 1 |
| BM25F hai trường | 0,9592 / 0,8889 | 0 / 0 | 1 / 1 |
| BM25 bỏ dấu cả văn bản lẫn câu hỏi | 0,9207 / 0,8889 | 0,9207 / 0,8889 | 0,8466 / 1 |

Các thử nghiệm dùng cùng ID và quy tắc phá hòa. Mốc cơ sở ghép tiêu đề và nội dung, dùng chỉ mục thật. Hai thử nghiệm xếp lại giữ nguyên tập ứng viên. Với cặp âm tiết, nhân điểm cơ sở với 1 cộng tỷ lệ cặp phân biệt xuất hiện theo đúng thứ tự và liền nhau trong cùng trường. BM25F dùng trọng số tiêu đề 2, nội dung 1. Mỗi trường chia tần suất cho `0,25 + 0,75 × độ dài / độ dài trung bình trường`, nhân trọng số rồi cộng hai giá trị trước bước bão hòa với k1 bằng 1,2. IDF tính trên số tài liệu chứa từ ở bất cứ trường nào. Bản đối chứng không dấu dựng lại toàn bộ chỉ mục trên dữ liệu đã bỏ dấu.

Bỏ dấu giúp tìm lại kết quả khi nhập thiếu dấu nhưng cũng có thể đẩy tài liệu sai nghĩa lên trước. Vì thế tìm chính xác vẫn là mặc định. Hai thử nghiệm xếp lại chỉ chạy ngoại tuyến. Các số đo này chưa đủ để chọn trọng số cho dữ liệu thực tế, suy ra hiệu năng hay thay đổi định dạng lưu trữ. Cần đánh giá độc lập trên nhiều chủ đề và truy vấn có hơn 10 kết quả liên quan.
