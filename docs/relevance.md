# Đánh giá tìm kiếm tiếng Việt

Chạy `uv run python -m benchmarks.relevance`. [Bộ dữ liệu](../benchmarks/vietnamese.py) gồm 32 tiêu đề và đoạn văn ngắn, truy vấn và nhãn tự soạn riêng cho dự án. Có thể chạy và chỉnh sửa thử nghiệm ngay trong kho. Không lấy văn bản bên ngoài, nhật ký truy vấn hay dữ liệu người dùng.

Mỗi truy vấn có các mức liên quan từ 3 (đáp ứng trực tiếp) đến 1 (có ích một phần). Tài liệu không liệt kê nhận 0. Mỗi truy vấn trong 12 chủ đề có một bản gõ thiếu toàn bộ dấu, dùng chung nhãn. Tám truy vấn khác kiểm tra sự mơ hồ khi bỏ dấu, gồm cả từ đối chứng. Ví dụ, tìm “má” cần trả về cách gọi trong gia đình, “ma” cần bài về truyện ma, còn “mã” cần tài liệu về phần mềm. Các phép đo cơ sở đều dùng AND ngầm.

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

## Thử mở rộng kết quả khi trang đầu chưa đủ 10 ID

Trong cùng báo cáo, `partial` gồm 82 biến thể từ 12 chủ đề. Với từng âm tiết, giữ nguyên hoặc bỏ toàn bộ dấu, loại câu trùng và hai dạng đã đo riêng. Mỗi biến thể dùng nhãn của chủ đề gốc. Trung bình theo biến thể nên chủ đề có nhiều cách viết có trọng số lớn hơn. Đây vẫn chỉ là 12 chủ đề.

Chế độ ngoại tuyến `relaxed` lấy tối đa 10 ID mỗi bước từ chỉ mục gốc, giữ lần xuất hiện đầu tiên của từng ID và dừng khi đủ 10 kết quả. Thứ tự các bước là AND đúng dấu, AND với `NOACCENTS`, OR đúng dấu rồi OR với `NOACCENTS`. Câu một âm tiết chỉ cần hai bước đầu. Mỗi bước giữ thứ tự BM25 riêng. Không so điểm giữa các truy vấn khác nhau.

| Nhóm | Bỏ dấu · nDCG@10 / Recall@10 | Mở rộng · nDCG@10 / Recall@10 |
|---|---:|---:|
| Có dấu | 0,9207 / 0,8889 | 0,9389 / 0,9722 |
| Không dấu | 0,9207 / 0,8889 | 0,9371 / 0,9722 |
| Thiếu một phần dấu | 0,9084 / 0,8211 | 0,9354 / 0,9431 |
| Dễ nhầm và đối chứng | 0,8466 / 1 | 1 / 1 |

Ví dụ, “khôi phục dữ liệu” giữ hai kết quả đầu và tìm thêm bài “Phục hồi sau lỗi” nhờ các từ “dữ liệu”. OR cũng có thể thêm bài chỉ chung một từ phổ biến. Với “má”, ưu tiên đúng dấu giúp giữ bài về gia đình ở đầu. Thử nghiệm chỉ dùng câu gồm các từ đơn giản và có thể cần tới bốn lượt tìm. Không tự động mở rộng FT.SEARCH, đặc biệt với biểu thức phủ định hoặc yêu cầu khớp tất cả từ.

## Kiểm tra trên máy chủ

`uv run python -m benchmarks.accents --runs 3` tạo ba tiến trình độc lập với 50.000 tài liệu, TCP loopback, AOF `everysec`, một client. Mỗi tài liệu gồm “dữ liệu”, một trong bốn cách viết “máy”, “mây”, “may”, “mày” và một mã có hậu tố số. Mỗi cặp truy vấn phải có cùng tổng, 10 ID và điểm trên trang đầu. Trong từng cặp, đảo thứ tự gửi sau mỗi lần đo. Bỏ 10 lần đầu, đo 120 lần mỗi truy vấn. Bảng ghi trung vị p95 của ba lượt.

| Truy vấn đối chứng | Truy vấn với NOACCENTS | Số tài liệu khớp | p95 đối chứng (ms) | p95 không dấu (ms) |
|---|---|---:|---:|---:|
| `mã17` | `ma17` | 50 | 0,2166 | 0,3084 |
| `dữ` | `du` | 50.000 | 10,2303 | 10,3743 |
| `dữ` | `may` | 50.000 | 10,4272 | 14,0497 |
| `mã17 AND dữ` | `ma17 AND may` | 50 | 0,2656 | 3,4388 |

Trong hai hàng cuối, “dữ” có cùng tần suất trên mỗi tài liệu với tổng của bốn cách viết. Dùng từ này để so chi phí trên cùng tập kết quả. Máy chủ dò trie khi nhận truy vấn, dùng lại posting nếu chỉ có một cách viết. Gộp bốn danh sách làm tăng độ trễ ngay cả khi giao với một từ hiếm. Trung vị RSS đỉnh của tiến trình tăng từ 71,83 MiB sau khi nạp lên 76,26 MiB sau cả loạt truy vấn. Đỉnh này gồm cả bộ nhớ tạm. Lúc đo còn có tiến trình thử tải dài độc lập. Những số liệu này chỉ mô tả cấu hình trên.

Bộ kiểm thử cũng đối chiếu `NOACCENTS` và bản dựng lại không dấu trên 32 truy vấn có nhãn. Kiểm tra cả thứ tự, điểm và số kết quả. Các phép thử riêng bao gồm AND, OR, NOT, dạng Unicode phân rã, TTL, LRU, ghi đè, xóa, khởi động lại và bản sao.

## Tìm lại từ xuất hiện đúng một lần trong mỗi tài liệu

Khi gộp nhiều cách viết của một từ trên ít nhất 128 tài liệu, chỉ mục kiểm tra cả số ID phân biệt lẫn tổng tần suất. Nếu mỗi tài liệu có đúng một lần xuất hiện, những truy vấn sau có thể dùng trực tiếp tập ID tài liệu với tần suất 1. Chỉ mục nhớ tối đa 64 từ như vậy và xóa danh sách khi thêm hoặc gỡ tài liệu. Các giới hạn duyệt trie, gộp biến thể và chấm điểm vẫn tính như lần đầu. Từ bị lặp trong một tài liệu hoặc vắng ở tài liệu khác vẫn cần gộp bình thường.

Đo lại bằng `uv run python -m benchmarks.accents --runs 3` với cấu hình trên. Bảng so sánh trung vị p95 qua TCP của các truy vấn `NOACCENTS` với phiên bản `3f7e89c`. Cả hai lần đo đều có hai bài thử tải dài chạy cùng máy.

| Truy vấn | Trước (ms) | Sau (ms) |
|---|---:|---:|
| `ma17` | 0,2048 | 0,2219 |
| `du` | 0,4366 | 0,4805 |
| `may` | 3,6604 | 0,2487 |
| `ma17 AND may` | 3,3896 | 0,2534 |

Hai hàng đầu chỉ cần một cách viết và không dùng bước tối ưu mới. Hai hàng cuối dùng lại kết quả kiểm tra cho bốn cách viết. Mức tăng RSS đỉnh trung vị trong loạt truy vấn lần lượt là 3,84 và 4,25 MiB. Lần tìm đầu vẫn tạo danh sách gộp tạm. Các số đo sau khởi động nóng này không dự đoán độ trễ nếu xen kẽ cập nhật tài liệu sau mỗi truy vấn.
