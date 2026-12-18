# Full-text search một trường · v1

| Lệnh | Kết quả |
|---|---|
| `FT.ADD id text [EX s hoặc PX ms]` | `+OK`. Upsert trong cùng keyspace với SET |
| `FT.DEL id` | 1 hoặc 0. Nếu gặp key chuỗi trả WRONGTYPE |
| `FT.SEARCH "query" [WITHSCORES] [NOACCENTS] [LIMIT offset count]` | mảng phẳng `[tổng, id, …]` hoặc `[tổng, id, điểm, …]`. ID và điểm là bulk, tổng là integer |
| `FT.SUGGEST prefix [NOACCENTS] [count]` | mảng từ UTF-8 theo thứ tự từ điển, chỉ gồm từ còn posting |

Tài liệu UTF-8 tối đa 65.536 byte và 4.096 token. Dùng NFC, casefold và tách chuỗi ký tự chữ hoặc số Unicode, giữ dấu và loại dấu gạch dưới. Độ dài từ tối đa 64 code point. Không tự đồng nhất `ma` với `má`. Đây là mức token theo âm tiết cho tiếng Việt. ID dạng bytes, không giải mã. Không có bước tạo schema.

```ebnf
expression = conjunction , { "OR" , conjunction } ;
conjunction = unary , { [ "AND" ] , unary } ;
unary = "NOT" , unary | "(" , expression , ")" | word ;
```

Toán tử viết hoa, ngoặc có thể liền từ. Mặc định hai từ đứng cạnh nhau là AND. Ưu tiên NOT, AND, OR. NOT lấy phần bù trên tài liệu sống. Từ trùng chỉ tính điểm một lần, bỏ từ bị phủ định lẻ lần. Truy vấn tối đa 64 token, cấm query rỗng và cú pháp chưa hỗ trợ. LIMIT mặc định 0 10, offset không âm, count từ 1 đến 100, offset + count không quá 1.000. SUGGEST mặc định 10 và tối đa 100.

## Tìm không dấu theo từng truy vấn

`NOACCENTS` cho phép gõ thiếu dấu tiếng Việt. Ví dụ `FT.SEARCH "dien NOT thoai" NOACCENTS` khớp “điện” và loại “điện thoại”. Có thể đặt `NOACCENTS` trước hoặc sau `WITHSCORES`. Mỗi tùy chọn chỉ xuất hiện một lần và đứng trước `LIMIT`. Tên tùy chọn không phân biệt hoa thường. Các toán tử trong câu hỏi vẫn theo ngữ pháp trên.

Sau NFC và casefold, các nhóm nguyên âm tiếng Việt có cùng chữ cái cơ sở được gộp, kể cả biến thể ă, â, ê, ô, ơ, ư. Chữ đ gộp với d. Ký tự ngoài bảng này được giữ lại. Các từ trùng sau gộp chỉ chấm một lần. Cộng tf của các cách viết trong một tài liệu, tính df trên tập ID phân biệt, giữ nguyên độ dài tài liệu. Áp dụng cho cả từ bị phủ định. Văn bản, nội dung nhật ký và chế độ mặc định giữ nguyên.

Với `FT.SUGGEST`, đặt `NOACCENTS` sau tiền tố và trước số lượng. Ví dụ `FT.SUGGEST "di" NOACCENTS 5` có thể trả về cả “di” và “điện”. Chỉ đối chiếu tiền tố theo dạng không dấu. Trả về mỗi cách viết đã chuẩn hóa một lần, giữ dấu, sắp tăng theo mã Unicode rồi lấy tối đa số lượng yêu cầu. Giới hạn mở rộng 4.096 cạnh áp dụng cho toàn bộ tiền tố trước khi trả gợi ý. Không cộng tần suất hay xếp hạng theo độ phổ biến.

Máy chủ chỉ dò những nhánh có sẵn trong trie. Mỗi truy vấn cho phép tối đa 4.096 lượt đi qua cạnh khớp, tổng cộng 262.144 cặp từ và ID đầu vào cho các nhóm cần gộp nhiều cách viết. Nhóm chỉ có một cách viết dùng trực tiếp danh sách sẵn có. Vượt một trong hai giới hạn trả `-ERR accent expansion too broad`, không trả kết quả một phần.

## Xếp hạng

Cho N là số tài liệu sống, df là số tài liệu có từ, tf là tần suất trong tài liệu, dl là số token, avgdl là tổng độ dài chia N. Với mỗi từ dương thuộc truy vấn và xuất hiện trong tài liệu, cộng

```text
idf  = ln(1 + (N - df + 0.5) / (df + 0.5))
K    = 1.2 × (1 - 0.75 + 0.75 × dl / avgdl)
term = idf × tf × 2.2 / (tf + K)
```

Sắp giảm theo tổng điểm rồi tăng theo ID bytes. Tập rỗng trả `[0]`. Truy vấn chỉ phủ định có điểm 0. Phải loại tài liệu hết hạn khỏi cả N, df và avgdl trước khi chấm. SET đè document, DEL, FT.DEL, TTL và LRU cùng đi qua một đường gỡ posting, độ dài và nhánh trie không dùng nữa. Replay phải sinh cùng kết quả trên cùng tập tài liệu sống.

Ví dụ với d1 = “mây mây”, d2 = “biển”, truy vấn “mây” cho tf = 2, df = 1, N = 2, avgdl = 1,5 và điểm d1 bằng `ln(2) × 4.4 / 3.5`.
