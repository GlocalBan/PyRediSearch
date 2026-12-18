"""Original synthetic Vietnamese titles, passages and graded search intents."""

DOCUMENTS = {
    "a01": ("Khôi phục dữ liệu", "Đọc nhật ký khi máy chủ dừng đột ngột"),
    "a02": ("Sao lưu dữ liệu", "Kiểm tra bản sao bằng cách khôi phục vào thư mục mới"),
    "a03": ("Thu gọn nhật ký", "Sao chép phần ghi mới sau khi chụp dữ liệu"),
    "a04": ("Nhật ký ghi trước", "Ghi nhật ký trước khi xác nhận giao dịch"),
    "a05": ("Phục hồi sau lỗi", "Nạp lại dữ liệu từ đĩa sau sự cố mất điện"),
    "a06": ("Độ bền dữ liệu", "Đồng bộ đĩa trước khi báo ghi thành công"),
    "b01": ("Tìm kiếm tiếng Việt", "Tách âm tiết và chuẩn hóa chữ có dấu"),
    "b02": ("Bỏ dấu tiếng Việt", "Tìm kiếm khi người dùng không gõ đủ dấu"),
    "b03": ("Chỉ mục đảo", "Tăng tốc tìm kiếm theo từ trong văn bản tiếng Việt"),
    "b04": ("Gợi ý từ khóa", "Tìm từ theo tiền tố bằng cây ký tự"),
    "b05": ("Tìm kiếm tiền tố", "Gợi ý từ khóa tiếng Việt trong ô nhập"),
    "b06": ("Xếp hạng kết quả", "Chấm điểm tài liệu dựa vào tần suất từ khóa"),
    "c01": ("Bộ nhớ đệm", "Loại khóa ít dùng khi hết bộ nhớ"),
    "c02": ("Giới hạn bộ nhớ", "Đặt dung lượng tối đa cho vùng đệm"),
    "c03": ("Khóa hết hạn", "Gỡ tài liệu khỏi chỉ mục sau thời gian sống"),
    "c04": ("Đồng hồ đếm ngược", "Kiểm tra thời gian còn lại của khóa sắp hết hạn"),
    "c05": ("Dọn chỉ mục", "Loại từ cũ khi khóa hết hạn hoặc bị ghi đè"),
    "c06": ("Đo độ trễ", "Báo cáo thời gian đọc khi có nhiều kết nối"),
    "d01": ("Bản sao chỉ đọc", "Đồng bộ dữ liệu từ máy chủ chính sang máy phụ"),
    "d02": ("Đồng bộ bản sao", "Chỉ truyền phần dữ liệu thay đổi khi kết nối lại"),
    "d03": ("Đóng kết nối", "Máy chủ dừng phục vụ và lưu dữ liệu còn lại"),
    "d04": ("Giao dịch đồng thời", "Hủy giao dịch nếu khóa bị sửa trong lúc đọc"),
    "d05": ("Đo độ trễ mạng", "Đọc phản hồi từ máy chủ qua kết nối TCP"),
    "d06": ("Mã trạng thái", "Kiểm tra mã lỗi khi máy chủ từ chối ghi"),
    "e01": ("Ma", "Truyện ma trong thư viện"),
    "e02": ("Má", "Tiếng gọi má trong gia đình"),
    "e03": ("Mã", "Tra cứu mã nguồn mở"),
    "e04": ("Bàn phím", "Gõ tiếng Việt trên bàn phím"),
    "e05": ("Bạn đọc", "Bạn có thể tìm sách trong thư viện"),
    "e06": ("Mất điện", "Đèn tắt vì mất điện"),
    "e07": ("Điểm số", "Tính điểm trung bình cả lớp"),
    "e08": ("Mây", "Trời nhiều mây ở vùng núi"),
}

# Each intent also produces an unaccented query with the same judgments.
TOPICS = {
    "khôi phục dữ liệu": {"a01": 3, "a02": 2, "a05": 2},
    "nhật ký ghi": {"a04": 3, "a03": 2, "a01": 1},
    "độ bền dữ liệu": {"a06": 3, "a04": 2, "a05": 1},
    "tìm kiếm tiếng Việt": {"b01": 3, "b02": 2, "b03": 2, "b05": 1},
    "tiền tố": {"b05": 3, "b04": 2},
    "gợi ý từ khóa": {"b04": 3, "b05": 3},
    "bộ nhớ đệm": {"c01": 3, "c02": 2},
    "khóa hết hạn": {"c03": 3, "c04": 2, "c05": 2},
    "chỉ mục": {"b03": 3, "c05": 3, "c03": 2},
    "đồng bộ bản sao": {"d02": 3, "d01": 2},
    "độ trễ": {"c06": 3, "d05": 3},
    "giao dịch": {"d04": 3, "a04": 2},
}

# Intentionally distinct meanings. Losing a diacritic can change the intent.
AMBIGUOUS = {
    "ma": {"e01": 3},
    "má": {"e02": 3},
    "mã": {"e03": 3, "d06": 2},
    "bàn": {"e04": 3},
    "bạn": {"e05": 3},
    "mây": {"e08": 3},
    "điểm": {"e07": 3, "b06": 2},
    "mất điện": {"e06": 3, "a05": 2},
}
