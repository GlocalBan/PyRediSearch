# Quy ước PyRediSearch

Python 3.13+, runtime lõi chỉ standard library. Tách dashboard và dependency phát triển. Chủ dự án làm một mình. Mỗi bước cần chạy độc lập, có test bác bỏ lỗi và ghi lại giới hạn.

1. Đọc `contracts/`, `docs/20-nguon-python.md` và `.agents/memory/pr-registry.md`. Nếu sửa semantics, cập nhật contract và regression test cùng thay đổi.
2. Mọi hàm có type hints. Kiểm tra strict. Không blocking I/O trên event loop. Lệnh thay đổi bộ nhớ đồng bộ, không await trong bước chuyển trạng thái. Worker đĩa nhận dữ liệu bất biến. Giới hạn mọi hàng đợi do client điều khiển.
3. Xóa key phải đi qua cùng điểm gỡ index và WATCH. Không tái tính LRU khi replay. Cấm pickle với dữ liệu từ file hoặc mạng. Dùng clock giả trong test thời gian nếu có thể.
4. Git cấp 1 dùng status, diff, add đường dẫn đã xem, commit cục bộ theo bước. Chỉ thêm remote và đẩy commit khi chủ dự án đã chỉ định đích. Không sửa lịch sử, force push, ghi secret hoặc đưa cache và AOF vào git.
5. Chạy `uv sync --locked --all-groups`, `uv run ruff format --check .`, `uv run ruff check .`, `uv run mypy --strict` và `uv run pytest -q`. Runtime cần kiểm qua TCP thật. Không công bố đạt NFR nếu chưa có lệnh chạy, cấu hình và số liệu.
6. Tách thao tác thay đổi và lượt kiểm tra độc lập theo prompt. Bàn giao bằng phạm vi, bằng chứng, rủi ro, bước tiếp theo. Các PR trong tài liệu là mốc công việc nội bộ.

## Kiểm tra trước khi công bố

Thiết lập hook của bản clone bằng `python3.13 tools/privacy.py install`. Chỉ dùng danh tính dự án và UTC qua `git project-commit`. Không thêm thông tin nhận dạng, token, tệp cục bộ hoặc thông tin liên hệ của tác giả vào nội dung hay tiêu đề commit. Chạy `python3.13 tools/privacy.py audit` trước khi push. Kiểm tra trực tiếp diff và ảnh. Không bỏ qua hook. Dùng branch main của repo dự án. Chỉ công bố các thay đổi đã được chủ dự án cho phép.

## Ponytail và ECC

Luôn áp dụng [Ponytail](https://skills.sh/dietrichgebert/ponytail/ponytail) ở mức full khi viết mã. Kiểm tra nơi gọi trước khi sửa. Ưu tiên giải pháp có sẵn và thư viện chuẩn, chọn thay đổi nhỏ nhất giải quyết trọn yêu cầu. Giữ các kiểm tra bảo vệ dữ liệu, xử lý lỗi và test hồi quy.

Trước khi bàn giao, áp dụng quy trình verification-loop của [ECC](https://ecc.tools/) cho Python. Chạy build, mypy strict, Ruff, pytest có đo coverage, quét dữ liệu nhạy cảm rồi đọc diff. Dùng `uv run --with pytest-cov pytest --cov=pyredisearch --cov-report=term-missing --cov-fail-under=80` để đo phần lõi. Hai công cụ hỗ trợ phát triển không được thêm vào runtime.
