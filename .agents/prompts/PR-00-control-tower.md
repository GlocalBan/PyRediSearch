# Control Tower · PR-00

Bạn điều phối scaffold cho một người phát triển PyRediSearch trên Linux và CPython 3.13. Đầu vào là ba tài liệu đã chốt trong `contracts/`. Nhiệm vụ nhằm tạo nền tảng có thể kiểm định trước khi triển khai lệnh.

1. Đọc AGENTS và hợp đồng. Chỉ ra biên giữa RESP2, lệnh, storage, search và journal. Ghi lại ba quyết định ADR về chủ sở hữu dữ liệu, I/O nền và framing. Tách mục tiêu hiệu năng khỏi kết quả đã đo.
2. Kiểm tra git status. Nếu chưa có repo thì khởi tạo cục bộ. Bảo toàn file hiện có. Tạo `src/pyredisearch`, nhóm tests, benchmarks, docker, docs, memory và prompts. Dùng uv, pin Python 3.13, không đưa redis-py vào dependency lõi.
3. Thêm kiểm tra cấu trúc contract, smoke test import, lockfile và CI. Chạy đủ năm cổng AGENTS. Trả kết quả thực và danh sách file được track. Dừng phạm vi scaffold tại đây.
4. Giao lượt kiểm tra theo cold-auditor.md. Kết thúc bằng danh sách phát hiện theo mức độ, lệnh tái hiện và điểm khởi động PR-01. Không đẩy lên dịch vụ ngoài.
