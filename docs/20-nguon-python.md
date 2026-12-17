# Từ 20 nguồn Python đến quyết định thiết kế

PyRediSearch • Một người phát triển • Không ấn định số tuần • Nền kiểm chứng CPython 3.13 trên Linux

Tiêu chí chọn là độ gần với mã thực thi, khả năng kiểm tra bằng thí nghiệm và mức ảnh hưởng đến rủi ro của dự án. Danh mục gồm tài liệu gốc, PEP, mã nguồn và kinh nghiệm của tác giả thư viện. Đây là tuyển chọn cho bài toán này. Các giới hạn số học do dự án chọn đều cần đo lại trên máy đích.

## 1. Một luồng vẫn có thể gặp race condition

1. [PEP 3156 · Guido van Rossum](https://peps.python.org/pep-3156/#mutual-exclusion-of-callbacks). Event loop tuần tự hóa callback. Một coroutine có thể nhường quyền tại `await`. Vì thế kiểm tra WATCH, thay đổi KV, gỡ posting và phát sinh hiệu ứng journal phải hoàn tất trong cùng lượt. Thử bằng 20 client đọc cùng số dư rồi tranh ghi.
2. [Streams · nhóm phát triển CPython](https://docs.python.org/3.13/library/asyncio-stream.html#asyncio.StreamWriter.drain). `read(n)` có thể trả ít hơn n byte. `drain()` có thể trả ngay khi buffer còn nhỏ. Parser giữ trạng thái, còn server tự giới hạn số lệnh và số byte đầu ra mỗi lượt. Thử gửi cùng chuỗi lệnh theo từng byte và theo pipeline.
3. [asyncio Queue · Python 3.13](https://docs.python.org/3.13/library/asyncio-queue.html). `maxsize` đếm phần tử. Một nghìn yêu cầu nhỏ và một nghìn yêu cầu cỡ MiB tạo áp lực khác nhau. Theo dõi thêm byte chờ ghi, áp dụng backpressure trước lượt ghi tiếp theo và xả hàng khi dừng. Thử giữ worker đứng yên và quan sát client chờ.
4. [Coroutines and Tasks · Python 3.13](https://docs.python.org/3.13/library/asyncio-task.html#running-in-threads). `to_thread` thích hợp cho thao tác đĩa. Với GIL, không thể từ đó suy ra tăng tốc BM25. Một client ngắt kết nối không được hủy mốc xác nhận dùng chung. Có thể dùng `shield` với Future. Bản hiện tại dùng `Event` riêng từng lô, mỗi người chờ có coroutine riêng. Giữ tham chiếu đến task nền và đo riêng truy vấn rộng.
5. [Developing with asyncio · CPython](https://docs.python.org/3.13/library/asyncio-dev.html#concurrency-and-multithreading). Luồng nền chỉ nhận bytes hoặc bản ghi bất biến. Chủ sở hữu queue, socket và chỉ mục là event loop. Khi chẩn đoán, bật `PYTHONASYNCIODEBUG=1` để thấy callback chậm. Chạy benchmark riêng với debug tắt.
6. [A Web Crawler With asyncio Coroutines · A. Jesse Jiryu Davis và Guido van Rossum](https://aosabook.org/en/500L/a-web-crawler-with-asyncio-coroutines.html). Hàng đợi giúp tách tốc độ phát sinh việc khỏi số worker. Với file append có thứ tự, chọn duy nhất một nơi quyết định thứ tự ghi và gom các lệnh cùng lượt vào một lần đồng bộ. Queue trống vẫn có thể còn I/O đang chạy. Shutdown phải đợi cả worker.

**Kết luận thực hành.** Đặt điểm tuyến tính hóa ở bước thay đổi RAM đồng bộ. Tách thời điểm được phép trả kết quả cho client. Phản hồi đọc phụ thuộc bản ghi đang ghi phải đợi cùng mốc xác nhận. Dùng PING để đo khả năng phản hồi của loop và GET để đo độ trễ dữ liệu.

## 2. Vòng đời của từng byte

7. [Memory views · CPython](https://docs.python.org/3.13/library/stdtypes.html#memoryview). Giữ view tham chiếu đến bytearray có thể làm lần resize tiếp theo thất bại. Đọc theo offset, chuyển payload đã đủ sang bytes sở hữu độc lập đúng lúc, giải phóng view trước khi thu nhỏ buffer. Chỉ tuyên bố giảm sao chép, có đo đạc mới tuyên bố zero-copy.
8. [time · CPython](https://docs.python.org/3.13/library/time.html#time.monotonic_ns). Đồng hồ đơn điệu dùng cho khoảng thời gian chờ, fsync và benchmark. AOF lưu mốc Unix millisecond để thời gian tắt máy vẫn trừ vào TTL. Kiểm thử bằng đồng hồ tiêm vào và restart sau deadline. Việc chỉnh lùi giờ hệ thống là rủi ro vận hành.
9. [os · CPython](https://docs.python.org/3.13/library/os.html#os.fsync). `flush` đẩy buffer Python, `fsync` yêu cầu thiết bị đồng bộ, `replace` thay tên nguyên tử trong cùng filesystem. Thứ tự là ghi đủ, đồng bộ tệp, thay tên rồi đồng bộ thư mục trên POSIX. Mô phỏng hỏng trước replace và xác minh tệp cũ vẫn mở được.
10. [struct · CPython](https://docs.python.org/3.13/library/struct.html#byte-order-size-and-alignment). Dùng số nguyên big-endian độ rộng cố định để hai máy đọc cùng cấu trúc. Kiểm tra độ dài trước khi cấp phát. Giữ một vector định dạng cố định trong test để phát hiện thay đổi không tăng version.
11. [zlib · CPython](https://docs.python.org/3.13/library/zlib.html#zlib.crc32). CRC32 phát hiện sai lệch ngẫu nhiên. CRC không xác thực người gửi. Độ dài cũng cần kiểm tra độc lập vì một bit lỗi có thể làm bản ghi đủ byte trông giống đuôi bị cắt. Test lật bit cả header và payload. Chỉ sửa trường hợp EOF thiếu byte.

**Kết luận thực hành.** Nhật ký ghi hiệu ứng cuối của phép biến đổi. Nếu GET làm đổi LRU, phát lại riêng các lệnh SET sẽ có thể đuổi sai nạn nhân. Vì vậy cần lưu cả tombstone do eviction và lưu mốc hết hạn tuyệt đối. Không chạy thuật toán chọn nạn nhân lần nữa khi replay.

## 3. Cấu trúc dữ liệu và ngữ nghĩa truy vấn

12. [Unicode HOWTO · Python](https://docs.python.org/3.13/howto/unicode.html#comparing-strings). Cùng chữ tiếng Việt có nhiều biểu diễn. Chuẩn hóa NFC và casefold cho tài liệu lẫn truy vấn, giữ dấu. Thử chuỗi dựng từ ký tự tổ hợp. Chỉ giải mã UTF-8 ở biên search, giữ khóa và giá trị KV dạng bytes.
13. [heapq · CPython](https://docs.python.org/3.13/library/heapq.html#heapq.nsmallest). Top-k nhỏ chỉ cần duy trì k ứng viên. Dùng khóa thứ tự `(-điểm, id)`, giới hạn độ sâu phân trang. Heap TTL có thể giữ deadline cũ sau cập nhật nên cần đối chiếu deadline hiện tại và dọn các mục lỗi thời.
14. [tracemalloc · CPython](https://docs.python.org/3.13/library/tracemalloc.html#compute-differences). Đo phần cấp phát còn sống sau nhiều chu kỳ tạo rồi xóa, so sánh snapshot theo dòng. Đọc riêng RSS của tiến trình. Một allocator có thể giữ trang nhớ dù số posting đã về 0. Kiểm tra đồng thời số node trie, key và posting.
15. [PEP 393 · Martin von Löwis](https://peps.python.org/pep-0393/). Số byte bộ nhớ của str phụ thuộc ký tự lớn nhất. `len(text)` không đủ để tính hạn mức. Đặt ngân sách logic có công thức cố định cho dữ liệu và từ vựng. Dành khoảng trống riêng cho CPython, socket, journal và rewrite. Đo corpus có dấu lẫn ASCII.
16. [pyperf · Victor Stinner và cộng đồng](https://pyperf.readthedocs.io/en/latest/run_benchmark.html#runs-values-warmups-outer-and-inner-loops). Làm nóng, tách workload, báo số mẫu, số lần chạy, cấu hình máy và phân vị. Thời gian vòng khứ hồi pipeline 16 lệnh là độ trễ của cả lô. Chia cho 16 sẽ làm đẹp giả tạo độ trễ từng lệnh.
17. [Hypothesis · Stateful testing](https://hypothesis.readthedocs.io/en/latest/stateful.html#invariants). Bất biến sau mỗi bước quan trọng hơn một ví dụ cuối chuỗi. Chạy chuỗi thao tác sinh tự động với mô hình tham chiếu độc lập, kiểm tra tập key, posting, chi phí và thứ tự LRU. Khi phát sinh lỗi đưa ví dụ tối giản vào bộ regression.
18. [CPython 3.13 · functools.py](https://github.com/python/cpython/blob/3.13/Lib/functools.py) và [mô tả lru_cache](https://docs.python.org/3.13/library/functools.html#functools.lru_cache). Đối chiếu trực tiếp hàm `_lru_cache_wrapper` của bản Python cài trên máy. Dict định vị node và liên kết đôi giúp chuyển node nhanh. KV cần thêm hạn mức theo byte và hook xóa. Với nhiều nạn nhân, tổng thời gian một SET tăng theo số node và số posting cần tháo.
19. [redis-py · Advanced Features](https://redis.readthedocs.io/en/stable/advanced_features.html#pipelines). Pipeline có thể mặc định dùng transaction. Đo throughput bằng `transaction=False` và kiểm chứng xung đột riêng bằng WatchError, retry từ lệnh đọc. Theo dõi cả tình huống key chưa có bị tạo rồi xóa giữa WATCH và EXEC.
20. [Whoosh · Matthew Chaput, scoring](https://whoosh.readthedocs.io/en/latest/api/scoring.html). Phân biệt tham số mô hình với thống kê corpus và thống kê riêng từng tài liệu. Chọn BM25 một trường, tính IDF một lần mỗi từ trong truy vấn, lưu chiều dài và TF lúc index. Dùng kiểm thử tay cho corpus nhỏ có độ dài khác nhau. BM25F nhiều trường là hướng mở rộng.

## 4. Đối chiếu chuẩn ngoài danh mục Python

- [RESP](https://redis.io/docs/latest/develop/reference/protocol-spec/), [EXPIRE](https://redis.io/docs/latest/commands/expire/), [giao dịch](https://redis.io/docs/latest/develop/using-commands/transactions/) và [Pub/Sub](https://redis.io/docs/latest/develop/pubsub/) xác định tập hành vi cần kiểm bằng client chính thức.
- [AOF Redis](https://redis.io/docs/latest/operate/oss_and_stack/management/persistence/), [độ trễ I/O](https://redis.io/docs/latest/operate/oss_and_stack/management/optimization/latency/), [fsync trên Linux](https://man7.org/linux/man-pages/man2/fsync.2.html) và [thử lỗi của SQLite](https://www.sqlite.org/atomiccommit.html#crash_testing) giúp tách mất điện, chết tiến trình và sai dữ liệu trên đĩa.
- [Lucene BM25Similarity](https://lucene.apache.org/core/9_10_0/core/org/apache/lucene/search/similarities/BM25Similarity.html) xác định công thức IDF dương và các hằng số mặc định. Dự án dùng công thức trong contract để so điểm tuyệt đối.
- [Redis replication](https://redis.io/docs/latest/operate/oss_and_stack/management/replication/) là tài liệu đối chiếu cho snapshot, luồng thay đổi, độ trễ bản sao và giới hạn của đồng bộ bất đồng bộ.

## Đường học cho một người

Đọc nhóm 1, thử làm một client gửi chậm và một client PING cùng lúc. Đọc nhóm 2, dự đoán byte nào sống sót trước khi chạy chaos test. Đọc nhóm 3, tự tính điểm hai tài liệu rồi sửa TTL, quan sát cả điểm lẫn số tài liệu. Cuối cùng chạy lại benchmark và tự giải thích tại sao số đo PING, GET, tìm kiếm từ hiếm và từ phổ biến khác nhau. Mỗi thay đổi thuật toán cần một test có thể bác bỏ giả thuyết ban đầu.
