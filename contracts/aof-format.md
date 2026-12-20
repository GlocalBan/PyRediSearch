# Nhật ký hiệu ứng AOF · v1

Tệp riêng của PyRediSearch trên Linux/POSIX, chỉ một writer. Header tệp là 8 byte `PYRAOF\x01\n`. Số nguyên dùng big-endian unsigned. Không dùng pickle. Một frame tương ứng một phép thay đổi hoặc một EXEC, có thể chứa nhiều hiệu ứng.

| Phần | Định dạng | Quy tắc |
|---|---|---|
| Header frame | `!III` | N byte payload, N XOR 0xffffffff, CRC32 của payload, 1 ≤ N ≤ 64 MiB |
| Một hiệu ứng | `!BIIQ` + key + body | opcode, số byte key, số byte body, hạn Unix ms. 0 nghĩa là không TTL |
| Opcode | 0, 1, 2 | xóa, chuỗi nhị phân, tài liệu UTF-8. Với xóa, body rỗng và hạn bằng 0 |

Đọc hiệu ứng đến đúng N byte. Mỗi key xuất hiện tối đa một lần trong cùng frame, kể cả EXEC. Các frame kế tiếp có thể sửa cùng key. Trước khi sửa bất kỳ key nào, kiểm tra toàn bộ cấu trúc, tính duy nhất của key và phân tích tất cả tài liệu theo cùng quy tắc với FT.ADD, kể cả tài liệu vừa hết hạn. Frame sai các quy tắc này bị từ chối dù CRC đúng. Giữ nguyên tệp và trạng thái trước frame bị lỗi. Nếu thay thế đuổi LRU, frame chứa tombstone của nạn nhân. TTL tự hết được xác định bởi thời gian tuyệt đối. Cache thứ tự đọc không lưu bền. Khôi phục xây lại index từ tài liệu, bỏ key đã hết hạn và từ chối khởi động nếu ngân sách hiện tại không đủ. Không tính lại nạn nhân LRU khi replay.

## Xác nhận

| Chế độ | Điều kiện trả thành công | Rủi ro |
|---|---|---|
| `always` | ghi đủ batch và fsync thành công | mục tiêu không mất lệnh đã ACK nếu ngăn xếp lưu trữ tôn trọng fsync |
| `everysec` | ghi đủ vào kernel. Worker đồng bộ định kỳ kể cả khi không phát sinh lệnh mới | khoảng 1 giây ở điều kiện bình thường, có thể dài hơn nếu I/O chậm |
| `no` | ghi đủ vào kernel, để OS quyết định thời điểm đồng bộ | không có RPO cố định |

Worker tuần tự nhận hiệu ứng bất biến. Giới hạn cả số frame và byte chờ. Không bỏ lệnh khi đầy hàng. Lệnh đọc phụ thuộc trạng thái chưa xác nhận đợi cùng mốc ghi. Nếu I/O ghi thất bại, khóa truy cập trạng thái, báo MISCONF và yêu cầu khởi động lại từ log đã kiểm tra. Không suy ra lệnh chưa có ACK chắc chắn thất bại. Một retry có thể gặp lệnh đã được lưu.

Trước và sau mỗi lô ghi, worker kiểm tra tên nhật ký vẫn trỏ tới đúng thiết bị và inode, có một liên kết và kích thước đúng theo tổng số byte đã gửi. Khi dừng máy chủ ở chế độ `everysec` mà còn dữ liệu chờ đồng bộ, worker cũng kiểm tra trước và sau lần fsync cuối. Nếu đường dẫn, chiều dài hoặc thao tác đồng bộ có lỗi, máy chủ nhả khóa và báo lỗi khi dừng. Kiểm tra lại trước khi thay tệp trong quá trình thu gọn. Nếu bị đổi tên, thay thế, cắt ngắn hoặc ghi thiếu khi kiểm tra, máy chủ chuyển sang MISCONF. Các phép kiểm tra metadata không phát hiện mọi sửa đổi cùng kích thước hay ngăn thao tác bên ngoài giữa hai lần kiểm tra. Vẫn cần thư mục riêng và một writer.

Nếu nhật ký chính lỗi trong lúc ghi ảnh chụp, hủy bước thay tệp. Không gửi phần ghi lỗi tới bản sao. Mỗi lệnh trong lô còn đợi ghi nhận một phản hồi lỗi theo [hợp đồng RESP2](resp2-protocol.md). Khi phục hồi, một frame EXEC bị cắt mất phần cuối phải bị loại toàn bộ. Frame đủ và hợp lệ có thể được áp dụng trọn vẹn dù lần đồng bộ báo lỗi.

## Replay và rewrite

Dùng thư mục dữ liệu riêng chỉ người vận hành và tiến trình máy chủ được ghi. Trên Linux, máy chủ tạo thư mục mới với quyền tối đa `0700`, AOF, khóa `.lock` và bản ghi tạm `.rewrite` tối đa `0600`. Tệp được mở phải là tệp thường, chỉ có một liên kết cứng và không phải liên kết tượng trưng ở thành phần cuối. Máy chủ không tự đổi quyền đường dẫn cũ. Khi thu gọn thành công, tệp mới thay thế tệp cũ với quyền riêng. Giả định các thư mục cha đáng tin cậy, không bị thay đổi giữa các thao tác.

Tên `.lock` và `.rewrite` nối sau tên AOF dành riêng cho máy chủ. Máy chủ và các lệnh tạo, phục hồi bản sao từ chối tên đích kết thúc bằng hai hậu tố này. Nếu đã dùng tên như vậy, hãy phục hồi sang tên mới trước khi mở nhật ký chính để tránh mất tệp khi dọn bản tạm. Lệnh kiểm tra và phục hồi vẫn đọc được tệp nguồn có tên cũ.

Khi khởi động, máy chủ lấy khóa độc quyền `flock` trên cả `.lock` và chính AOF trước khi dọn `.rewrite` còn sót hoặc sửa đuôi nhật ký. Máy chủ khóa cả tệp thay thế trước khi đổi tên và giữ khóa trên AOF mới cho đến lần thay tiếp theo hoặc khi đóng. Nếu ai đó xóa nhầm `.lock`, tiến trình khác dùng cùng cơ chế vẫn bị chặn trên AOF. Khóa này chỉ có tác dụng giữa các tiến trình cùng tuân thủ quy ước.

Mỗi lần thu gọn tạo tệp tạm độc quyền, không ghi đè tệp đã xuất hiện trong lúc chạy. Nếu ghi bản tạm thất bại, máy chủ dọn bản vừa tạo để có thể thử lại.

Khi chưa có AOF, worker tạo từng cấp thư mục từ trên xuống và gọi `fsync` trên thư mục cha sau mỗi `mkdir`, trước khi tạo cấp tiếp theo. Worker cũng đồng bộ tên thư mục sâu nhất đã tồn tại vì lần khởi động trước có thể dừng ngay sau `mkdir`. Nếu đồng bộ lỗi, dừng trước khi tạo nhật ký. Cần quyền mở các thư mục cha này để đọc. Giả định thư mục làm việc, thư mục gốc và phần đường dẫn do người vận hành chuẩn bị đã bền vững.

Mỗi lần mở AOF, worker phải đồng bộ thư mục chứa tệp trước khi máy chủ nhận kết nối, kể cả khi đã có nhật ký hợp lệ. Tiến trình trước có thể đã thay tên tệp nhưng chưa kịp đồng bộ thư mục. Nếu thao tác này thất bại, dừng khởi động và nhả khóa để lần mở tiếp theo thử lại. Quy tắc này áp dụng cho cả ba chế độ và không thêm lần đồng bộ nào vào từng lệnh ghi.

1. Kiểm tra magic, độ dài, phần bù, CRC, opcode và biên tất cả payload trước khi áp dụng. EOF thiếu header frame hoặc payload cuối cho phép cắt tại đầu frame dở, fsync và log vị trí. Sai checksum dù ở frame cuối phải dừng với lỗi và giữ tệp. Không dùng CRC để xác thực đầu gửi.
2. Ở ranh giới lệnh, chụp tham chiếu đến giá trị bất biến. Lưu offset tương ứng của log cũ tại writer. Worker ghi ảnh vào tệp tạm cùng thư mục trong khi cho phép ghi mới vào log cũ.
3. Trước khi giữ khóa I/O, worker đọc lại ảnh đã đồng bộ, đối chiếu magic, từng frame và cuối tệp với ảnh bất biến. Nếu sai, loại bản tạm và cho phép thử lại. Từ mốc chụp, worker ghi tính CRC32 tích lũy trên các frame bất biến đã nhận sau mốc đó, kể cả khi một lô chứa cả lệnh trước và sau mốc. Khi giữ khóa, kiểm tra lại định danh, kích thước và thời điểm thay đổi metadata của tệp tạm. Kiểm tra độ dài nhật ký gốc, chép đuôi từ offset đã chốt, flush và fsync. Đối chiếu độ dài và từng khối tối đa 1 MiB của phần đuôi với bản gốc. Kiểm tra thêm CRC32 của cả phần đuôi so với các frame đã nhận để phát hiện lỗi có sẵn ở nguồn chép, gồm cả việc sai thứ tự frame. Ngay trước `os.replace`, kiểm tra lại inode, thiết bị, số liên kết và kích thước của cả hai đường dẫn. Kiểm tra lại tên chính trỏ đến đúng tệp mới sau khi thay tên rồi fsync thư mục. Các kiểm tra rời rạc này vẫn cần thư mục riêng để tránh thay đổi giữa hai thao tác. Lỗi khi chuyển tệp khóa truy cập dữ liệu cho tới khi khởi động lại. Đọc lại có thể dùng page cache, không bảo đảm phát hiện lỗi vật lý trên thiết bị. Ghi mới sau đó dùng file mới. Trước thay tên có thể bỏ tệp tạm mà vẫn đọc được log cũ. Khóa tiến trình riêng phải vẫn còn hiệu lực qua lần thay tên.
4. Kiểm chứng bằng truncate từng vị trí, đảo bit, ghi đồng thời với rewrite, SIGKILL sau ACK và replay 100.000 lệnh. SIGKILL không mô phỏng mất điện. Khi đánh giá không đếm lệnh còn trên đường truyền vào mẫu ACK và không dùng key bị TTL hay LRU loại.

## Sao lưu và kiểm tra

`python -m pyredisearch.backup create` yêu cầu ảnh toàn bộ qua [giao thức v2](replication.md) trên loopback. Thời điểm chốt ảnh và offset do node chính xác định. Chỉ thu các giá trị sống tại mốc đó, không ghi các delta sau mốc. Khi node chính có AOF, ảnh chỉ bắt đầu được gửi sau khi đạt điều kiện ACK của chế độ hiện tại. Công cụ cũng hoạt động với node chính chạy thuần RAM. Bản sao chỉ đọc không nhận vai trò nguồn.

Công cụ tạo tệp tạm riêng trong thư mục đích, kiểm tra thứ tự, CRC và mốc cuối, đồng bộ đĩa rồi đọc lại để dựng thử kho cùng chỉ mục. SHA-256 của tệp phải khớp dữ liệu đã nhận. Liên kết cứng tên đích chỉ được tạo khi các bước này thành công. Nếu một tiến trình khác đã tạo tên đích, giữ nguyên tệp của tiến trình đó. Trước khi tạo liên kết, công cụ đối chiếu tên tạm với tệp đã kiểm tra qua thiết bị, inode, số liên kết, độ dài, mtime và ctime. Khi dọn tên tạm, công cụ chỉ xóa nếu tên vẫn trỏ đến tệp của mình. Sau khi bỏ tên tạm và fsync thư mục, công cụ kiểm tra lại tên đích theo cùng tiêu chí trừ ctime vì thao tác liên kết làm đổi ctime. Lỗi ở bước cuối có thể để lại tệp đích chưa được xác nhận. Hãy kiểm tra tệp đó và chọn tên mới khi thử lại. Các phép kiểm tra rời rạc này vẫn cần thư mục riêng đáng tin cậy.

`check` mở tệp chỉ đọc và từ chối cả frame cuối dở dang. Không sửa chữa hoặc tạo tệp khóa. Cần bản ghi SHA-256 độc lập để phát hiện trường hợp mất trọn một hoặc nhiều frame ở cuối mà phần còn lại vẫn hợp lệ. SHA-256 không xác nhận danh tính nguồn. Dùng thư mục riêng trên hệ thống tệp POSIX hỗ trợ liên kết cứng. Chỉ kiểm tra ảnh tĩnh từ nguồn tin cậy.

Xem [quy trình tạo bản sao và phục hồi thử](../docs/backup.md).

## Tự động thu gọn

Bật bằng `--auto-rewrite-min-bytes 67108864` nếu muốn bắt đầu xét từ 64 MiB. Mặc định 0 chỉ thu gọn khi gọi `BGREWRITEAOF`. Ngưỡng dương yêu cầu node chính có AOF. Máy chủ từ chối số âm.

Khoảng mỗi giây, máy chủ chỉ tạo ảnh nếu tệp đã đạt ngưỡng, kích thước ít nhất gấp đôi mốc cơ sở, nhật ký còn ghi được và không có lần thu gọn đang chạy. Mốc đầu là số byte sau replay và sửa đuôi. Mỗi lần thay tệp thành công, kể cả theo yêu cầu thủ công, mốc chuyển thành kích thước tệp mới gồm cả phần ghi thêm trong lúc dựng ảnh. Khởi động lại giữ tệp hiện có làm mốc mới. Nếu đã có tệp rất lớn, có thể gọi `BGREWRITEAOF` trước.

Hai cách khởi chạy dùng chung quy trình chốt ảnh và chuyển tệp. Nếu tạo ảnh tạm thất bại, máy chủ vẫn ghi vào AOF hiện tại và chờ tối thiểu 60 giây trước khi tự thử lại. Có thể thử thủ công sớm hơn. Lỗi ở bước cài đặt tệp hoặc ghi nhật ký chính khóa đường ghi như trước, cần kiểm tra và khởi động lại. Ngưỡng không giới hạn cứng dung lượng đĩa. Cần chỗ trống cho cả tệp cũ, ảnh mới và phần ghi thêm. Chụp danh sách giá trị sống vẫn cần thời gian và bộ nhớ tỉ lệ với số khóa trên event loop. I/O và mã hóa ảnh chạy ở luồng nền.
