# Hợp đồng TCP và RESP2 · v1

Máy chủ mặc định `127.0.0.1:6379`, một DB số 0, mỗi kết nối có WATCH, hàng đợi MULTI và subscription riêng. Mặc định dùng mạng tin cậy cục bộ. Dùng `--acl-file` để bật xác thực và phân quyền từng kết nối. Không đặt dịch vụ trực tiếp lên Internet.

## TLS

Khi đặt cả `--tls-cert` và `--tls-key`, bắt tay TLS trước frame RESP2 đầu tiên trên cả hai cổng. Cấu hình thiếu hoặc không đọc được sẽ dừng khởi động. Kết nối không hạ cấp sang TCP thuần. Lệnh AUTH vẫn cần khi bật ACL. Xem [cấu hình và giới hạn](../docs/access.md#mã-hóa-kết-nối-bằng-tls).

## Framing

Một request là `*<argc>\r\n` rồi đúng argc lần `$<n>\r\n<payload đúng n byte>\r\n`. Chỉ nhận mảng phẳng bulk string, không nhận inline, RESP3, null argument hoặc mảng lồng nhau. Số đếm là chữ số ASCII, tối đa 9 chữ số, 1 đến 256 đối số, tối đa 1 MiB mỗi bulk, tối đa 2 MiB mỗi frame. Tên lệnh và option dùng ASCII không phân biệt hoa thường. Key tối đa 1.024 byte. Payload nhị phân có thể chứa CRLF và NUL.

```text
*3\r\n$3\r\nSET\r\n$1\r\nk\r\n$3\r\na\r\n\r\n
+OK\r\n
*2\r\n$3\r\nGET\r\n$1\r\nk\r\n
$3\r\na\r\n\r\n
```

Chấp nhận dòng CRLF rỗng giữa các frame để nhận ECHO cuối của `redis-cli --pipe`. Đọc trực tiếp khối bytes nhận từ TCP. Chỉ chuyển sang bytearray khi cần nối thêm dữ liệu vào phần còn dở. Giữ vị trí đọc, số đối số còn thiếu và độ dài bulk đang đợi. Không tiêu thụ bulk thiếu byte. Mỗi đối số hoàn chỉnh có vùng nhớ độc lập với bộ đệm nhận. Trước khi chờ đọc tiếp, bộ đệm bỏ phần đã phân tích nhưng vẫn tính các byte đó vào giới hạn frame. Nếu còn thiếu đối số thì thời hạn nhận lệnh vẫn áp dụng ngay cả khi bộ đệm đã rỗng. Pipeline giữ thứ tự kể cả khi lỗi cú pháp lệnh. Frame hỏng trả `-ERR Protocol error` rồi ngắt sau các câu trả lời hợp lệ trước đó. EOF giữa frame bỏ phần thiếu. Hạn chế lượng xử lý mỗi lượt, chờ `drain` và chủ động nhường event loop.

## Trả dữ liệu lớn

Với phản hồi chuỗi lớn, MGET và EXEC, máy chủ có thể giữ tham chiếu tới dữ liệu bất biến thay vì ghép toàn bộ phản hồi. Việc thực thi và chốt kết quả vẫn diễn ra trong cùng lượt, kể cả khi một lệnh sau trong EXEC sửa hoặc xóa khóa đã đọc. Khi cần xác nhận AOF, máy chủ chờ thành công trước khi gửi byte đầu tiên. Nếu thất bại, mọi phần của kết quả tạm đều bị loại.

Máy chủ gửi phản hồi đã tách theo khối tối đa 64 KiB, kiểm tra áp lực ghi sau từng khối và nhường event loop sau mỗi 16 khối. Hạn 10 giây áp dụng cho toàn bộ phần gửi này. Khi hết hạn, máy chủ đóng kết nối. Client phải đọc đủ khung RESP2 mới được coi là đã nhận kết quả. Không suy ra lệnh ghi chưa thực hiện khi kết nối bị cắt.

## Lệnh

| Cú pháp | Phản hồi |
|---|---|
| `AUTH [username] token` | `+OK` khi được phép. Bỏ tên để chọn tài khoản `default` chỉ đọc |
| `PING [message]`, `ECHO value`, `QUIT` | `+PONG` hoặc bulk, bulk, `+OK` rồi đóng |
| `SET key value [NX hoặc XX] [GET] [EX s, PX ms, EXAT s, PXAT ms hoặc KEEPTTL]` | `+OK` nếu ghi, null bulk nếu không đạt điều kiện. Với GET trả về giá trị chuỗi trước lệnh |
| `GET key` | bulk, `$-1` khi vắng, `-WRONGTYPE` cho document |
| `INCR key`, `DECR key` | Tăng hoặc giảm 1, trả số nguyên mới |
| `INCRBY key n`, `DECRBY key n` | Cộng hoặc trừ n, trả số nguyên mới |
| `MGET key [key …]` | Mảng theo thứ tự yêu cầu. Trả null bulk tại vị trí khóa vắng hoặc tài liệu |
| `MSET key value [key value …]` | Ghi nguyên tử cả lô, trả `+OK` |
| `MSETNX key value [key value …]` | Trả 1 nếu tạo cả lô. Trả 0 khi có ít nhất một khóa còn sống |
| `GETDEL key` | Trả chuỗi rồi xóa khóa trong cùng một lệnh |
| `GETEX key [EX s, PX ms, EXAT s, PXAT ms hoặc PERSIST]` | Trả chuỗi và đặt hoặc bỏ hạn. Không có tùy chọn thì giữ nguyên hạn |
| `DEL key [key …]`, `EXISTS key [key …]` | số nguyên. DEL chỉ đếm một lần mỗi key thực sự xóa |
| `EXPIRE key s [điều kiện]`, `PEXPIRE key ms [điều kiện]` | Đặt thời lượng theo giây hoặc mili giây |
| `EXPIREAT key s [điều kiện]`, `PEXPIREAT key ms [điều kiện]` | Đặt mốc Unix theo giây hoặc mili giây |
| `PERSIST key` | 1 nếu đã bỏ hạn dùng, 0 khi khóa vắng hoặc đã không có hạn |
| `EXPIRETIME key`, `PEXPIRETIME key` | -2 khi vắng, -1 khi không hẹn giờ, còn lại trả mốc Unix theo giây làm tròn gần nhất hoặc mili giây |
| `TTL key`, `PTTL key` | -2 khi vắng, -1 khi không hẹn giờ, còn lại trả giây làm tròn gần nhất hoặc ms |
| `DBSIZE`, `INFO [section]` | số key sống, bulk text CRLF. INFO trả toàn bộ nhóm chỉ số |
| `SELECT 0`, `CLIENT SETINFO field value` | `+OK` cho khởi tạo client RESP2 |
| `BGREWRITEAOF` | báo đã khởi chạy hoặc báo lỗi khi tắt AOF hoặc đang rewrite |
| `FT.ADD`, `FT.DEL`, `FT.SEARCH`, `FT.SUGGEST` | [DSL riêng](search-query-dsl.md) |
| `WATCH key …`, `UNWATCH`, `MULTI`, `DISCARD`, `EXEC` | `+OK`, khi đang xếp lệnh trả `+QUEUED`. EXEC trả mảng kết quả hoặc `*-1` nếu xung đột |
| `SUBSCRIBE channel …`, `UNSUBSCRIBE [channel …]`, `PUBLISH channel message` | mảng theo RESP2 Pub/Sub hoặc số người nhận, không lưu bền |

Lỗi cú pháp hay arity dùng `-ERR`, vượt ngân sách dùng `-OOM`, lỗi journal dùng `-MISCONF`, ghi vào bản sao dùng `-READONLY`. Validation phải xong trước thay đổi có hiệu lực. Lệnh đọc hợp lệ có thể kích hoạt lazy expiry. Lỗi từng lệnh không làm hỏng khung TCP tiếp theo.

Khi ghi AOF thất bại, máy chủ hủy các phản hồi chưa gửi của lô đang đợi ghi và trả một `-MISCONF` cho mỗi request hoàn chỉnh trong lô. Client vẫn đọc được phản hồi tại vị trí `EXEC`. Máy chủ hủy WATCH, giao dịch chờ và đăng ký kênh của phiên khi phát hiện lỗi. Trên cùng kết nối, vẫn có thể xác thực bằng `AUTH`. Sau đó chỉ còn `PING`, `ECHO`, `INFO` và `QUIT` hoạt động. Các lệnh dữ liệu tiếp tục nhận `-MISCONF` tới khi máy chủ khởi động lại. Dùng `INFO` để xem `aof_failed`. Các chỉ số bộ nhớ có thể bao gồm thay đổi chưa ghi bền.

## Bộ đếm nguyên tử

Khóa vắng hoặc hết hạn bắt đầu từ 0. Khóa đang sống giữ nguyên mốc hết hạn. Giá trị hiện tại, toán hạng và kết quả phải nằm trong khoảng số nguyên có dấu 64 bit. Chỉ chấp nhận dạng thập phân chuẩn như `0`, `7`, `-2`. Các dạng `-0`, `01`, `+1`, số có khoảng trắng và chuỗi rỗng trả ERR. DECRBY từ chối toán hạng −2⁶³ vì đổi dấu sẽ vượt giới hạn. Khóa tài liệu trả WRONGTYPE.

Mỗi lệnh đọc, tính và ghi trong cùng lượt event loop. Lỗi kiểu, tràn số hoặc OOM giữ nguyên khóa còn sống, thứ tự LRU và WATCH. AOF và bản sao nhận giá trị cuối kèm hạn tuyệt đối. Nếu mất kết nối sau khi gửi lệnh, thử lại có thể cộng hai lần.

## Đọc và ghi nhiều khóa

MGET đọc tối đa 255 khóa tại cùng một thời điểm. Mỗi lần xuất hiện của một khóa được tính riêng, kể cả khóa trùng. Giới hạn riêng của PyRediSearch là 2 MiB tổng dữ liệu chuỗi trong phản hồi, chưa tính khung RESP2. Nếu vượt, trả ERR trước khi sao chép dữ liệu hoặc đổi thứ tự LRU. Khi thành công, cập nhật LRU cho các chuỗi theo thứ tự đọc.

MSET và MSETNX nhận tối đa 127 cặp và vẫn chịu giới hạn kích thước request. Với khóa lặp, dùng giá trị và vị trí của lần xuất hiện cuối. MSETNX xét các khóa ở trạng thái trước lệnh, kể cả tài liệu. Nếu điều kiện không đạt, giữ nguyên mọi khóa còn sống. MSET thay cả chuỗi và tài liệu, bỏ hạn cũ và dọn chỉ mục tương ứng.

Nếu tổng chi phí của các giá trị cuối vượt maxmemory, lệnh ghi báo OOM trước khi thay khóa hoặc đuổi LRU. Khi ghi, thu hồi dung lượng của tất cả khóa đích trước, sau đó mới chọn nạn nhân LRU nếu cần. Mọi thay đổi của lô, kể cả khóa bị đuổi, cùng nằm trong một frame AOF và một offset nhân bản. Trong EXEC, dùng chung frame với các lệnh còn lại. Không ghi frame khi MSETNX trả 0.

## Ghi có điều kiện

Các tùy chọn [SET](https://redis.io/docs/latest/commands/set/) không phân biệt hoa thường và có thể đổi vị trí. Chọn tối đa một điều kiện, một GET và một tùy chọn thời hạn. Lệnh có tùy chọn trùng, xung đột, thiếu giá trị hoặc số thời gian không dương trả lỗi trước khi xét điều kiện.

- `NX` chỉ ghi khi khóa chưa tồn tại hoặc đã hết hạn. `XX` chỉ ghi khi khóa còn sống. Nếu không thỏa, giữ nguyên LRU, WATCH, nhật ký và offset nhân bản của khóa đang sống.
- `GET` trả về chuỗi cũ kể cả khi không ghi, hoặc null bulk khi khóa vắng. Nếu giá trị cũ là tài liệu, trả WRONGTYPE và giữ nguyên chỉ mục. Không dùng GET thì SET có thể thay tài liệu bằng chuỗi.
- `EX` và `PX` tính từ thời điểm thực thi theo giây và mili giây. `EXAT` và `PXAT` là mốc Unix theo cùng đơn vị. Khi đạt điều kiện với mốc đã qua, xóa giá trị cũ. `KEEPTTL` giữ nguyên hạn tuyệt đối của khóa cũ. Không đặt tùy chọn thời hạn thì khóa mới không hết hạn.
- Trong MULTI, kiểm tra điều kiện tại EXEC. AOF và bản sao chỉ nhận hiệu ứng cuối, không đánh giá lại điều kiện hay cộng thêm thời gian khi phục hồi.

GETDEL và GETEX đều cần quyền ghi, kể cả GETEX không có tùy chọn. Khóa vắng trả null bulk, tài liệu trả WRONGTYPE. GETEX nhận thời gian dương như SET. Khi mốc tuyệt đối đã qua, lệnh vẫn trả chuỗi trước khi xóa. Mỗi lệnh dùng cùng một thời điểm để đọc và cập nhật. Chỉ hiệu ứng ghi thực tế mới vào AOF và luồng nhân bản.

## Thay đổi hạn dùng

SET, các lệnh đặt và đọc hạn, DEL, FT.DEL, WATCH và EXISTS lấy một mốc thời gian cho mỗi lệnh. Kể cả khi đồng hồ chuyển sang mili giây kế tiếp, mọi khóa trong cùng lệnh đều xét hạn tại mốc đó.

Mọi tham số thời hạn của SET, GETEX, FT.ADD và các lệnh đặt hạn dùng số nguyên thập phân có dấu 64 bit. Không nhận dấu cộng, số 0 thừa ở đầu hay `-0`. Kiểm tra giới hạn số nguyên 64 bit ngay khi đổi giây sang mili giây và sau khi tính hạn tuyệt đối. Khi sai định dạng hoặc tràn số, giữ nguyên giá trị và hạn cũ.

Bốn lệnh [đặt hạn](https://redis.io/docs/latest/commands/expire/) cho phép kết hợp `XX` với `GT` hoặc `LT` theo cả hai thứ tự. Lặp cùng điều kiện có tác dụng như ghi một lần. Không kết hợp `NX` với điều kiện khác hoặc `GT` với `LT`. `NX` cần khóa đang tồn tại và chưa có hạn, `XX` cần khóa đang có hạn. `GT` chỉ cho phép dời hạn muộn hơn, `LT` chỉ cho phép dời hạn sớm hơn. Khi so sánh, khóa chưa có hạn được xem là sống vô thời hạn. Hai mốc bằng nhau không thỏa GT hoặc LT.

Trả 0 khi khóa không tồn tại hoặc không thỏa điều kiện, trả 1 khi đã đặt hạn hoặc xóa khóa vì hạn mới đã đến. `PERSIST` bỏ hạn, giữ nguyên giá trị và chỉ mục. Lệnh không đổi hạn do điều kiện không thỏa không sinh hiệu ứng AOF và không làm bẩn WATCH. Các lệnh này áp dụng cho cả chuỗi lẫn tài liệu.

## Xác thực

Khi bật ACL, trước khi xác thực chỉ có AUTH và QUIT được phép trên cổng dữ liệu. Thiếu xác thực trả `-NOAUTH`, sai thông tin trả `-WRONGPASS`, thiếu quyền trả `-NOPERM`. Ba lần xác thực sai liên tiếp trên cùng kết nối sẽ đóng kết nối. Không bật ACL thì AUTH trả lỗi. [Danh sách quyền và cách tạo mã](../docs/access.md).

AUTH không được xếp hàng. Mọi lần gọi, kể cả thất bại, đều gỡ WATCH, hủy giao dịch, bỏ các kênh đã đăng ký và xóa quyền cũ trước khi kiểm tra tài khoản mới. Kiểm tra quyền trước khi xếp lệnh trong MULTI. Lệnh bị từ chối làm EXEC trả EXECABORT. Tài khoản đọc không được ghi dữ liệu hoặc đổi vai trò node. Đọc vẫn có thể chạm LRU hay dọn khóa hết hạn.

## Thứ tự và giao dịch

EXEC chốt thời gian khi bắt đầu thực thi, dùng chung cho kiểm tra WATCH và mọi lệnh trong hàng đợi. Khóa hết hạn sau WATCH nhưng trước hoặc đúng mốc EXEC gây xung đột. Hạn tương đối tính từ mốc EXEC. Sau khi EXEC kết thúc, lệnh mới đọc lại đồng hồ.

Mỗi thay đổi đồng bộ trên loop bao gồm kiểm tra trạng thái, KV, LRU, index, đánh dấu WATCH và tạo hiệu ứng journal. Không có `await` giữa các bước này. EXEC kiểm tra cả hết hạn và eviction, chạy tuần tự không xen lệnh client khác và ghi hiệu ứng trong một bản ghi. WATCH phải phát hiện cả tạo rồi xóa key vắng. Lệnh không hỗ trợ hoặc sai arity khi xếp hàng làm EXEC trả EXECABORT. Lỗi lúc thực thi nằm ở đúng vị trí trong mảng, không rollback lệnh đã chạy. Giới hạn số lệnh, request và kích thước câu trả lời giao dịch. Giải phóng subscription và WATCH khi đóng socket. Pub/Sub giao tối đa một lần.

Khi bật AOF, máy chủ đợi mốc xác nhận của các lệnh đã gửi vào nhật ký trước khi thực thi PUBLISH, SUBSCRIBE hoặc UNSUBSCRIBE. Nếu ghi lỗi, máy chủ bỏ qua thao tác Pub/Sub đó và trả MISCONF. Khi đăng ký thành công, máy chủ đưa phản hồi SUBSCRIBE vào luồng TCP trước khi cho phiên khác gửi tin trên kênh vừa đăng ký. PUBLISH vẫn có thể mất khi kết nối đứt hoặc máy chủ dừng. AOF chỉ lưu thay đổi dữ liệu, không phát lại thông báo.

Tương thích trong tập lệnh trên với `redis-cli -2` và `redis.Redis(protocol=2)`. Không cam kết tương thích binary AOF, module Redis Search hay toàn bộ Redis.

## Quản trị và giới hạn

- `CONFIG GET appendonly` và `CONFIG GET save` phục vụ redis-benchmark, chỉ đọc. Các trường khác trả mảng rỗng. Không có CONFIG SET.
- [REPLICAOF và PY.SYNC](replication.md) dùng cho node đọc thử nghiệm. Lệnh chuyển vai trò chỉ chấp nhận loopback trên node rỗng và tắt AOF.
- MULTI cho tối đa 16 lệnh, tổng 2 MiB tên lệnh và payload. Một GET trả tối đa 1 MiB cộng framing. WATCH tối đa 256 key và Pub/Sub tối đa 256 kênh mỗi phiên. PUBLISH không vào AOF. Người nhận quá chậm có thể bị ngắt kết nối. Khi dừng máy chủ, các kết nối có tối đa 2 giây để gửi hết dữ liệu còn trong bộ đệm trước khi máy chủ buộc đóng socket. Thời hạn này không áp dụng cho việc ghi và đồng bộ AOF. Phản hồi chưa đến client có thể bị mất dù lệnh đã được ghi.

Trong `INFO`, `aof_queued_frames` đếm các frame còn nằm trong hàng đợi. Khi worker lấy một lô ra, số này giảm ngay. `aof_pending_bytes` vẫn tính cả lô đang chờ I/O. Cả hai bằng 0 khi tắt AOF. Hàng đợi rỗng không xác nhận dữ liệu đã qua fsync.

## Thời gian chờ nhận lệnh

Sau khi xử lý các lệnh trọn vẹn, máy chủ loại phần dữ liệu đã đọc khỏi bộ đệm. Nếu còn một frame dở, máy chủ cho tối đa 10 giây kể từ lúc bắt đầu chờ phần tiếp theo. Gửi thêm vài byte không gia hạn. Một lệnh đã hoàn tất kết thúc thời hạn đó, kể cả khi cùng gói có phần đầu của lệnh kế tiếp. Quy tắc này áp dụng cả khi đang nghe kênh Pub/Sub. Khi quá hạn, máy chủ tăng `request_timeouts` trong INFO, gửi `-ERR request timeout` nếu có thể rồi đóng kết nối, bỏ phần thiếu, WATCH, MULTI và các đăng ký kênh. Không áp dụng hạn 10 giây này cho lệnh đã nhận đủ đang chờ ghi đĩa.

Nếu không còn byte dở, kết nối thường có thể chờ lệnh mới khoảng 120 giây. Chỉ tính thời gian khi đang chờ đọc lệnh mới. Không đóng kết nối vì nhàn rỗi trong lúc xử lý lệnh, chờ hàng đợi AOF, chờ xác nhận ghi đĩa hoặc gửi phản hồi. Phiên đang nghe kênh và luồng đồng bộ đã bắt tay không chịu hạn nhàn rỗi này. Thời gian đo bằng đồng hồ đơn điệu của event loop.

Các trường `INFO` cho [thu gọn AOF](aof-format.md#tự-động-thu-gọn) bằng 0 khi không có nhật ký. `aof_current_size` là số byte máy chủ đã ghi xong vào tệp, chưa tính dữ liệu đang chờ và không bảo đảm đã fsync. `aof_base_size` là mốc tăng trưởng sau khi mở hoặc thay tệp. `aof_auto_rewrite_min_bytes` là ngưỡng cấu hình. `aof_rewrites` đếm số lần thu gọn thành công và `aof_rewrite_failures` đếm số lần thất bại kể từ khởi động. Cả hai tính chung yêu cầu tự động và thủ công.
