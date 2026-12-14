# Bài tập: Thông báo đăng ký môn học (RabbitMQ - Java)

Dự án cài đặt hệ thống **Publish/Subscribe** bằng **Java** (`amqp-client`) và **RabbitMQ** gồm 4 chương trình chính (**Đăng ký**, **Email**, **Học phí**, **Thời khóa biểu**) và 1 chương trình mở rộng (**Thống kê sĩ số**) để kiểm chứng trực tiếp 5 câu hỏi của bài tập.

---

## 1. Kiến trúc hệ thống

```mermaid
flowchart LR
    P["Đăng ký (DangKyApp)<br/>Publisher"] -->|persistent JSON| E(("Fanout Exchange<br/>ex.course.registration<br/>durable=true"))
    E --> Q1["Queue: q.email<br/>durable=true"]
    E --> Q2["Queue: q.tuition<br/>durable=true"]
    E --> Q3["Queue: q.schedule<br/>durable=true"]
    E --> Q4["Queue: q.stats<br/>durable=true"]
    Q1 -->|manual ack| C1["Email (EmailApp)"]
    Q2 -->|manual ack + dedup| C2["Học phí (HocPhiApp)"]
    Q3 -->|manual ack + dedup| C3["Thời khóa biểu (ThoiKhoaBieuApp)"]
    Q4 -->|manual ack + dedup| C4["Thống kê sĩ số (ThongKeSiSoApp)"]
```

### Cấu trúc mỗi thông báo (JSON)
Mỗi thông báo đăng ký môn gồm đủ 4 trường theo yêu cầu:
```json
{
  "messageId": "MSG-Q1-001",
  "studentId": "SV001",
  "courseId": "INT3306",
  "credits": 3
}
```
- `messageId`: mã riêng của thông báo (dùng để nhận diện và chống cộng học phí 2 lần khi bị gửi trùng).
- `studentId`: mã sinh viên.
- `courseId`: mã môn học.
- `credits`: số tín chỉ.

---

## 2. Cấu trúc thư mục

```text
KTPM-Pub_Sub/
├── docker-compose.yml                              # Khởi chạy RabbitMQ 3 + Management UI
├── pom.xml                                         # Cấu hình Maven chuẩn (amqp-client, gson, slf4j)
├── lib/                                            # Thư viện JAR tải sẵn (chạy trực tiếp không cần Maven)
├── src/main/java/com/ktpm/pubsub/
│   ├── common/
│   │   ├── RabbitConfig.java                       # Cấu hình kết nối, Fanout Exchange, Queue durable/temp
│   │   ├── RegistrationMessage.java                # Mô hình dữ liệu thông báo JSON
│   │   └── ConsoleHelper.java                      # Hỗ trợ hiển thị UTF-8 trên Windows console
│   ├── producer/
│   │   └── DangKyApp.java                          # Chương trình 1: Đăng ký (gửi mới, gửi 5 môn, gửi lại tin cũ)
│   └── consumer/
│       ├── EmailApp.java                           # Chương trình 2: Gửi email xác nhận
│       ├── HocPhiApp.java                          # Chương trình 3: Tính học phí (500,000 VND/tín chỉ) + dedup
│       ├── ThoiKhoaBieuApp.java                    # Chương trình 4: Cập nhật và in danh sách môn
│       └── ThongKeSiSoApp.java                     # Chương trình mở rộng (Câu 4): Thống kê sĩ số từng môn
├── scripts/                                        # Script biên dịch & chạy nhanh trên Windows PowerShell
│   ├── build.ps1
│   ├── run-dangky.ps1
│   ├── run-email.ps1
│   ├── run-hocphi.ps1
│   ├── run-thoikhoabieu.ps1
│   └── run-thongke.ps1
└── evidence/                                       # Ảnh chụp kết quả chạy thực tế cho 5 câu hỏi
```

---

## 3. Hướng dẫn chạy chương trình

### Yêu cầu
- Java 17+ (đã kiểm thử trên OpenJDK 21)
- Docker (để chạy RabbitMQ nhanh qua `docker-compose.yml`) hoặc RabbitMQ cài sẵn ở `localhost:5672` (`guest`/`guest`)

### Bước 1: Khởi động RabbitMQ
```powershell
docker compose up -d
```
Giao diện quản trị RabbitMQ Management UI truy cập tại `http://localhost:15672` (tài khoản `guest` / `guest`).

### Bước 2: Biên dịch mã nguồn Java
```powershell
powershell -ExecutionPolicy Bypass -File scripts\build.ps1
```

### Bước 3: Mở các terminal riêng và chạy 4 chương trình
- **Terminal 1 – Email:**
  ```powershell
  powershell -ExecutionPolicy Bypass -File scripts\run-email.ps1
  ```
- **Terminal 2 – Học phí** (mặc định `500,000 VND/tín chỉ`, có thể đổi bằng `--price 600000`):
  ```powershell
  powershell -ExecutionPolicy Bypass -File scripts\run-hocphi.ps1
  ```
- **Terminal 3 – Thời khóa biểu:**
  ```powershell
  powershell -ExecutionPolicy Bypass -File scripts\run-thoikhoabieu.ps1
  ```
- **Terminal 4 – Đăng ký** (mở menu tương tác: đăng ký 1 môn, đăng ký nhanh 5 môn, xem lịch sử, gửi lại thông báo cũ):
  ```powershell
  powershell -ExecutionPolicy Bypass -File scripts\run-dangky.ps1
  ```
  Hoặc dùng nhanh qua dòng lệnh:
  ```powershell
  scripts\run-dangky.ps1 --send SV001 INT3306 3 MSG-001
  scripts\run-dangky.ps1 --send-batch-5 SV001
  scripts\run-dangky.ps1 --resend MSG-001
  ```

---

## 4. Trả lời 5 câu hỏi (kèm bằng chứng thực nghiệm)

### Câu 1: Đăng ký 1 môn: Email, Học phí, Thời khóa biểu có đều nhận được thông báo không?

**Trả lời:** **Có**, cả 3 chương trình **Email**, **Học phí** và **Thời khóa biểu** đều nhận được đầy đủ thông báo đăng ký môn đó.  
Do hệ thống áp dụng mô hình **Publish/Subscribe** với **Fanout Exchange** (`ex.course.registration`): chương trình Đăng ký gửi thông báo lên exchange, còn mỗi dịch vụ khai báo một **hàng đợi (queue) riêng biệt** (`q.email`, `q.tuition`, `q.schedule`) và bind vào exchange đó. Khi có tin nhắn mới, Fanout Exchange sao chép (broadcast) tin nhắn tới toàn bộ các queue đã bind nên cả 3 chương trình đều nhận và xử lý độc lập.

![Bằng chứng Câu 1](evidence/q1_fanout_all_receive.png)

---

### Câu 2: Nếu cả 3 chương trình cùng đọc một hàng đợi thì chuyện gì xảy ra? Vì sao?

**Trả lời:** Khi cả 3 chương trình cùng đọc chung một hàng đợi (`q.shared`, thử nghiệm với cờ `--shared-queue`), mỗi thông báo đăng ký chỉ có **duy nhất 1 trong 3 chương trình** nhận được, 2 chương trình còn lại sẽ **không nhận được** (ví dụ gửi 3 môn `INT2204`, `INT2210`, `INT3306` thì mỗi dịch vụ chỉ nhận 1 môn khác nhau).  
**Vì sao:** Trong RabbitMQ, nhiều consumer cùng lắng nghe trên **một hàng đợi** sẽ hoạt động theo mô hình **Competing Consumers (Work Queue / Round-Robin)** — mỗi tin nhắn trong hàng đợi chỉ được phân phối cho 1 consumer duy nhất rồi xóa khỏi queue sau khi ack để chia tải, không sao chép cho consumer khác. Điều này làm sai lệch nghiệp vụ (sinh viên có môn trong thời khóa biểu nhưng không nhận email và không bị tính học phí).

> Lệnh tái hiện: chạy cả 3 chương trình với cờ `--shared-queue`, sau đó gửi 3 môn bằng `DangKyApp`.

![Bằng chứng Câu 2](evidence/q2_shared_queue.png)

---

### Câu 3: Tắt Học phí, đăng ký 5 môn rồi bật lại: Học phí có nhận đủ 5 không? Nếu mất thì sửa thế nào?

**Trả lời:**
- **Nếu dùng hàng đợi tạm (non-durable, `exclusive=true`, `autoDelete=true` — cờ `--non-durable`):** **Không nhận được (mất cả 5/5)**. Vì ngay khi tắt chương trình Học phí, RabbitMQ tự động xóa hàng đợi tạm đó nên 5 thông báo gửi trong lúc tắt không có queue nào lưu giữ và bị rơi mất.
- **Cách sửa để nhận đủ 5/5:**
  1. **Queue durable có tên cố định:** Khai báo `ex.course.registration` với `durable = true` và queue riêng `q.tuition` với `durable = true, exclusive = false, autoDelete = false` rồi bind sẵn vào exchange. Khi tắt Học phí, queue `q.tuition` vẫn tồn tại và giữ lại toàn bộ 5 thông báo chờ xử lý.
  2. **Message persistent:** Ở chương trình Đăng ký, gửi thông báo với `deliveryMode = 2` (`BasicProperties.Builder().deliveryMode(2)`) để RabbitMQ ghi tin nhắn xuống đĩa, không bị mất kể cả khi RabbitMQ khởi động lại.
  3. **Ack thủ công (Manual Ack):** Ở chương trình Học phí, đặt `autoAck = false` và chỉ gọi `channel.basicAck(...)` sau khi đã cộng và lưu học phí thành công, tránh mất tin nếu ứng dụng crash giữa chừng.

Sau khi áp dụng 3 cơ chế trên (chế độ mặc định của `HocPhiApp`), tắt Học phí → đăng ký 5 môn → bật lại Học phí sẽ **nhận đủ 5/5 thông báo** (tổng 15 tín chỉ = `7,500,000 VND`).

![Bằng chứng Câu 3](evidence/q3_offline_durable.png)

---

### Câu 4: Muốn thêm chương trình Thống kê sĩ số từng môn, có phải sửa chương trình Đăng ký không?

**Trả lời:** **Không phải sửa bất kỳ dòng code nào** của chương trình Đăng ký (`DangKyApp`), và cũng không cần sửa Email, Học phí hay Thời khóa biểu.  
**Vì sao:** Kiến trúc **Publish/Subscribe** qua **Fanout Exchange** giúp tách rời hoàn toàn bên gửi và bên nhận (**loose coupling**). Chương trình Đăng ký chỉ đẩy sự kiện lên `ex.course.registration` mà không biết có bao nhiêu dịch vụ đang tiêu thụ. Để mở rộng thêm tính năng thống kê, chỉ cần tạo chương trình mới `ThongKeSiSoApp`, khai báo queue riêng `q.stats` và bind vào `ex.course.registration` là tự động nhận được mọi thông báo đăng ký môn.

> Lệnh chạy chương trình mới:
> ```powershell
> powershell -ExecutionPolicy Bypass -File scripts\run-thongke.ps1
> ```

![Bằng chứng Câu 4](evidence/q4_add_stats_service.png)

---

### Câu 5: Một thông báo bị gửi 2 lần: học phí có bị cộng 2 lần không? Sửa thế nào?

**Trả lời:**
- **Trước khi sửa (không kiểm tra trùng — cờ `--no-dedup`):** **Có**, học phí **bị cộng 2 lần** (ví dụ 3 tín chỉ = `1,500,000 VND` bị cộng thành `3,000,000 VND`) vì RabbitMQ chỉ đảm bảo cơ chế gửi *at-least-once* và consumer không tự phân biệt tin mới với tin gửi lại.
- **Cách sửa (Idempotent Consumer – khử trùng lặp bằng `messageId`):**
  - Tận dụng **mã riêng của thông báo (`messageId`)** gửi kèm trong payload.
  - Ở `HocPhiApp`, lưu tập hợp các `messageId` đã xử lý thành công (trong bộ nhớ `Set<String>` và lưu bền vững ra file `data/hocphi_state.json` / cơ sở dữ liệu để không bị quên sau khi restart).
  - Trước khi cộng tiền, kiểm tra xem `messageId` đã tồn tại chưa: nếu **đã tồn tại** thì bỏ qua không cộng tiền và vẫn gửi `basicAck` để xóa tin trùng khỏi hàng đợi; nếu **chưa tồn tại** thì cộng học phí, lưu lại `messageId` rồi mới gọi `basicAck`.

Sau khi sửa (chế độ mặc định của `HocPhiApp`), gửi lại đúng thông báo cũ (`--resend MSG-DUP-002`) thì Học phí phát hiện `[TRÙNG LẶP - BỎ QUA]` và tổng tiền giữ nguyên chính xác `1,500,000 VND`.

![Bằng chứng Câu 5](evidence/q5_duplicate_message.png)
# PubSub-Demo
