# Luật dự án Moni

> **Không có hệ thống tốt nhất, chỉ có hệ thống phù hợp.** Kiến trúc đơn giản chạy ổn định hơn kiến trúc đầy đủ. Mọi luật dưới đây phục vụ câu này.

Áp dụng cho mọi thay đổi: người, AI trong VS Code, người review. Vi phạm một điều là **không merge**.

## 1. Phạm vi

**L1. Không ticket, không code.** Ticket dùng đúng mẫu `docs/TICKET_TEMPLATE.md`, đủ 5 mục: *Vấn đề · Bằng chứng · Thay đổi · Không làm · Tiêu chí xong*. "Bằng chứng" phải là output, log, ảnh hoặc dòng code cụ thể, không phải cảm giác.

**L2. Theo giai đoạn.** Dự án đang ở giai đoạn **CHỐT** (tới khi tag `freeze-*`). Trong giai đoạn này chỉ được:
- sửa lỗi có bằng chứng;
- xoá thứ thừa;
- thêm thứ **bắt buộc để đo**.

Ý tưởng mới ghi vào `docs/BACKLOG.md`, không làm.

**L0. Đơn giản trước.** Hai cách cùng đạt mục tiêu thì chọn cách ít thành phần, ít code, ít phụ thuộc hơn. Thêm một thành phần mới phải trả lời được: *bỏ nó đi thì mất gì?* Không trả lời được thì không thêm.

**L3. Một PR, một mục đích.** Diff ≤ khoảng 400 dòng, không tính test và đổi tên cơ học. Lớn hơn thì tách PR.

## 2. Làm triệt để

**L4. Thay cái gì, xoá cái đó, trong cùng PR.** Code, config, rule, test, dashboard, tài liệu, biến `.env.example`, kịch bản demo/benchmark. Mô tả PR phải dán kết quả `grep` chứng minh tên cũ đã hết.

**L5. Bảng thành phần là nguồn sự thật.** `docs/COMPONENTS.md` liệt kê mọi thứ đang chạy:

| Thành phần | Máy | Vì sao tồn tại | Ai giám sát nó |
|---|---|---|---|

Thứ không có trong bảng thì **xoá**. Thứ trong bảng mà không có người giám sát thì **thêm giám sát hoặc xoá**.

**L6. Không có gì "chết".** CI phải chặn được:
- rule dùng `job` không có trong `prometheus.yml`;
- job dùng file_sd mà không có gì sinh ra target;
- tên kiến trúc cũ (`items-api`, `nginx`, ...);
- service trong compose không có trong `COMPONENTS.md`.

## 3. Đúng và đo được

**L7. Bug thì test trước.** Commit test riêng, FAIL trên code cũ, rồi mới sửa.

**L8. Không bịa số.** Công cụ đo không bao giờ thay giá trị đo bằng giá trị kỳ vọng hay hằng số. Đo không được thì ghi `NA`/`ERROR` và đếm số lần lỗi.

**L9. Mọi tham số có cơ sở.** Ngưỡng, `for:`, cửa sổ, hằng số Engine đều ghi nhãn **C** (chuẩn), **S** (suy từ cấu hình), **Đ** (đoán, chờ dữ liệu) trong `docs/alerts.md`. Không đổi tham số nếu không có số liệu baseline/EVAL.

**L10. Một nguồn sự thật cho mỗi giá trị.** Công cụ và tài liệu đọc ngưỡng từ file rule, tên node từ inventory. Không chép tay sang chỗ khác.

## 4. Xong là xong

**L11. Định nghĩa XONG.** Một PR chỉ xong khi đủ cả 6 điều:
1. unit test và promtool xanh;
2. CI xanh;
3. đã triển khai lên lab, **cả 3 máy cùng commit**;
4. có phép thử sống, kèm output hoặc ảnh dán vào PR;
5. tài liệu và `COMPONENTS.md` đã cập nhật;
6. không còn mục "để sau" mà không ghi vào `BACKLOG.md`.

**L12. Review theo checklist** `.github/pull_request_template.md`. Thiếu một ô là trả về.

**L13. Secret.** Không commit `.env`, `inventory.yml`, token, `.pem`, `.patch`. Không dán AWS key, `.pem`, token Telegram vào chat hay ảnh.
