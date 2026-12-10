## Ticket
<!-- đường dẫn hoặc tên ticket -->

## Mục đích (1 câu)

## Checklist (luật: docs/RULES.md)
- [ ] L2: thuộc phạm vi giai đoạn hiện tại (CHỐT: chỉ sửa lỗi / xoá thừa / thứ bắt buộc để đo)
- [ ] L3: một mục đích, diff ≤ ~400 dòng (không tính test)
- [ ] L4: đã xoá mọi thứ bị thay thế. Kết quả grep tên cũ:
```
(dán output)
```
- [ ] L5: `docs/COMPONENTS.md` đã cập nhật (hoặc không đổi thành phần)
- [ ] L4: dashboard bị ảnh hưởng đã sửa trong PR này (theo Phần G ticket chốt), kèm ảnh chụp trên lab:
- [ ] L7: commit test FAIL trên code cũ: `<hash>`, test fail: …
- [ ] L8: không có giá trị đo nào bị thay bằng hằng số hay giá trị kỳ vọng
- [ ] L9: tham số mới/đổi có nhãn C/S/Đ trong `docs/alerts.md`
- [ ] L11: unit test + promtool xanh (dán tóm tắt)
- [ ] L11: đã triển khai lab, 3 máy cùng commit `<hash>`
- [ ] L11: phép thử sống (output/ảnh):
- [ ] L13: không có secret trong diff

## Làm khác ticket (nếu có) và lý do
