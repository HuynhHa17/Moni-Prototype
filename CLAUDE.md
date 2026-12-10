# Hướng dẫn cho AI làm việc trong repo này

Đọc và tuân thủ `docs/RULES.md` trước mọi thay đổi. Tóm tắt bắt buộc:

1. Chỉ làm theo ticket được giao. Không tự thêm tính năng, không refactor ngoài phạm vi. Ý tưởng thì ghi `docs/BACKLOG.md`.
2. Bug: commit test FAIL trước, rồi mới sửa.
3. Thay thế gì thì xoá cái cũ trong cùng PR (code, config, rule, test, dashboard, docs, `.env.example`, demo/benchmark). Dán grep chứng minh.
4. Không đổi ngưỡng, `for:`, cửa sổ, hằng số Engine nếu ticket không ghi rõ.
5. Công cụ đo không được thay số đo bằng giá trị kỳ vọng/hằng số; lỗi thì ghi `NA`/`ERROR`.
6. Cập nhật `docs/COMPONENTS.md` khi thêm/bớt service.
7. Trước khi push: chạy `tests`, `src/engine/tests`, `src/agents/tests`, `promtool check rules`, `promtool test rules`.
8. Mở PR theo `.github/pull_request_template.md`, điền đủ checklist, **không tự merge**.
9. Chỗ ticket không rõ: dừng lại hỏi, không đoán.
10. Không commit `.env`, `inventory.yml`, token, `.pem`, `.patch`.
