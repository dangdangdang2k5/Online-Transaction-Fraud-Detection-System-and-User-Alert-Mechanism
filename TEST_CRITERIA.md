# 4. Test Criteria

Tài liệu này xác định các tiêu chí (Criteria) cần thiết trước khi bắt đầu và sau khi kết thúc quá trình kiểm thử hệ thống Fraud Detection.

## a) Entry Criteria (Tiêu chí bắt đầu kiểm thử)
Kiểm thử chỉ được tiến hành khi hệ thống thỏa mãn toàn bộ các điều kiện đầu vào dưới đây:

1. **System đã deploy chưa?**
   - [x] Hệ thống (Kafka, API Server, Fraud Engine) đã được triển khai (deploy) thành công trên môi trường thử nghiệm (Local hoặc Docker) mà không gặp lỗi khởi động.
2. **API hoạt động chưa?**
   - [x] Các Endpoints API (đặc biệt là `/api/v1/transactions` và `/api/v1/stream` SSE) đã up và phản hồi bình thường (Status 200/202).
3. **Có test data chưa?**
   - [x] Bộ dữ liệu kiểm thử (Test Data) đã được chuẩn bị đầy đủ bao gồm các thông số cho cả 3 kịch bản: An toàn (Low Risk), Cần xác thực (Medium Risk) và Gian lận (High Risk).
4. **Add an item (Tính năng cơ bản):**
   - [x] Giao diện cho phép nhập một giao dịch (item) mới và đẩy thành công vào hệ thống.

---

## b) Exit Criteria (Tiêu chí hoàn thành kiểm thử)
Quá trình kiểm thử được coi là hoàn tất và đạt yêu cầu khi thỏa mãn các điều kiện đầu ra sau:

1. **% test pass bao nhiêu thì ok?**
   - **Tối thiểu 95%** tổng số các Test Case phải được Pass.
   - Đặc biệt, tỷ lệ Pass Rate phải đạt **100%** đối với các luồng chức năng cốt lõi (Core Scenarios/P0) như luồng gửi nhận giao dịch và cảnh báo gian lận mức High Risk.
2. **Bug severity cho phép:**
   - **Critical / High:** Chấp nhận **0** lỗi (Không được phép có lỗi gây sập hệ thống, mất kết nối Kafka hay sai lệch dữ liệu).
   - **Medium / Low:** Chấp nhận tối đa **2** lỗi nhẹ liên quan đến hiển thị UI/UX (ví dụ: text bị lệch, màu sắc chưa chuẩn), nhưng không ảnh hưởng đến luồng chức năng chính.
3. **Đạt KPI fraud detection chưa?**
   - [x] Hệ thống đạt độ chính xác (Accuracy) >= **98%** trong việc nhận diện đúng các ca gian lận theo bộ luật thiết kế (không có cảnh báo sai lệch nghiêm trọng - False Positive/False Negative đối với High Risk).
   - [x] Tốc độ phản hồi (Latency) đạt KPI Real-time: Thời gian từ lúc nhấn gửi giao dịch đến khi màn hình Dashboard nhận được thông báo phản hồi (qua SSE) phải dưới **1 giây**.
