# Báo cáo Lab 21: tra giao dịch tương tự trong luồng phê duyệt thẻ

Họ tên: Nguyễn Thanh Tùng · MSSV: 2A202603957 · Mã học viên (`--team`): T110

Máy đo: CPU 11th Gen Intel(R) Core(TM) i7-1165G7 @ 2.80GHz, số lõi 4 nhân vật lý / 8 luồng logic, RAM 16 GB (16.107 MB), hệ điều hành Windows 11 Home Single Language (Docker Desktop WSL2), compose dùng (`compose.yaml` hay thêm `compose.small.yaml`): `compose.yaml`

Quy ước: mọi con số phải có trong `results/`. Ghi đường dẫn tệp và dòng (hoặc tham số) sau mỗi số. 3–5 trang, memo Phần E tối đa 1 trang.

## Phần A: ngân sách SLO

**A1.** Bảng chia ngân sách 100 ms:

| Bước trong luồng phê duyệt | Ước lượng (ms) | Lý do |
|---|---:|---|
| Mạng nội bộ, API Gateway, parse & validate bản tin (ISO 8583 / gRPC) | 10 | Đi qua 2–3 chặng mạng nội bộ (~1–2 ms/chặng) cộng giải mã, kiểm tra định dạng và xác thực bản tin. |
| Kiểm tra thẻ/tài khoản (trạng thái, số dư, hạn mức) và lấy 10 feature trước giao dịch (vd. `velocity_24h`) | 15 | Đọc từ online feature store / Redis trong bộ nhớ (~1–3 ms/lần đọc); gộp lô các truy vấn và chạy song song để không cộng dồn. |
| Tra vector giao dịch tương tự | 25 | Chạy tuần tự sau khi có vector feature. Đây là bước nặng I/O và CPU nhất (tìm k hàng xóm gần nhất trên tập lớn), nên bị chặn trần 25 ms để không lấn phần của các bước khác. |
| Rule engine + model chấm điểm gian lận (kết hợp điểm từ k hàng xóm) | 20 | Suy luận model tabular nhẹ ~5–10 ms, rule engine ~2–5 ms, cộng bước tổng hợp điểm từ k hàng xóm. |
| Ghi quyết định / đẩy sự kiện audit log (bất đồng bộ) | 5 | Đẩy vào hàng đợi (Kafka/queue) không chờ ghi đĩa; chỉ tính chi phí enqueue, không chặn đường trả lời. |
| Dự phòng đuôi (headroom / buffer) | 25 | Hấp thụ network jitter, hàng đợi CPU, GC pause, retry; không phân bổ hết 100 ms cho các bước để tránh vỡ SLO khi gặp đuôi chậm. |
| **Tổng** | **100** | |

Vì sao SLO đặt trên p99 chứ không phải trung bình: Độ trễ của luồng phê duyệt có phân phối lệch phải với đuôi dài, không đối xứng quanh trung bình. Khi phần lớn request rất nhanh, `mean` bị kéo xuống thấp và che mất nhóm request bị nghẽn do hàng đợi CPU, page fault, lock, checkpoint hoặc network jitter. Tác động nghiệp vụ nằm ở nhóm đuôi này: ở giờ cao điểm 2.000 giao dịch/giây, 1% vượt ngưỡng tương đương khoảng 20 giao dịch/giây. Khi bước chấm điểm vượt ngưỡng timeout 100 ms của switch thẻ, hệ thống buộc phải chọn một trong hai: timeout (từ chối nhầm giao dịch của khách thật) hoặc duyệt trước, kiểm tra sau bất đồng bộ (kẻ gian có thể rút tiền trước khi bị phát hiện). Rủi ro thứ hai đặc biệt đáng kể vì các đợt chiếm đoạt tài khoản thường dồn 2–4 giao dịch liên tiếp trong thời gian ngắn, đúng vào lúc hệ thống dễ nghẽn đuôi nhất.

Việc ghép nhiều bước làm đuôi khuếch đại. Luồng trong bảng trên có M = 5 bước tuần tự (gateway, kiểm tra thẻ và lấy feature, tra vector, chấm điểm, ghi audit). Nếu mỗi bước có 1% khả năng vượt ngưỡng p99 của chính nó và các bước độc lập, xác suất một giao dịch dính ít nhất một bước chậm là 1 − 0,99^5 ≈ 4,9%, tức khoảng 98 giao dịch/giây ở 2.000 giao dịch/giây, gấp gần 5 lần tỷ lệ của từng bước riêng lẻ. Vì vậy ngân sách chỉ phân bổ 75 ms cho 5 bước và giữ 25 ms headroom để hấp thụ phần vượt của nhóm giao dịch này, đồng thời mỗi thành phần phải được khoá theo p99 thay vì mean để p99 toàn luồng không vượt 100 ms.

**A2.** Số đo exact search trên PaySim (`results/fraud.csv`, dòng `index=none`, 1 client, ~70.000 dòng × 10 chiều): p50 = 12,184 ms, p99 = 17,364 ms.

Ở quy mô này, p99 = 17,364 ms vẫn dưới trần 25 ms, nên chưa bắt buộc ANN về mặt độ trễ của một truy vấn đơn lẻ. Biên độ an toàn lại mỏng: chỉ với ~70.000 dòng và 1 client không tranh chấp, p99 đã chiếm 69,5% ngân sách 25 ms (p50 chiếm 48,7%), còn dư 7,6 ms (30,5%).

Khi có nhiều client đồng thời, kết luận đảo chiều. Quét tuần tự chiếm trọn một lõi trong ~12 ms, nên 4 lõi CPU của container Postgres chỉ phục vụ tối đa khoảng 4 × (1000 / 12,184) ≈ 330 truy vấn/s. Ở 2.000 giao dịch/giây giờ cao điểm, tải đến gấp ~6 lần năng lực đó (cần ~24 lõi): hàng đợi tăng không giới hạn và p99 vượt 25 ms, thậm chí vượt cả ngân sách 100 ms. Ngay cả ở ~65% mức sử dụng CPU (~200 truy vấn/s), thời gian chờ hàng đợi đã cộng thêm vào đuôi p99.

Ngưỡng quy mô, ngoại suy tuyến tính O(N) từ N₀ = 70.000:
- p99 vượt 25 ms (1 client): N ≈ 70.000 × 25 / 17,364 ≈ 100.800 dòng.
- p50 vượt 25 ms (1 client): N ≈ 70.000 × 25 / 12,184 ≈ 143.600 dòng.
- Với tải 2.000 truy vấn/s trên 4 lõi, mỗi truy vấn chỉ được dùng ~2 ms CPU, tương ứng N ≈ 70.000 × 2 / 12,184 ≈ 11.500 dòng.

Với dữ liệu ngân hàng thực tế (hàng triệu đến hàng trăm triệu giao dịch lịch sử), exact scan cho p99 khoảng 250 ms ở 1 triệu dòng, 2,5 s ở 10 triệu dòng và 25 s ở 100 triệu dòng (chỉ tính 1 client, trong điều kiện bảng nằm gọn trong RAM). Vậy ANN trở nên bắt buộc từ cỡ ~10^5 dòng nếu xét riêng độ trễ 1 client, và sớm hơn nữa (cỡ ~10^4 dòng) khi xét thông lượng đồng thời; ở quy mô sản xuất thì không còn lựa chọn nào khác.

**A3.** Đầu gối trong `results/ramp.csv` và `results/ramp.png`: đầu gối nằm ở `conc = 8 → 16`. Ở `conc = 2 → 4`, `server_cores` tăng gần tuyến tính (1,24 → 2,47 lõi), QPS tăng mạnh (1140,1 → 1866,3) và p99 giữ thấp (3,39 → 4,10 ms). Ở `conc = 8`, CPU đạt 3,64/4,0 lõi (~91%), QPS chỉ tăng thêm 6,4% (1866,3 → 1986,2) trong khi p99 tăng hơn gấp đôi (4,10 → 9,68 ms): hàng đợi bắt đầu xuất hiện. Ở `conc = 16`, CPU chạm 3,94/4,0 lõi (~98,5%), QPS đạt đỉnh 2151,8 với p99 = 17,82 ms (vẫn ≤ 25 ms). Sau đầu gối, CPU không còn dư địa, QPS giảm nhẹ (2151,8 → 2111,5 → 2055,8 ở `conc = 32`, `64`) do context switch và tranh chấp, còn p99 tăng theo hàng đợi (17,82 → 36,18 → 71,29 ms), vỡ trần 25 ms từ `conc = 32`. `throttled_pct = 0,0%` vì container ghim lõi cứng bằng `cpuset: 0-3` thay vì quota CFS, nên độ trễ tăng là do xếp hàng chứ không do bị giới hạn CPU. Điểm `conc = 1` có p99 = 56,84 ms dù p50 chỉ 1,67 ms: đây là hiệu ứng cold-cache do chạy `ramp` ngay sau khi khởi động lại Postgres (index HNSW 371,1 MB chưa nằm trong `shared_buffers`); sang `conc = 2` index đã ấm nên p99 tụt về 3,39 ms. Vì vậy `conc = 1` không đại diện cho trạng thái ổn định.

Kiểm `L = X*R` so với `conc`: `littles_L` (= qps × mean_ms / 1000) tại `conc = 1, 2, 4, 8, 16, 32, 64` lần lượt là 1,00 · 2,00 · 3,99 · 8,00 · 16,01 · 32,03 · 64,16, khớp `conc` trong sai số ≤ 0,3% ở cả trước và sau đầu gối. Điều này đúng với mô hình closed-loop, nơi luôn có đúng `conc` yêu cầu đang lưu chuyển, và cho thấy phép đo nhất quán (không mất request, không lỗi đếm). Độ lệch nhỏ ở `conc = 64` (64,16) do các request gửi sát mốc 10,0 s hoàn tất trễ hơn `end_ns` cỡ mean_ms (~31 ms), làm thời gian chạy thực tế nhỉnh hơn 10,00 s khoảng 0,3% (64 × 10,03 / 10,0 ≈ 64,2).

Số replica cho 2 000 TPS giờ cao điểm: năng lực thô của 1 replica 4 lõi đạt p99 ≤ 25 ms là 1986,2 QPS ở `conc = 8` (p99 = 9,68 ms) và tối đa 2151,8 QPS ở `conc = 16` (p99 = 17,82 ms, CPU 98,5%). Chia thô 2000 / 2151,8 ≈ 0,93 tức 1 replica, nhưng điểm vận hành như vậy không an toàn trong production vì: (1) tải thẻ thật là open-loop với các đợt dồn (arrival kiểu Poisson/burst), không tự hãm như closed-loop, nên p99 thực cao hơn số đo (coordinated omission); (2) số đo chỉ gồm tải đọc, chưa tính ghi/xoá đồng thời và VACUUM (Phần D), mạng và serialization; (3) yêu cầu sẵn sàng cao 24/7 cần dự phòng N+1. Chọn mức tải mục tiêu ~70% công suất đỉnh: 0,7 × 2151,8 ≈ 1500 QPS/replica (nằm giữa vùng `conc = 4..8`, p99 ≈ 4–10 ms, còn dư địa hấp thụ burst). Số replica chạy tải = ⌈2000 / 1500⌉ = 2. Cộng 1 replica dự phòng N+1: **3 replica**, mỗi replica chịu ~667 TPS (~31% công suất đỉnh) khi đủ node, và ~1000 TPS (~46%) khi mất 1 node, vẫn dưới mức mục tiêu 70%.

## Phần B: index và đánh đổi

**B1.** Bảng cấu hình (4 cấu hình, đều dùng `--opt` mặc định, `conc = 8`). Kèm `results/pareto.png`.

| engine | `--opt` | build (s) | dung lượng (MB) | RAM (MB) | `--set` rẻ nhất đạt recall ≥ 0,90 | recall | QPS |
|---|---|---:|---:|---:|---|---:|---:|
| `pg-hnsw` | mặc định (`m=16,ef_construction=64`) | 58,5 | 371,1 | 837,9 | `ef_search=20` | 0,9026 | 3066,4 |
| `pg-vchordrq` | mặc định (`lists=300,build_threads=4`) | 10,9 | 394,5 | 879,9 | `probes=10` | 0,9119 | 1638,1 |
| `pg-halfvec` | mặc định (`m=16,ef_construction=64`) | 54,1 | 185,6 | 896,4 | `ef_search=20` | 0,9024 | 2566,4 |
| `qd-int8` | mặc định (`m=16,ef_construct=64`) | 9,1 (chưa tính `load_s` = 9,2) | 755,0 | 869,8 | `ef=32` | 0,9019 | 2069,9 |

Ghi chú: dung lượng `qd-int8` là tổng thư mục collection trên đĩa (WAL, vector float32 gốc để rescore và bản nén int8). Ở `ef=32` lượt đầu có `errors = 8` trên Windows (tiến trình con nạp DLL gRPC chậm hơn `warm = 3,0 s`). Các lượt ấm ở `ef=64` có `errors = 0`.

VectorChord so với HNSW:
- Build nhanh hơn 58,5 / 10,9 ≈ 5,37×. HNSW phải chèn từng đỉnh và tìm hàng xóm để nối cạnh đa tầng (nhiều phép tính khoảng cách, tranh chấp page đồ thị). IVF + RaBitQ chỉ gom cụm k-means (`lists=300`) rồi lượng tử hoá từng vector độc lập, song song trên `build_threads=4`.
- Cái giá phải trả: để đạt recall ≥ 0,90 phải mở `probes=10` cụm, nên QPS giảm từ 3066,4 xuống 1638,1 (chậm hơn ~1,87×) và p99 tăng từ 6,10 lên 11,52 ms. Index lớn hơn một chút (394,5 so với 371,1 MB, +6,3%). Tâm cụm IVF cố định nên chất lượng có thể giảm nếu phân phối dữ liệu trôi theo thời gian.

`halfvec`:
- Dung lượng index giảm từ 371,1 xuống 185,6 MB, đúng 50,0%, vì mỗi chiều từ float32 (4 B) xuống float16 (2 B): 3.072 → 1.536 B/vector. `mem_mb` vẫn ~896 MB vì bảng gốc `items` còn cột float32 (380,8 MB) và page cache của container.
- QPS tăng ở `ef_search` lớn: ở `ef_search = 320`, `pg-halfvec` đạt 545,1 QPS (p99 = 27,41 ms) so với 476,4 QPS (p99 = 43,24 ms) của `pg-hnsw`, tức +14,4% QPS và −36,6% p99. Ở `ef_search = 160` hai cấu hình gần như ngang nhau (880,5 so với 870,8 QPS). Mỗi page 8 KB chứa gấp đôi số vector và băng thông bộ nhớ giảm một nửa khi đọc hàng trăm vector, nên lợi thế này lấn át chi phí ép kiểu `emb::halfvec(768)` khi duyệt sâu. Ở `ef_search` nhỏ (10–40) chi phí ép kiểu còn thấy rõ nên `pg-halfvec` chậm hơn.

**B2.** Ba lần chạy lại cùng một điểm (cấu hình: `qd-int8`, `ef=64`, `conc = 8`, đều `errors = 0`): QPS 1960,8 · 2179,6 · 1982,5 (trung bình 2041,0; biên độ 218,8 ≈ 10,7%; độ lệch chuẩn mẫu ≈ 120,5 ≈ 5,9%; p99 nhảy từ 6,14 đến 12,11 ms), recall 0,9498 · 0,9498 · 0,9498 (dao động bằng 0).
- Recall không đổi vì phép đo tất định trên cùng đồ thị đã dựng và cùng bộ `test`. QPS và p99 dao động do nhiễu lập lịch CPU (Windows/WSL2), gRPC và tiến trình sinh tải trong cửa sổ đo ngắn.
- Khác biệt tối thiểu đáng tin giữa hai cấu hình: chênh lệch QPS trong một lượt đo đơn phải lớn hơn ~15% (vượt biên độ nhiễu ~11%) mới kết luận; chênh dưới ~10% thì chưa đủ cơ sở, cần lặp lại ≥ 3 lần và so trung bình. Với recall trên cùng một index đã dựng, chênh lệch rất nhỏ vẫn đáng tin; nếu dựng lại index (HNSW chọn tầng ngẫu nhiên) thì cần đo riêng độ dao động (xem B3).

**B3.** Bảng PaySim (`results/fraud.csv`, k = 10, ~70.000 dòng):

| index | tham số | recall@k | fill | catch@1% | AUC | p99 (ms) |
|---|---|---:|---:|---:|---:|---:|
| exact (`none`) | - | 1,0000 | 1,0000 | 0,8915 | 0,9796 | 17,364 |
| hnsw (build 1) | m=16, efc=64, ef_search=5 | 0,4909 | 0,5006 | 0,8873 | 0,9684 | 1,337 |
| hnsw (build 1) | m=16, efc=64, ef_search=10 | 0,9776 | 1,0000 | 0,8873 | 0,9790 | 1,574 |
| hnsw (build 1) | m=16, efc=64, ef_search=20 | 0,9797 | 1,0000 | 0,8902 | 0,9792 | 1,808 |
| hnsw (build 1) | m=16, efc=64, ef_search=40 | 0,9826 | 1,0000 | 0,8906 | 0,9795 | 1,633 |
| hnsw (build 1) | m=16, efc=64, ef_search=100 | 0,9856 | 1,0000 | 0,8917 | 0,9796 | 1,850 |
| hnsw (build 2) | m=16, efc=64, ef_search=5 | 0,4732 | 0,5006 | 0,8551 | 0,9622 | 0,879 |
| hnsw (build 2) | m=16, efc=64, ef_search=10 | 0,9455 | 1,0000 | 0,8551 | 0,9753 | 1,798 |
| hnsw (build 2) | m=16, efc=64, ef_search=20 | 0,9528 | 1,0000 | 0,8619 | 0,9759 | 1,772 |
| hnsw (build 2) | m=16, efc=64, ef_search=40 | 0,9590 | 1,0000 | 0,8661 | 0,9761 | 2,204 |
| hnsw (build 2) | m=16, efc=64, ef_search=100 | 0,9686 | 1,0000 | 0,8732 | 0,9773 | 2,494 |
| hnsw (build 1) | m=4, efc=16, ef_search=5 | 0,4535 | 0,5004 | 0,8685 | 0,9632 | 1,710 |
| hnsw (build 1) | m=4, efc=16, ef_search=10 | 0,8483 | 1,0000 | 0,8802 | 0,9752 | 1,743 |
| hnsw (build 1) | m=4, efc=16, ef_search=20 | 0,8642 | 1,0000 | 0,8844 | 0,9766 | 1,477 |
| hnsw (build 1) | m=4, efc=16, ef_search=40 | 0,8755 | 1,0000 | 0,8849 | 0,9766 | 2,039 |
| hnsw (build 2) | m=4, efc=16, ef_search=5 | 0,4237 | 0,5002 | 0,8374 | 0,9558 | 5,417 |
| hnsw (build 2) | m=4, efc=16, ef_search=10 | 0,7446 | 1,0000 | 0,8531 | 0,9719 | 1,467 |
| hnsw (build 2) | m=4, efc=16, ef_search=20 | 0,7581 | 1,0000 | 0,8615 | 0,9732 | 1,409 |
| hnsw (build 2) | m=4, efc=16, ef_search=40 | 0,7697 | 1,0000 | 0,8665 | 0,9759 | 1,405 |
| ivfflat | lists=265, probes=1 | 0,8799 | 0,9996 | 0,8864 | 0,9786 | 1,321 |
| ivfflat | lists=265, probes=2 | 0,9789 | 1,0000 | 0,8900 | 0,9798 | 1,520 |
| ivfflat | lists=265, probes=4 | 0,9984 | 1,0000 | 0,8913 | 0,9796 | 1,907 |
| ivfflat | lists=265, probes=8 | 0,9999 | 1,0000 | 0,8913 | 0,9796 | 3,171 |
| ivfflat | lists=265, probes=32 | 1,0000 | 1,0000 | 0,8915 | 0,9796 | 7,104 |

Chú thích: m=16 build 1 có catch@1% 0,8873–0,8917 và build 2 có 0,8551–0,8732 qua các `ef_search`. Một số hàng ANN có p99 khoảng 1,6–2,2 ms.

- **B3a.** Có hai cấu hình cho `fill` < 1, và không cái nào gây exception.
  - HNSW với `ef_search = 5 < k = 10` (dòng 3, 8, 13, 17): fill = 0,5002–0,5006. `ef_search` là kích thước hàng đợi ứng viên khi duyệt tầng 0, nên bộ quét chỉ giữ ~5 ứng viên và trả ~5 dòng dù SQL ghi `LIMIT 10`. Điều này kéo trần recall xuống dưới ~0,49.
  - IVFFlat với `lists = 265, probes = 1` (dòng 21): fill = 0,9996. ~70.000 dòng chia vào 265 cụm tạo vài cụm rìa chứa ít hơn 10 vector; truy vấn rơi vào cụm đó chỉ mở đúng 1 cụm nên không gom đủ 10 hàng xóm.
  - Trả ít dòng hơn `LIMIT` là hợp lệ về SQL, nên chất lượng giảm âm thầm. Metric production: `fill_rate = returned_rows / k`, cảnh báo khi `rate(returned_rows < k)` vượt ngưỡng hoặc p01 số hàng trả về < k, và cảnh báo khẩn khi `returned_rows == 0`.

- **B3b.** So với exact (recall 1,0; catch@1% 0,8915):
  - (i) `ef_search` nhỏ nhất (5), m=16: recall@10 giảm gần một nửa (0,9776 → 0,4909 ở build 1; 0,9455 → 0,4732 ở build 2, tức −51 điểm % so với exact ở build 1). Catch@1% không đổi so với `ef_search = 10` (0,8873 → 0,8873; 0,8551 → 0,8551), chỉ thấp hơn exact 0,4 điểm % ở build 1. Cơ chế: điểm gian lận là trung bình nhãn có trọng số w_j = 1/(d_j + 0,001). Trên đồ thị liên thông tốt, 5 ứng viên giữ lại chính là top-5 gần nhất, có trọng số áp đảo; hàng xóm thứ 6..10 ở xa nên gần như không đổi thứ hạng ở ngưỡng FPR 1%.
  - (ii) m=4: recall giảm 12,5–25,5 điểm % (0,8755 → 0,7446 tùy build), và catch@1% ở `ef_search = 5` giảm 2,3 điểm % (0,8685, build 1) và 5,4 điểm % (0,8374, build 2). Giả thuyết cơ chế: đồ thị bậc thấp dễ kẹt ở cực tiểu địa phương khi định tuyến, làm lạc mất cả hàng xóm gian lận gần nhất ở một số ca, điểm rơi về 0 và mất catch thật. Đây là giải thích hợp lý nhưng chưa được kiểm chứng trực tiếp; muốn chắc cần đếm số ca gian lận mất hàng xóm #1.
  - Phương sai giữa các lần build rất lớn: cùng m=16, efc=64 mà catch@1% lệch 2–3,2 điểm % chỉ do gán tầng nút ngẫu nhiên; ở m=4, recall lệch hơn 10 điểm %. Nên so sánh cấu hình bằng ≥ 2–3 lần build (báo cả hai lần và trung bình).
  - Hệ quả cho SLO: catch@FPR là mục tiêu nghiệp vụ nhưng nhãn gian lận có độ trễ nhiều ngày, nên dùng làm cổng offline/shadow trước khi đổi index. Recall@k (lấy mẫu đối chiếu exact) cùng `fill_rate` là SLO hạ tầng thời gian thực.

- **B3c.** Ở ~70K dòng, exact (17,364 ms) vẫn dưới 25 ms, nhưng ANN (hnsw hoặc ivfflat probes=4) đưa p99 xuống ~1,6–2,2 ms (nhanh hơn ~8–11×) mà catch@1% vẫn ≈ 0,891, mở đường cho thông lượng hàng nghìn QPS. Ở 100 triệu dòng, exact scan tăng tuyến tính O(N): 17,364 ms × (10⁸ / 7×10⁴ ≈ 1.430) ≈ 25 s/truy vấn. Số bước duyệt đồ thị HNSW tăng theo O(log N): quy mô tăng ~1.430 lần nhưng ln N chỉ tăng ~1,65 lần (11,2 → 18,4), với điều kiện đủ RAM hoặc có nén/phân mảnh. Vì vậy ANN là bắt buộc ở quy mô ngân hàng.

- **B3d.** Trong PaySim, tần suất gian lận tăng vọt ở các tuần cuối. Nếu bộ nhớ vector không được chèn mẫu mới kịp thời, các chiến dịch gian lận mới (dồn nhiều giao dịch liên tiếp trong thời gian ngắn) không có hàng xóm gian lận gần trong index và catch tụt mạnh. Đây là cơ sở nghiệp vụ của cam kết độ tươi `insert_lag_p99_s ≤ 2 s` ở Phần D: ca đầu tiên của một đợt tấn công được xác nhận phải nằm trong index trong vòng 2 giây để chặn các giao dịch kế tiếp của cùng đợt.

## Phần C: lọc theo chi nhánh và RLS

Bảng Phần C (`results/branch.csv`, k = 10, `ef` = 40, 180.000 dòng; `foreign_rows` = 0 ở cả 21 dòng):

| chi nhánh (tỉ lệ) | chế độ | fill | recall | p99 (ms) | `foreign_rows` | `plan` |
|---|---|---:|---:|---:|---:|---|
| 1 (9,78%) | post-filter | 0,391 | 0,3807 | 1,666 | 0 | HNSW index scan |
| 1 | iterative-strict | 1,000 | 0,9457 | 4,153 | 0 | HNSW index scan |
| 1 | iterative-relaxed | 1,000 | 0,9490 | 2,174 | 0 | HNSW index scan |
| 1 | exact-btree | 1,000 | 1,0000 | 15,481 | 0 | btree bitmap + sort |
| 1 | rls | 0,391 | 0,3807 | 4,948 | 0 | HNSW index scan |
| 1 | rls-iterative | 1,000 | 0,9457 | 5,670 | 0 | HNSW index scan |
| 1 | qdrant | 1,000 | 1,0000 | 6,654 | 0 | filtered HNSW (17.605 điểm khớp) |
| 18 (1,04%) | post-filter | 0,047 | 0,0463 | 1,627 | 0 | HNSW index scan |
| 18 | iterative-strict | 1,000 | 0,9260 | 10,494 | 0 | HNSW index scan |
| 18 | iterative-relaxed | 1,000 | 0,9560 | 8,699 | 0 | HNSW index scan |
| 18 | exact-btree | 1,000 | 1,0000 | 12,397 | 0 | btree bitmap + sort |
| 18 | rls | 0,047 | 0,0463 | 7,395 | 0 | HNSW index scan |
| 18 | rls-iterative | 1,000 | 0,9260 | 21,918 | 0 | HNSW index scan |
| 18 | qdrant | 1,000 | 1,0000 | 3,419 | 0 | payload-index scan exact (1.864 điểm khớp) |
| 95 (0,20%) | post-filter | 1,000 | 1,0000 | 1,406 | 0 | btree bitmap + sort |
| 95 | iterative-strict | 1,000 | 1,0000 | 2,205 | 0 | btree bitmap + sort |
| 95 | iterative-relaxed | 1,000 | 1,0000 | 1,850 | 0 | btree bitmap + sort |
| 95 | exact-btree | 1,000 | 1,0000 | 1,601 | 0 | btree bitmap + sort |
| 95 | rls | 1,000 | 1,0000 | 3,599 | 0 | btree bitmap + sort |
| 95 | rls-iterative | 1,000 | 1,0000 | 7,557 | 0 | btree bitmap + sort |
| 95 | qdrant | 1,000 | 1,0000 | 3,072 | 0 | payload-index scan exact (358 điểm khớp) |

- **C1.** Fill kỳ vọng = min(1, `ef_search` × tỉ lệ / k), với `ef_search` = 40, k = 10.
  - Chi nhánh 1: 40 × 0,0978 / 10 = 0,391; đo được 0,391 ở cả post-filter và rls (khớp).
  - Chi nhánh 18: 40 × 0,0104 / 10 = 0,042; đo được 0,047, tức trung bình 0,47 dòng/truy vấn. Vì trung bình chỉ 0,47 dòng nên ít nhất ~53% truy vấn trả về 0 hàng xóm.
  - Chi nhánh 95: kỳ vọng 40 × 0,002 / 10 = 0,008, nhưng đo được 1,000 vì planner bỏ HNSW, chuyển sang btree bitmap + sort (xem cột `plan`).
  - Kiểm thử "0 dòng lạ" chỉ chứng minh không rò dữ liệu, không chứng minh dùng được. Ở chi nhánh 18, chế độ rls có `foreign_rows` = 0 nhưng recall chỉ 0,0463, tức mất 95,4% kết quả. Cần kiểm thử `fill` và `recall` theo từng chi nhánh song song với kiểm thử rò rỉ.
- **C2.**
  - Chi nhánh nhỏ nhất (358 dòng): planner chọn btree bitmap + sort cho mọi chế độ Postgres, tính L2 chính xác trên 358 dòng nên recall = 1,0, p99 = 1,4–2,2 ms (3,599 ms với rls, 7,557 ms với rls-iterative).
  - Chi nhánh 10%: exact-btree phải quét và sắp xếp 17.605 vector, p50 = 9,199 ms, p99 = 15,481 ms, gấp ~7× iterative-relaxed (p99 2,174 ms; p50 1,212 ms).
  - Chi nhánh 1% (1.864 dòng): exact-btree có recall 1,0 và p50 thấp hơn (2,689 so với 3,965–4,111 ms). Về p99 (12,397 ms), nó tốt hơn rls-iterative (21,918 ms) nhưng kém iterative-strict (10,494 ms) và relaxed (8,699 ms). Cần lưu ý exact-btree được đo không có RLS, nên so công bằng với đường RLS là rls-iterative.
  - Luật đề xuất: chi nhánh dưới ~2.000–2.500 dòng dùng B-tree exact (recall 1,0, chi phí tỉ lệ số dòng), lớn hơn dùng HNSW iterative scan (relaxed). Đây là lựa chọn thiết kế từ 3 điểm đo (358 / 1.864 / 17.605) và mỗi điểm chỉ một lượt đo, nên cần đo thêm chi nhánh cỡ vài nghìn dòng để chốt ngưỡng.
  - Bật RLS cộng thêm ~2,2–3,2 ms vào p50 ở cả ba chi nhánh (0,923 → 3,209; 0,891 → 4,103; 0,886 → 3,064). Nguyên nhân chính là cách đo: trong `vlab/txstore.py`, mỗi truy vấn RLS chạy trong một transaction gồm 5 lệnh tách rời (`BEGIN`, `SET LOCAL ROLE`, `set_config`, `SELECT`, `COMMIT`), tức thêm 4 vòng mạng TCP qua Docker WSL2 so với 1 lệnh `SELECT` của `post-filter`. Chia ra khoảng 0,55–0,8 ms mỗi vòng. Phần chênh này là chi phí vận chuyển của wrapper, không phải chi phí đánh giá policy RLS. Trong production có thể giảm bằng cách gửi các lệnh trong một lần gọi (pipeline hoặc một hàm) hoặc đặt ngữ cảnh ngay khi cấp connection.
- **C3.**
  - Relaxed nhanh hơn và recall không thấp hơn strict: chi nhánh 1 p99 4,153 → 2,174 ms, recall 0,9457 → 0,9490; chi nhánh 18 p99 10,494 → 8,699 ms, recall 0,9260 → 0,9560. Lý do: relaxed không ép thứ tự khoảng cách nghiêm ngặt khi mở rộng biên duyệt đồ thị. Mỗi điểm chỉ một lượt đo, và ở B2 p99 có thể nhảy gấp đôi giữa các lần lặp, nên chênh lệch p99 nhỏ (chi nhánh 18) chưa đủ kết luận; chênh recall ở chi nhánh 18 (3 điểm %) đáng tin hơn.
  - Cái giá: tuple trả ra có thể lệch nhẹ thứ tự khoảng cách, nên SQL phải bọc `WITH c AS MATERIALIZED (... LIMIT k) SELECT ... ORDER BY d + 0`. Phần `+ 0` ngăn planner PG 17+ bỏ qua bước sort ngoài; nếu quên, top-k có thể sai thứ tự gần nhất.
- **C4.** Kết quả `leak` (`results/leak-20261207-171609.json`). Ngữ cảnh là chi nhánh 18 (1.864 dòng hợp lệ, 178.136 dòng của chi nhánh khác). Trường `pass: true` nghĩa là kết quả khớp kỳ vọng của phép thử, không phải "an toàn": 4 phép thử có `expected_foreign` = 1 cố ý chứng minh một đường rò, và cả 4 đều rò.

| phép thử | số dòng thấy | dòng chi nhánh khác | ý nghĩa |
|---|---:|---:|---|
| analyst + `SET LOCAL` branch | 1.864 | 0 | đường an toàn |
| analyst, quên đặt branch | 0 | 0 | fail-closed: không có ngữ cảnh thì 0 dòng |
| pool: request trước `SET` (session), request sau quên | 17.605 | 17.605 | **rò**: ngữ cảnh chi nhánh 1 của request trước còn trên connection |
| view của superuser (`security_invoker=false`) | 180.000 | 178.136 | **rò**: view chạy bằng quyền owner, bỏ qua RLS |
| view `security_invoker=true` | 1.864 | 0 | đã sửa: view chạy bằng quyền người gọi |
| hàm `SECURITY DEFINER` (top-k) | 10 | 8 | **rò**: hàm chạy bằng quyền owner, top-k toàn ngân hàng |
| hàm `SECURITY INVOKER` (top-k) | 2 | 0 | đã sửa (mặc định INVOKER), nhưng chỉ thấy 2 < 10 dòng |
| role `BYPASSRLS` (`etl_job`) | 180.000 | 178.136 | **rò** theo đúng thiết kế cho ETL; phải nằm trong danh sách audit |

  Phép thử hàm `SECURITY INVOKER` trả 2 < 10 dòng cho thấy an toàn chưa đồng nghĩa dùng được: top-k bị RLS lọc sau khi lấy ứng viên, giống hiện tượng fill thấp ở C1.

  Cách sửa và kiểm thử CI cho bốn đường lách:
  - **Session `SET` trên connection pool:** dùng `SET LOCAL` hoặc `set_config('app.branch_id', x, true)` trong transaction, và `DISCARD ALL` ở pooler; policy trả 0 dòng khi biến chưa đặt (phép thử 1–2). CI: mượn lại một connection vừa dùng cho chi nhánh khác rồi kiểm tra không thấy dòng chi nhánh cũ.
  - **View thường (`security_invoker=false`):** đặt `WITH (security_invoker = true)` cho mọi view (phép thử 5). CI: truy vấn `pg_class.reloptions` của các view, fail nếu thiếu tuỳ chọn này.
  - **Hàm `SECURITY DEFINER`:** mặc định `SECURITY INVOKER` (phép thử 7). CI: `SELECT proname FROM pg_proc WHERE prosecdef` phải rỗng hoặc nằm trong danh sách trắng.
  - **Role `BYPASSRLS` / superuser:** app dùng role `NOSUPERUSER NOBYPASSRLS`, khoá chặt `etl_job` và ghi vào danh sách audit. CI: `pg_roles.rolsuper` / `rolbypassrls` chỉ cho phép danh sách trắng. Nên bật thêm `FORCE ROW LEVEL SECURITY` để chủ bảng không bỏ qua RLS và kiểm tra `pg_class.relforcerowsecurity`; hai biện pháp này không có phép thử trong file `leak`.
- **C5.** Qdrant có `full_scan_threshold` ≈ 2.560 vector. Chi nhánh 18 (1.864 điểm) và 95 (358 điểm) dưới ngưỡng nên chạy payload-index scan exact (p99 = 3,419 và 3,072 ms); chỉ chi nhánh 1 (17.605 điểm) chạy filtered HNSW (p99 = 6,654 ms). Cả ba đều fill = 1,000 và recall = 1,0000.
  - Cơ chế bắt buộc filter: không cho client chạm trực tiếp Qdrant; mọi truy vấn đi qua Search Service/Gateway, lấy `branch_id` từ chứng chỉ/JWT nội bộ rồi tự đóng khung `Filter(must=[branch_id])`. Phòng thủ chiều sâu: cấp Qdrant JWT gắn ràng buộc payload theo `branch_id`.
  - Cái giá: Gateway là điểm nghẽn và thêm một chặng mạng; ràng buộc nằm ở tầng ứng dụng nên một lỗi code là rò dữ liệu (khác RLS ép trong DB); JWT theo chi nhánh cần cấp phát và xoay token. Chia collection/shard theo chi nhánh cách ly mạnh nhất nhưng tốn bộ nhớ và vận hành khi có nhiều chi nhánh. CI: gửi truy vấn không kèm filter qua Gateway và kiểm tra 0 điểm của chi nhánh khác; kiểm tra Qdrant không truy cập được từ ngoài Gateway.

## Phần D: cuộc đua giờ cao điểm

Dòng leaderboard tốt nhất (`results/leaderboard.csv`): `T110 | pg-hnsw | --opt m=8,ef_construction=40 | --set ef_search=65 | qps=1894,3 | p99=22,69 ms | recall=0,9154 | ghosts=0 | slo_met=True | score=1894,3`. File tương ứng: `results/race-T110-pg-hnsw-20261207-225525.json`.

`insert_lag_p99_s`: 0,176 s · `erasure_lag_p99_s`: 0,169 s · `write_ratio`: 0,996

Năm câu giải thích, mỗi câu dẫn số đo Phần A–C:
1. Ở Phần A3, `pg-hnsw` mặc định đã dùng 3,94/4,0 lõi (~98,5%) ở `conc = 16` với p99 = 17,82 ms chỉ với tải đọc, nên không còn CPU dư cho 50 dòng/s ghi và 4 khách/s xoá; cấu hình mặc định chỉ chịu nổi nếu mỗi lần ghi rẻ.
2. Với `--opt` mặc định, các lần chạy `churn` cho `pg-hnsw` và `pg-halfvec` (`m=16,ef_construction=64`) có `insert_lag_p99_s` = 10,7–21,6 s, tức dữ liệu mới mất hàng chục giây mới tìm thấy được. `qd-int8` có p99 vọt lên 119 ms ở giây 40 (có thể do segment optimizer chạy nền), còn `pg-vchordrq` (`probes=12`) có `insert_lag` = 0,108 s nhưng p99 = 32,23 ms, vượt trần 25 ms. Mỗi ứng viên hỏng ở một chỗ khác nhau.
3. Giảm `m` từ 16 xuống 8 và `ef_construction` từ 64 xuống 40 kéo `insert_lag_p99_s` từ 21,616 s xuống 0,176 s (`write_ratio` = 0,996), vì mỗi `INSERT` phải nối ít cạnh hơn và tính ít khoảng cách hơn. Chiều hướng này khớp số đo build: ở B1, build 95.000 × 768 chiều mất 58,5 s với cấu hình mặc định và 25,7 s với `m=8,ef_construction=40`; ở `fraud.csv`, m=16,efc=64 mất 8,31–9,1 s còn m=4,efc=16 chỉ 1,12–4,24 s.
4. Đồ thị thưa hơn làm recall giảm (ở `m=8`, `ef_search` = 25–45 chỉ đạt 0,8249–0,8877), nên `ef_search` được nâng lên 65 để đạt recall = 0,9154 với p99 = 22,69 ms, dưới trần 25 ms khoảng 9,2%. Biên độ recall chỉ +1,54 điểm % so với ngưỡng 0,90, mỏng hơn mức dao động giữa hai lần build đồ thị đo ở B3 (recall 0,9776 so với 0,9455 ở m=16, lệch 3,2 điểm %), nên kết quả này gắn với đúng đồ thị đã dựng trong lượt đua.
5. Chọn `pg-hnsw` giữ mọi thứ trong một hệ thống: cô lập chi nhánh bằng RLS + `SET LOCAL` cho `foreign_rows` = 0 ở Phần C (Qdrant ở C5 phải tự ép filter ở Gateway), và xoá theo khách cho `ghosts` = 0 với `erasure_lag_p99_s` = 0,169 s.

## Phần E: memo kiến trúc cho hội đồng rủi ro (tối đa 1 trang)

Lựa chọn: **pgvector trong Postgres sẵn có** (`pg-hnsw`, `--opt m=8,ef_construction=40`, `--set ef_search=65`). Không dùng Qdrant tách riêng, vì nó là hệ thống thứ hai phải tự đạt cấp độ an toàn, tự có backup, log và phân quyền.

1. **Số đo.** Race (`results/race-T110-pg-hnsw-20261207-225525.json`; 60 s, 16 client, +50 hồ sơ/s, xoá 4 khách/s): QPS 1894,3; p99 22,69 ms (≤ 25); recall 0,9154; `insert_lag_p99_s` 0,176 s; `write_ratio` 0,996; `ghosts` = 0; `slo_met` = True. Cấu hình mặc định `m=16,ef_construction=64` bị loại vì `insert_lag_p99_s` = 10,7–21,6 s. Catch@1% **chưa đo ở cấu hình chọn**. Mốc tham chiếu: exact 0,8915; m=16 ở `ef_search`=100: 0,8917 (build 1) và 0,8732 (build 2); m=4: 0,8531–0,8849. Fill chi nhánh 1% (18, `ef`=40, index m=16): 0,047 khi không bật iterative scan; 1,000 khi có (relaxed: recall 0,956, p99 8,699 ms; dưới RLS: recall 0,926, p99 21,918 ms).
2. **Cô lập chi nhánh.** RLS với `SET LOCAL`/`set_config(..., true)` trong transaction, policy fail-closed (không đặt chi nhánh thì thấy 0 dòng), bật `hnsw.iterative_scan`. `foreign_rows` = 0 ở cả 21 dòng `branch.csv`. Bốn đường rò đã kiểm thử, đều rò đúng như dự đoán trước khi sửa: session `SET` trên pool (17.605 dòng chi nhánh khác), view `security_invoker=false` (178.136), hàm `SECURITY DEFINER` (8/10 dòng), role `BYPASSRLS` (178.136). Cách sửa: `SET LOCAL` + `DISCARD ALL`, `security_invoker=true`, hàm mặc định INVOKER, app dùng role NOBYPASSRLS. CI kiểm `pg_class.reloptions`, `pg_proc.prosecdef`, `pg_roles`. Rủi ro còn lại: `etl_job` vẫn bypass theo thiết kế (phải nằm trong danh sách audit); `FORCE ROW LEVEL SECURITY` chưa có phép thử; mới thử ở một ngữ cảnh (chi nhánh 18).
3. **Dữ liệu nhạy cảm và quyền xoá.** Thông tin thẻ và lịch sử giao dịch là dữ liệu nhạy cảm (NĐ 356/2025, Điều 4 khoản 1 điểm k; khoản 2 yêu cầu phân quyền hạn chế). Chủ thể có quyền yêu cầu xoá (Luật 91/2025, Điều 4 khoản 1 điểm d; Điều 14 khoản 1). Thời hạn: phản hồi 2 ngày làm việc, thực hiện trong 20 ngày (NĐ 356, Điều 5 khoản 4). Xoá theo `customer_id`: `erasure_lag_p99_s` = 0,169 s, `ghosts` = 0, rất xa thời hạn, nhưng đây là thời gian ẩn khỏi truy vấn. Điều 14 khoản 3 đòi xoá an toàn, chặn khôi phục trái phép: `DELETE` chỉ tạo dead tuple. Trong lượt race, `dead_rows` tăng từ 0 lên 656 (bằng `rows_erased` = 656 của 239 khách); trong `churn-pg-hnsw-20261207-213004.json`, sau `VACUUM` (28,01 s) `dead_rows` từ 645 về 0. Dữ liệu còn trong bản sao lưu đến khi bản sao hết hạn lưu. Giữ lại hồ sơ: Điều 14 khoản 2 loại trừ các trường hợp ở Điều 19, gồm phòng, chống vi phạm pháp luật (Điều 19 khoản 1 điểm b); thời hạn lưu hồ sơ giao dịch do luật chuyên ngành quy định, lab không đọc, pháp chế phải xác nhận. Đề xuất: xoá vector khỏi index tra cứu, phần hồ sơ bắt buộc giữ nằm ở hệ thống ghi nhận gốc với quyền tách riêng, và thông báo chủ thể lý do không xoá (Điều 14 khoản 5). Embedding gắn `customer_id` nên coi là dữ liệu cá nhân (Điều 12 khoản 1; Điều 2 khoản 1 chỉ miễn khi đã khử nhận dạng). Vector chỉ nằm trong Postgres production.
4. **Vận hành theo TT 09/2020** (chưa kiểm văn bản sửa đổi sau 2020). Cấp độ: luồng phê duyệt thẻ chạy 24/7, không chấp nhận ngừng ngoài kế hoạch, nên tối thiểu cấp 3 (Điều 5 khoản 4 điểm c); cấp 4 nếu có từ 10 triệu khách (khoản 5 điểm b); thành phần tra cứu lấy cấp cao nhất (khoản 7). Loại thông tin: giao dịch là "thông tin cá nhân" (Điều 4 khoản 3); tôi xếp vector vào loại này, mã hoá khi lưu và khi sao lưu (Điều 8 khoản 3), có phương án chống thất thoát (Điều 8 khoản 4). Sao lưu (Điều 22): tự động trong 24 giờ, đưa ra nơi khác chậm nhất ngày làm việc kế tiếp, thử khôi phục mỗi năm. Log (Điều 26): 3 tháng trực tuyến tập trung và 1 năm sao lưu, có log hiệu năng, quản trị viên không sửa log của mình. Tài khoản (Điều 28, 30): `etl_job` là tài khoản dịch vụ gán một người chịu trách nhiệm, quản trị qua máy trung gian, phân quyền tối thiểu. Thay đổi (Điều 37, 41, 42): tài liệu thiết kế, báo cáo kiểm thử và kiểm tra an toàn trước khi lên production. Thêm Qdrant nghĩa là làm lại toàn bộ danh sách này cho hệ thống thứ hai, kèm dự phòng thay thế trong 4 giờ (Điều 49–52); pgvector dùng lại backup, audit và RLS sẵn có.
5. **Rollback.** Giữ index cũ song song đến khi hết kỳ quan sát và chỉ chuyển truy vấn sang index mới bằng một thay đổi cấu hình, đúng yêu cầu phải có phương án khôi phục khi thay đổi thất bại (Điều 41). Nếu phải dựng lại index, thời gian đo được là 58,5 s ở 95.000 dòng × 768 chiều (B1; cấu hình chọn `m=8,ef_construction=40` mất 25,7 s). Chưa đo ở quy mô thật.
6. **Giới hạn của bằng chứng.** Một máy (Windows/WSL2, Postgres ghim 4 lõi); 70.000 dòng PaySim tổng hợp cho Phần A và B3, 95.000 vector Cohere 100K cho B1 và race, 180.000 dòng cho Phần C; một lượt race, tải closed-loop. Cohere 100K là vector văn bản Wikipedia, chỉ làm proxy độ khó ANN, và 95.000 vector nằm gọn trong RAM, khác quy mô và dữ liệu thật. Recall dao động theo từng lần build (3,2 điểm % ở m=16, hơn 10 điểm % ở m=4), nên đệm +1,54 điểm % trên 0,90 là mỏng; p99 chỉ cách trần ~9,2%. Catch@1% chưa đo ở cấu hình chọn. Số liệu 100 triệu dòng là ngoại suy tuyến tính, chưa đo. Ghi chú pháp lý chỉ là tóm tắt, không phải tư vấn; cần pháp chế xác nhận.

## Ghi chú dùng AI

Công cụ: Antigravity để tổng hợp thông tin, hướng dẫn những chỗ còn vướng mắc.