# Ước tính công việc (oudated)
* Làm ngày công, ngày làm trung bình **6h**
* OT optional, **1h** per day, **2h** với cuối tuần
* Nghỉ Giỗ Tổ 27/4, 30/4, 1/5
* Deadline *5/5*, tổng là *16 ngày công* tính từ 8/4
&rarr; Tổng thời gian tối thiểu là **92h**, **~130h** với OT

# Phases (outdated)
* **Phase 1:** Setup Git, PromptDoc, TaskBoard, AI, ArchDiagram; Generate Data
* **Phase 2:** Setup Postgres, Airflow for data ingestion (Staging?)
* **Phase 3:** Medallion Pipeline (Azure Databrick? Spark)
* **Phase 4:** Train model; Implement Azure AI Foundry for support ticket sentiment
* **Phase 5:** Visualization (PowerBI) 
* **Phase 6:** Documentation (Markdown); Presentation (Canva)

# Q&A (continuous updating)
1. Thuyết trình mình sẽ có bao nhiêu phút, cần tập trung vào những mục nội dung nào? // Demo, giải thích được platform mình xây dựng. Thời lượng là 30-45p
2. Theo SOW thì data license phải là DB-to-DataLake. Sao trong pipeline của em lại là insert thẳng từ .sql? // Có nhận ra, nhưng đã muộn. Đồng thời, giả lập một trường hợp có nhiều data sources từ phía clients --> phải convert .csv sang .sql, setup connection lên DB, viết script insert --> độ phức tạp cũng tương đương với việc dùng BULK INSERT để từ .csv trên Data Lake lên DB.
3. Tập trung vào high-level (về mindset, ý tưởng, giải pháp), sau đấy mới quan tâm đến chi tiết về technical
4. Ở Gold Layer, những gì cần phân tích sẽ dựa vào Business Overview

# Data Sources (outdated)
Tất cả gen từ Faker xuất ra .csv (riêng realtime usage events thì xuất ra JSON)
&rarr; nhập vào các nguồn sau:
1. Cố định &rarr; ở trên **ADLS2** _(Historical subscriptions & payments; License management)_
2. Cố định &rarr; nằm trên **Azure SQL** _(Product & plan catalog)_
3. Real-time &rarr; build API call để giả lập realtime &rarr; code một chương trình backend chạy 24/24 output (nội dung random, thời gian scheduled) _(Realtime usage events)_
&rarr; 1, 2, 3 đều về ADLS2