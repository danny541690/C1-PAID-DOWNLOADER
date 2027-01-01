# Investment V2.0｜C1 單一主控

以 C1 既有程式為基底。沿用 QA007 任務鍵、來源規格、有限重試、私有 Drive 寫入與 Test 1 轉換。保留測試二停機交接。只接受指定分支的 GitHub Actions 主控。程式碼推送只跑離線測試。舊的 VERIFY 和 SAMPLE 檔是歷次測試標記，沒有執行能力。

## 一次增量下載與驗收

```bash
gh workflow run jarvis-hub.yml --repo danny541690/C1-PAID-DOWNLOADER --ref codex/investment-v2 -f mode=catchup -f workers=4
```

既有帳號必須原本就能派發此工作流。不建立憑證、權限或新儲存庫。用 GitHub 手機版也可在同一工作流選取上述分支和模式。每一輪有時間和額度上限，餘額不足、待發布和缺契約會留帳。重送相同指令接續工作，保留次數。勿以工作流成功替代資料驗收。

| 模式 | 執行邊界 |
|---|---|
| pilot | 一次性驗證既有付費路由，回讀已存結果，不作週期性憑證測試 |
| sample | 只核對指定日的兩個市場及一個供應商交易日，允許保存原件修訂，禁止發布 |
| plan | 讀取交接與總帳，凍結候選工作，不向來源索取資料 |
| incremental | 缺口下載、舊檔重讀、對應分區轉換，無外部二次價格對帳 |
| catchup | 增量、重讀、官方對帳及定向更正。預設建議，保留候選，不建立正式發布 |
| repair | 同一套增量清冊，處理可恢復缺口與受影響分區，已合格的不重抓 |
| verify | 對已落地資料作獨立查核，未通過的留帳，不發布 |
| history | 按封存組序核對舊收據、續轉原件，不回寫歷史原件 |
| publish | 明確指定後，分別核對已凍結的行情與其他官方原件，僅將完整通過的範圍寫入私有發布清單 |
| full | 先增量及官方對帳，可提交完全通過的指定範圍，再用剩餘時間處理清冊。並非全庫通過 |
| enable 或 disable | 設定私有主控的自動開關。排程只在預設分支已部署該版時有效。只開啟增量和查核，不自動發布 |

## 讀取順序與帳本

1. `driveio.Context` 讀共用入口、規範、交接、舊狀態及已關閉的 QA007 快照。若交接版次前進，先重新對帳。舊版不自動喚醒。
2. `engine.planner` 分來源建立工作鍵。每天按台北日期、頻率與公布時點產生候選，掃描自舊契約結束日之後的缺口。週期快照按內容日期歸檔。FinMind 免費版只接有證明的官方缺口，付費版須逐資料集確認，共用額度。
3. `ledger.Book` 以不可覆寫的物件 ID 寫入意圖，後繼 checkpoint 鎖定於前一份保留的 ID。工作線只回候選。所有提交由同一主控執行。新工作每故障代次最多三次含初次。L0 沿用、L1 自動補正、L2 隔離、L3 暫停該來源、L4 保留不明提交。
4. `official`、`finmind` 驗證原生來源。`pipeline` 重播原文及驗算公式，`trace` 可由 RAW 行查 GOLD 或反查。`reference` 獨立解析兩市場日期、代碼、量價及單位。`correction` 對官網變更再次查證，舊版不動。保存的同批參考結果可重用，尚未實作長期輪巡所有已關帳歷史更正公告。
5. `publish` 及 `native_check` 分別處理證券行情與其他官方原件。每個範圍需完全通過。原件若只改編碼或頁尾而內容相同，後者仍會留待查核。全庫分母未知時維持 UNKNOWN。99% 僅能作已知歷史母體的暫停判斷，不授權發布或研究。
6. `hub.finish` 回寫私有結果。查詢 IV2-ledger 最新無斷鏈的 CLOSED 和其 report，對回 IV2-receipts，未結束則列出最後已提交進度。正式資料讀者只認 releases 內已讀回且提交的 manifest。保留歷史和新分區的區別，勿把未發行情當作交易日缺檔。

## 測試與限制

在儲存庫根目錄執行。私有封存驗證另以 J099_T2_ARCHIVES 指向含原先兩份 ZIP 的本機目錄，未提供時自動略過兩個私有測試。

```bash
export PYTHONPATH=vendor_daily:scripts/jarvis099_bronze_migration:test1
python3 -m pip install -r test1/requirements.txt
python3 -B -m unittest discover -s investment_v2 -t .
python3 -B -m unittest test1.test_native_contracts
```

預設四線，可調一至八線。單一帳戶同批最多一次新來源請求。原始盤後資料、投影候選與發布清單分開保存。供應商和人工檔不能直接當作官方資料。已綁定 GOLD 只有盤中報酬率、XQ 淨張數與集保級距占比三個公式，研究用途及 PIT 維持 HOLD。沒有自動交易。
