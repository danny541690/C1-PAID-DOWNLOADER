# Investment V1.1 • 2026-12-31

新入口與接續規則見 [CONTINUATION.md](CONTINUATION.md)。以下 Test 1 舊說明僅供原兩日切片工具參考。

# JARVIS 0.99 • Investment V1 測試 1

這是可放在既有 C1-PAID-DOWNLOADER 工作樹之外測試的 Python 模組。正式入口仍是既有 Hub。沒有新的排程、雲端寫入、交易或生產切換。不要把 Drive 私有輸入清單及任何輸出加入公開 Git。測試使用 Python 3.12，支援 3.11 以上。僅其他 33 項的活頁簿抽核需要 openpyxl。

## 最快重現

解壓後在含 run.py 的目錄執行。內建合成測試不需要憑證。若環境未安裝 openpyxl，先依 requirements.txt 準備相依套件。

    python -B run.py selftest

以兩日真實切片重現需從私人共用區取得 Test1_inputs.private.json。將清單放在本程式目錄的上一層。既有專案有 Drive 執行環境時，讓原本的 bronze_auto 可被 Python 匯入，並執行以下指令。它讀取共用入口、以清單 ID 查回六份未快取原件、核對 SHA-256，再做兩日測試、獨立讀回、重送去重及雙向抽查。它只使用原有的既有 Drive 讀取器。這條遠端路徑未以正式 runner 實測，權限或版本不同時停止，不嘗試取得憑證。

    python -B reproduce.py --from-existing-hub

也可直接在本地使用對應的六份固定私有原件，名稱按清單的 name，放入程式上一層的 private_cache 資料夾。預設本地執行如下。

    python -B reproduce.py

可自訂 --manifest、--folder、--state 及 --workers。--state 必須是獨立的本機磁碟資料夾。禁止將 SQLite 放進同步磁碟或由多台電腦共用。本程式不覆寫任何原件。若原件修訂，另建輸入清單並重訂該日的預期值，保留原始版本。

## 分步操作

    python -B run.py scan --bronze ../01_Bronze --output ../inventory.jsonl --workers 2
    python -B run.py bootstrap --manifest ../Test1_inputs.private.json --folder ../private_cache --state ../private_state --workers 1
    python -B run.py maintain --manifest ../Test1_inputs.private.json --folder ../private_cache --state ../private_state
    python -B run.py repair --day 20261215 --manifest ../Test1_inputs.private.json --folder ../private_cache --state ../private_state
    python -B run.py request TPEx prices 20261222 CHECK_NATIVE_VOLUME ../request.json
    python -B run.py impact ../calendar.json 20261215 20 --kind rank
    python -B run.py trace ../private_state/CANDIDATE_DIR 1101

scan 對本機現有快照做逐檔雜湊與空檔檢查，跳過根層的管理目錄。要見到尾端 scan_end 才能接收清冊。清冊不提供金融驗收。不可拿含雲端佔位檔的磁碟當作低成本目錄掃描，雜湊需要讀取內容。程式不主動觸發正式 Hub 下載。

三模式共用相同的日切片執行器。以私有清單指定 1 至 8 日，每日含 XQ DATA、RUN、上市收盤與上櫃收盤。正式歷史排程須另建立完整來源範圍及版本清單。單機每次一個控制者，工作數 1 至 4。預設同組資料單線處理。相同 XQ 配對在同批只解析一次，輸入雜湊仍逐件核對。無異動時驗證本機雜湊和既有收據。單筆修訂會重建受影響的日分區，尚無全庫欄位級改寫。請勿把程序成功視為全日金融驗收。來源不完整或錯誤回傳 2。即使回傳 0，研究狀態仍是 HOLD。

request 只產生帶日期的本地補件申請，sent 為 false。正式下載由 QA007 審查既有收據、實際缺口與來源額度後處理。impact 接受升序、唯一的實際交易日字串 JSON 陣列，日期格式 YYYYMMDD。rolling 為固定窗、rank 需同日全體重排，recursive 續算至最後已知日期。此功能只回傳規劃範圍。trace 的 CANDIDATE_DIR 取自 latest.json 的 candidate 值，可傳股票代碼、完整資料列 ID 或 sha256: 開頭的原件雜湊。若該股缺少 Gold，請使用上一層 ID。

## 程式索引

| 檔案 | 用途與限制 |
|---|---|
| reproduce.py | 一次進行合成測試、兩日重現、重送與雙向血緣抽驗 |
| run.py | 本地指令入口、目錄列冊、讀取固定輸入、補件申請、影響範圍 |
| jarvis/hub.py | 凍結輸入、單機寫入鎖、並行調度、收據續跑、SQLite 同源帳本與讀取視圖 |
| jarvis/finance.py | R12 DATA 和 RUN 整組對帳，兩市場行情解析及日切片候選計算 |
| jarvis/verify.py | 輸出獨立讀回、列 ID、日期、唯一鍵、跨層連結、公式、收據檢查 |
| jarvis/profiles.py | 另六份檔案格式特徵檢查。使用 python -B -m jarvis.profiles --folder 目錄，名稱見 SAMPLES |
| jarvis/plan.py | 下載判斷、視窗影響、PIT 時點、99% 規則純函式。供 Hub 接入，非完整市場排程 |
| tests | 合成測試，刻意包含不正常資料、故障恢復與版本更動 |
| benchmark.py | 對私有固定輸入重複三輪，比較逐日與合批的時間及輸出一致性。只計本機耗時 |

## 交接與已知邊界

每個候選資料夾含 intent.json、raw.jsonl、silver.jsonl、gold.jsonl、issues.jsonl 與 receipt.json。正式資料禁入。RAW 是所選來源與欄位的切片。Gold 只示範主力淨買張及占成交股數比率，每張 1,000 股是假設，非全商品規則。輸出覆蓋率未知，沒有有效期主檔與發布時間證據，不能用於正式回測。

本地 ledger.sqlite 生成 master、lane、acceptance 與 errors 四份 JSON 視圖。errors 只列執行問題，欄位缺值另見候選 issues。測試自同一任務鍵與輸入修訂累計未成功的嘗試，超過三次暫緩。正式擴充須接入既有恢復代次、跨機租約、版本核對、帳務提交與共享狀態，不能重開本機帳規避。檔案讀取異常須由 Hub 判別是否退避。未實作自動排程、完整八源下載、正式四層發布、全 740 公式或自動交易。

### InvestmentV1 隔離接入
在既有 worker 根目錄以 PYTHONPATH=vendor_daily 使用 python -m bronze_auto test1。
三模式為 bootstrap、maintain、repair。以 --state 指向同一本地私有帳。
--manifest 和 --folder 給兩市場凍結日切片。repair 需 --day。
--index、--sha256、--root 給已獨立讀回的清冊與固定根，並可指定
--previous、--previous-sha 以比較先前分區。--cache 只解讀本地按雜湊保存的原件。
不啟動生產工作，沒有憑證也能使用本機功能。未證資料留待辦。
R5.2 原生鍵檢查、雙向血緣、日期與單位限制分開保存。
本分支的 Hub 僅可對已凍結的單筆異常作一次讀回，不執行全量重掃或正式寫入。
