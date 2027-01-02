# 測試 1 專案規則 v1

以 GOV1 及使用者當次指令為準。只讀取現在的 Bronze。專案入口與歷史 QA007 紀錄分開。
依序確認範圍、讀規則與規劃、執行、驗收、保存、知識交接。勿將私有 manifest、原件、輸出或授權資料放上公開 GitHub。
同日只取一組已凍結輸入。穩定任務鍵跨模式共用，換名不重算。上游有修訂須提交新的凍結清單。新故障每代含第一次最多三次，舊任務沿用原預算。內容問題先隔離。
所有輸出皆為指定樣本的候選，單機單寫者。正式提交、跨機鎖、網路重抓、策略發布均留在既有 Hub 的授權邊界。
本地 ledger.sqlite 只能放本機，不可多機同步使用。事件是唯一寫入依據，其他檔案為可再生視圖或不可變候選。保留原件、錯誤、未決事項與回復紀錄。

Isolated InvestmentV1 adapter (2026-12-31)
Use python -m bronze_auto test1 {bootstrap,maintain,repair} for private tests.
One Test1 event log, immutable inputs, never feed local state to production.
Probe entries never authorize conversion. Isolate missing identity, dates,
units or PIT. The branch Hub can only reconcile the pinned private incident.
No new cron or tick and no overwrite or alteration of QA007. New incidents
are limited to three attempts, including the first. Review prior evidence
before any new dispatch. Never treat a prior scan as content verification.

Investment V1.1 continuation
Apply GOV1. Only the existing main Hub may run "investment continue".
Verify the registered receipt, source root, workset and previous ledger before
issuing work. Existing observations are not approvals. Preserve all attempts,
including already exhausted incidents. A segment is an extension of the Test1
ledger under its own registered private evidence folder, not a QA007 checkpoint.
Reserve intent and candidate IDs before a write. Read back saved rows and
ancestry before cursor advancement. Do not place private IDs, data or exceptions
in public logs. No new permissions. No new cron. One segment stream for this
frozen scope; code/input drift needs explicit reconciliation. REVIEW is not PASS.

Investment V2.1 compatibility
Only a caller explicitly supplying market_rule=J099_MARKET_21 selects the eight
new report projections. Preserve earlier partition replay without the marker.
Keep native units, missing values and table/row provenance. Never infer a Gold
formula from a column name or merge price and return indices.
