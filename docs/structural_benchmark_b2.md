# B2 - Structural segmentation benchmark

Run against a frozen B1 dataset (never operational artifacts):

```powershell
.\.venv\Scripts\python.exe src\scripts\benchmark_segmentation.py --dataset benchmarks/structure-b1-v1 --out benchmarks/structure-b2-v1 --resume
```

Remove `--resume` for a new output directory; `--json` emits the full report on stdout. Logs use shared INFO progress/heartbeat. Predictions are sealed per image/method and re-used only for exact raster identity and segmentation implementation digest + OpenCV version. The report independently joins the newest verified B1 reference, so additional labels need no re-segmentation. Overlays (blue prediction, green reference) are produced only for verified geometry samples; they are sensitive local artifacts and must not enter Git. The process does not call OCR, parser, Drive or online models.

S1 = morphology and connected ruled regions; S2 = component-filtered ink row projections and persistent column whitespace; S3 = ruled region first, fallback projection plus snapping to available line cues. S4 Table Transformer, S5 SLANet, S6 SLANeXt not run: local dependencies absent at experiment time. RSS delta is before/after segmentation, not peak memory. Timing excludes decoding/reporting and cached results retain measured timing. Partial verified labels support *only* recall; candidate/unannotated labels provide no accuracy score. One-to-one matching uses IoU >= 0.5 by default, configurable via `--iou`. Empty reference categories have undefined recall. Precision/F1 require complete verified coverage.

Initial real run (40 frozen raster pages, 120 successful predictions), 5 partial verified pages: S1 region 1/5, row 0/10; S2 region 4/5, row 8/10; S3 region 3/5, row 4/10. Each recovered 0/10 labeled columns and 0/20 labeled cells. No fully verified geometry page, so no complete precision or F1. S2 is the strongest candidate for region/row cropping; S3 is secondary. Both need stricter table region isolation and explicit column boundaries before cell OCR. The 5 labels are a seed, not a held-out representative accuracy estimate. Real mixed tables/headers/footer regions make global projection boundaries uncertain. B3 should compare baseline full-page OCR with region/row crops, preserving fallback and original page coordinates, rather than automatically accepting proposed cells. Freeze and annotate complete holdout pages before promoting either strategy.
