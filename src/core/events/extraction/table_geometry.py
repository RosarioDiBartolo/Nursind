"""Conservative table region estimates from printed punch-column headers.

These are inferred grid bands, not detected PDF cell borders. Keep their
provenance separate from native table extraction and source word boxes.
"""
def infer_punch_grid(headers, rows, width=None):
    if len(headers) != 1:
        return []
    header = headers[0]
    centers = header.get("centers") or []
    if len(centers) < 2 or not header.get("bbox"):
        return []
    daily = [row for row in rows if row.get("bbox") and row["bbox"][1] >= header["bbox"][3]]
    daily.sort(key=lambda row: row["bbox"][1])
    if len(daily) < 3 or any(a["bbox"][3] > b["bbox"][1] for a, b in zip(daily, daily[1:])):
        return []
    bounds = [centers[0] - (centers[1]-centers[0])/2]
    bounds.extend((a+b)/2 for a,b in zip(centers, centers[1:]))
    bounds.append(centers[-1] + (centers[-1]-centers[-2])/2)
    if bounds[0] < 0 or (width and bounds[-1] > width):
        return []
    cells = []
    for row in daily:
        _, top, _, bottom = row["bbox"]
        for i, (left,right) in enumerate(zip(bounds,bounds[1:])):
            cells.append(dict(kind="inferred_cell_band", line_id=row.get("line_id"),
                              direction=(header.get("directions") or ["U" if j%2 else "E" for j in range(len(centers))])[i], slot=i+1,
                              bbox=[left,top,right,bottom],
                              origin="inferred_from_printed_headers_and_word_rows"))
    return [dict(kind="inferred_punch_table", bbox=[bounds[0],header["bbox"][1],
                 bounds[-1],daily[-1]["bbox"][3]], cells=cells,
                 origin="inferred_from_printed_headers_and_word_rows")]
