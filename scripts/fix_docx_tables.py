#!/usr/bin/env python3
"""Give every table in the report an explicit, page-wide width.

Pandoc sizes docx tables from the Markdown source's dash counts, which can push
columns past the page margin so that most of a table disappears. This script
opens the generated .docx, and for every table sets a fixed layout, a width of
100% of the text column, and equal column widths. Run it between the Markdown ->
docx conversion and the PDF export:

    pandoc docs/report.md -o docs/report.docx --toc
    python scripts/fix_docx_tables.py docs/report.docx
    soffice --headless --convert-to pdf docs/report.docx --outdir docs
"""

from __future__ import annotations

import json
import sys
from pathlib import Path

from docx import Document
from docx.oxml import OxmlElement
from docx.oxml.ns import qn
from docx.shared import Emu


def set_full_width(table, text_width: Emu, weights: list[int] | None = None) -> None:
    tbl = table._tbl
    tbl_pr = tbl.tblPr

    for tag in ("w:tblW", "w:tblLayout"):
        for existing in tbl_pr.findall(qn(tag)):
            tbl_pr.remove(existing)

    width = OxmlElement("w:tblW")
    width.set(qn("w:w"), "5000")
    width.set(qn("w:type"), "pct")
    tbl_pr.append(width)

    layout = OxmlElement("w:tblLayout")
    layout.set(qn("w:type"), "fixed")
    tbl_pr.append(layout)

    columns = len(table.columns)
    if columns == 0 and table.rows:
        # a table pandoc wrote without a column grid still has cells to size
        columns = len(table.rows[0].cells)
    if columns == 0:
        return

    # Pandoc already wrote a column ratio from the dash counts in the Markdown
    # source; keep it. Only when the source gave no ratio (equal dashes) fall back
    # to a width taken from the content, so a short numeric column does not take
    # the same room as a label column.
    grid = tbl.find(qn("w:tblGrid"))
    existing = []
    if grid is not None:
        for grid_col in grid.findall(qn("w:gridCol")):
            try:
                existing.append(int(grid_col.get(qn("w:w"))))
            except (TypeError, ValueError):
                existing.append(0)
    if weights and len(weights) == columns:
        pass                      # the caller knows the intended proportions
    elif len(existing) == columns and sum(existing) > 0 and len(set(existing)) > 1:
        weights = existing
    else:
        weights = []
        for index in range(columns):
            longest = 0
            for row in table.rows:
                cells = row.cells
                if index >= len(cells):
                    continue
                longest = max(longest, max((len(word) for word in cells[index].text.split()), default=1))
            floor = 20 if index == 0 else 9
            weights.append(min(max(longest, floor), 40))

    total = sum(weights) or 1
    widths = [Emu(int(text_width * weight / total)) for weight in weights]
    for row in table.rows:
        for index, cell in enumerate(row.cells):
            if index < len(widths):
                cell.width = widths[index]
    grid = tbl.find(qn("w:tblGrid"))
    if grid is None:
        grid = OxmlElement("w:tblGrid")
        tbl_pr.addnext(grid)
    for grid_col in list(grid.findall(qn("w:gridCol"))):
        grid.remove(grid_col)
    for width in widths:
        grid_col = OxmlElement("w:gridCol")
        grid_col.set(qn("w:w"), str(int(width / 635)))
        grid.append(grid_col)
    for index, column in enumerate(table.columns):
        column.width = widths[index]


def keep_rows_together(table) -> None:
    """Never split a row across two pages, and repeat the header row."""

    for index, row in enumerate(table.rows):
        tr_pr = row._tr.get_or_add_trPr()
        if tr_pr.find(qn("w:cantSplit")) is None:
            tr_pr.append(OxmlElement("w:cantSplit"))
        if index == 0 and tr_pr.find(qn("w:tblHeader")) is None:
            tr_pr.append(OxmlElement("w:tblHeader"))
        if len(table.rows) <= 30 and index < len(table.rows) - 1:
            for cell in row.cells:
                for paragraph in cell.paragraphs:
                    paragraph.paragraph_format.keep_with_next = True


def main() -> int:
    args = list(sys.argv[1:])
    widths_path = None
    if "--widths" in args:
        index = args.index("--widths")
        widths_path = Path(args[index + 1])
        del args[index:index + 2]
    if len(args) != 1:
        print("usage: fix_docx_tables.py <report.docx> [--widths widths.json]", file=sys.stderr)
        return 2
    path = Path(args[0])

    planned: list[list[int]] = []
    if widths_path and widths_path.exists():
        planned = json.loads(widths_path.read_text())
    document = Document(str(path))

    section = document.sections[0]
    if section.page_width and section.left_margin and section.right_margin:
        text_width = section.page_width - section.left_margin - section.right_margin
    else:
        # pandoc's default template is Letter with 1 inch margins
        text_width = Emu(int(6.5 * 914400))

    for index, table in enumerate(document.tables):
        weights = planned[index] if index < len(planned) else None
        set_full_width(table, text_width, weights)
        keep_rows_together(table)

    document.save(str(path))
    print(f"resized {len(document.tables)} table(s) in {path}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
