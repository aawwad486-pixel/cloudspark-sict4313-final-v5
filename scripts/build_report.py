#!/usr/bin/env python3
"""Build the report: Markdown -> docx -> PDF, with a real table of contents.

The official template puts the cover page first, then the abstract, then the
table of contents. Pandoc's `--toc` always inserts the contents at the very top,
so this script builds the contents itself: it reads the headings from
`docs/report.md`, writes them between the `<!-- TOC -->` markers with the page
numbers found in the previous PDF, and repeats the build once so the numbers
match the final pagination.

    python scripts/build_report.py
"""

from __future__ import annotations

import json
import re
import subprocess
import sys
from pathlib import Path

from docx import Document
from docx.enum.text import WD_ALIGN_PARAGRAPH, WD_TAB_ALIGNMENT, WD_TAB_LEADER
from docx.oxml import OxmlElement
from docx.oxml.ns import qn
from docx.shared import Inches, Pt

ROOT = Path(__file__).resolve().parent.parent
DOCS = ROOT / "docs"
SOURCE = DOCS / "report.md"
DOCX = DOCS / "report.docx"
PDF = DOCS / "report.pdf"
CACHE = DOCS / ".toc_pages.json"

TOC_START = "<!-- TOC -->"
TOC_END = "<!-- /TOC -->"
HEADING = re.compile(r"^(#{1,2})\s+(.*)$")
SKIP = {"Table of Contents"}



# Column weights by header name. Pandoc sizes a docx table from the number of
# dashes in the separator row, so the separator is where a table gets its
# proportions: a label column must be wider than a "3" column.
COLUMN_WEIGHTS = {
    "#": 6, "ID": 5,
    "Class": 17, "Attribute": 15, "Property": 15, "Config": 16, "Runs": 9,
    "Name of Team Member": 26, "Main Responsibilities": 42,
    "Risk Description": 30, "Probability": 17, "Impact": 12, "Rank": 12, "Risk Plan": 37,
    "Task Name": 30, "Expected Time": 12, "Preceding Task (s)": 18,
    "Expected results": 26, "Actual results": 26,
    "Function": 18, "Test Steps": 18, "Test Data": 21, "Expected Results": 19,
    "Actual Results": 17, "Status": 11,
    "Requirement": 52, "Responsibility": 46, "Value": 46,
    "Run1": 9, "Run2": 9, "Run3": 9, "Mean": 9, "Std": 9,
    "Speedup": 11, "Eff.": 9,
    "Item": 15, "Status of the link": 34,
    "Objective": 12, "Outcome": 13, "What was done": 62,
    "Scenario and description": 22, "Pre- and post-conditions": 20, "Normal flow": 30,
    "Alternative flow": 30, "Test steps and data": 34, "Type": 10, "Package": 12, "Role": 55,
    "Classes (2.4)": 30,
}
DEFAULT_WEIGHT = 12
SEPARATOR = re.compile(r"^\|(?:\s*:?-{3,}:?\s*\|)+$")


def set_table_widths(markdown: str) -> tuple[str, list[list[int]]]:
    lines = markdown.splitlines()
    out = list(lines)
    collected: list[list[int]] = []
    for index, line in enumerate(lines):
        if not SEPARATOR.match(line.strip()) or index == 0:
            continue
        header = lines[index - 1].strip()
        if not header.startswith("|"):
            continue
        names = [cell.strip() for cell in header.strip("|").split("|")]
        weights = []
        if not any(names):
            names, weights = [], [33] * len(names)
        for position, name in enumerate(names):
            if name:
                weights.append(COLUMN_WEIGHTS.get(name, DEFAULT_WEIGHT))
            else:
                # the scenario tables of the template have an empty header: the
                # first column is the label, the rest is the description
                weights.append(18 if position == 0 else 62)
        cells = [" " + "-" * max(3, weight) + " " for weight in weights]
        out[index] = "|" + "|".join(cells) + "|"
        collected.append(weights)
    return "\n".join(out), collected


def headings(markdown: str) -> list[tuple[int, str]]:
    found = []
    in_code = False
    for line in markdown.splitlines():
        if line.startswith("```"):
            in_code = not in_code
            continue
        if in_code:
            continue
        match = HEADING.match(line)
        if not match:
            continue
        title = match.group(2).strip()
        if title in SKIP:
            continue
        found.append((len(match.group(1)), title))
    return found


PAGE_BREAK = "```{=openxml}\n<w:p><w:r><w:br w:type=\"page\"/></w:r></w:p>\n```"


def add_page_breaks(markdown: str) -> str:
    """Start every chapter on a new page."""

    lines = markdown.splitlines()
    out = []
    for line in lines:
        if line.startswith("# ") and not line.startswith("# Abstract"):
            if PAGE_BREAK not in "\n".join(out[-4:]):
                out.extend(["", PAGE_BREAK, ""])
        out.append(line)
    return "\n".join(out)


def toc_block(items: list[tuple[int, str]], pages: dict[str, int]) -> str:
    lines = [TOC_START, "", "**Table of Contents**", ""]
    for level, title in items:
        number = pages.get(title) or 0
        entry = f"**{title}**" if level == 1 else title
        lines.append(f"::: {{custom-style=\"TOC {level}\"}}\n{entry}`<w:r><w:tab/></w:r>`{{=openxml}}{number}\n:::")
        lines.append("")
    lines.append(TOC_END)
    return "\n".join(lines)


def with_toc(markdown: str, block: str) -> str:
    if TOC_START in markdown and TOC_END in markdown:
        pattern = re.compile(re.escape(TOC_START) + r".*?" + re.escape(TOC_END), re.DOTALL)
        return pattern.sub(block, markdown)
    return markdown


def set_page(path) -> None:
    document = Document(str(path))
    for section in document.sections:
        section.page_width, section.page_height = Inches(8.27), Inches(11.69)
        section.left_margin = section.right_margin = Inches(0.75)
    document.save(str(path))


def build() -> None:
    subprocess.run(
        ["pandoc", str(SOURCE.name), "-o", str(DOCX.name), "--resource-path=."],
        cwd=DOCS,
        check=True,
    )
    set_page(DOCX)
    subprocess.run(
        [sys.executable, str(ROOT / "scripts" / "fix_docx_tables.py"), str(DOCX),
         "--widths", str(DOCS / ".table_widths.json")],
        check=True,
    )
    center_cover()
    subprocess.run(["soffice", "--headless", "--convert-to", "pdf", str(DOCX.name), "--outdir", "."],
                   cwd=DOCS, check=True)


def center_cover() -> None:
    """Centre the cover block and start every chapter on a new page."""

    document = Document(str(DOCX))

    for paragraph in document.paragraphs:
        text = paragraph.text.strip()
        if text.startswith("Abstract"):
            break
        if not text:
            continue
        paragraph.alignment = WD_ALIGN_PARAGRAPH.CENTER
        for run in paragraph.runs:
            run.font.size = Pt(13)

    for paragraph in document.paragraphs:
        text = paragraph.text.strip()
        if paragraph.style.name.startswith("Heading 1") and text.startswith("Chapter "):
            paragraph.paragraph_format.page_break_before = True

    for paragraph in document.paragraphs:
        if paragraph.style.name.lower().startswith("heading") and paragraph.text.startswith(("2.3 System", "2.4 List", "3.4 Spark", "4.2 System", "4.3 Performance", "5. References")):
            paragraph.paragraph_format.page_break_before = True

    for paragraph in document.paragraphs:
        if paragraph.style.name == "Source Code":
            paragraph.paragraph_format.keep_together = True
        elif paragraph.style.name == "Captioned Figure":
            paragraph.paragraph_format.keep_with_next = True

    compact(document)
    document.save(str(DOCX))


def compact(document) -> None:
    """A4 pages, 0.75 in margins, 11 pt body, tighter spacing and table padding."""

    for section in document.sections:
        section.page_width, section.page_height = Inches(8.27), Inches(11.69)
        section.left_margin = section.right_margin = Inches(0.75)
        section.top_margin = section.bottom_margin = Inches(0.75)

    sizes = {"Normal": (11, 0, 4), "Body Text": (11, 0, 4), "First Paragraph": (11, 0, 4),
             "Compact": (11, 0, 1), "heading 1": (15, 8, 4), "heading 2": (13, 6, 3),
             "heading 3": (11.5, 5, 2), "Source Code": (8.5, 0, 4), "Image Caption": (9, 0, 4),
             "TOC 1": (10, 1, 0), "TOC 2": (9.5, 0, 0)}
    for style in document.styles:
        for name, (size, before, after) in sizes.items():
            if style.name.lower() == name.lower() and style.type == 1:
                style.font.size = Pt(size)
                fmt = style.paragraph_format
                fmt.space_before, fmt.space_after, fmt.line_spacing = Pt(before), Pt(after), 1.0
                if name.startswith("TOC"):
                    fmt.tab_stops.add_tab_stop(Inches(6.7), WD_TAB_ALIGNMENT.RIGHT, WD_TAB_LEADER.DOTS)
                    fmt.left_indent = Inches(0 if name == "TOC 1" else 0.25)
    for style in document.styles:
        if style.name == "Verbatim Char":
            style.font.size = Pt(8.5)

    for table in document.tables:
        margins = OxmlElement("w:tblCellMar")
        for side, width in (("top", 10), ("left", 70), ("bottom", 10), ("right", 70)):
            node = OxmlElement(f"w:{side}")
            node.set(qn("w:w"), str(width))
            node.set(qn("w:type"), "dxa")
            margins.append(node)
        look = table._tbl.tblPr.find(qn("w:tblLook"))
        if look is not None:
            look.addprevious(margins)
        else:
            table._tbl.tblPr.append(margins)
        for row in table.rows:
            for cell in row.cells:
                for paragraph in cell.paragraphs:
                    fmt = paragraph.paragraph_format
                    fmt.space_before, fmt.space_after, fmt.line_spacing = Pt(0), Pt(1), 1.0
                    for run in paragraph.runs:
                        if run.text:
                            run.font.size = Pt(9.5)


def page_numbers(items: list[tuple[int, str]]) -> dict[str, int]:
    text = subprocess.run(["pdftotext", "-layout", str(PDF), "-"], capture_output=True, text=True, check=True).stdout
    pages = text.split("\f")
    found: dict[str, int] = {}
    for level, title in items:
        needle = re.sub(r"\s+", " ", title).strip()
        for index, page in enumerate(pages, start=1):
            lines = [re.sub(r"\s+", " ", line).strip() for line in page.splitlines()]
            if any(line == needle for line in lines):
                found[title] = index
                break
    return found


def main() -> int:
    markdown, table_weights = set_table_widths(SOURCE.read_text(encoding="utf-8"))
    (DOCS / ".table_widths.json").write_text(json.dumps(table_weights), encoding="utf-8")
    items = headings(markdown)
    cached = json.loads(CACHE.read_text()) if CACHE.exists() else {}

    SOURCE.write_text(with_toc(markdown, toc_block(items, cached)), encoding="utf-8")
    build()

    found = page_numbers(items)
    if found != cached:
        CACHE.write_text(json.dumps(found, indent=2), encoding="utf-8")
        SOURCE.write_text(with_toc(SOURCE.read_text(encoding="utf-8"), toc_block(items, found)), encoding="utf-8")
        build()
    else:
        CACHE.write_text(json.dumps(found, indent=2), encoding="utf-8")

    missing = [title for _, title in items if title not in found]
    print(f"{len(items)} headings, {len(found)} with a page number")
    for title in missing:
        print(f"  no page found for: {title}")
    print(f"docx: {DOCX}\npdf:  {PDF}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
