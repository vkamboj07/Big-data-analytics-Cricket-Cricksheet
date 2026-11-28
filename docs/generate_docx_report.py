"""
Purpose:
    Converts docs/PROJECT_REPORT.md into a beautifully formatted Microsoft Word (.docx) report.

Features:
    - Standard professional font typography (Calibri/Arial).
    - Formatted Headings (H1, H2, H3).
    - Tables with headers and light borders.
    - Bullet points and callout quotes.
"""

from pathlib import Path
import docx
from docx.shared import Inches, Pt, RGBColor
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.enum.table import WD_TABLE_ALIGNMENT
from docx.oxml import parse_xml, OxmlElement
from docx.oxml.ns import nsdecls, qn

DOCS_DIR = Path(__file__).parent
MD_FILE = DOCS_DIR / "PROJECT_REPORT.md"
DOCX_FILE = DOCS_DIR / "Big_Data_Cricket_Analytics_Final_Report.docx"


def set_cell_background(cell, hex_color):
    shading_elm = parse_xml(f'<w:shd {nsdecls("w")} w:fill="{hex_color}"/>')
    cell._tc.get_or_add_tcPr().append(shading_elm)


def build_docx():
    print(f"Reading {MD_FILE}...")
    with open(MD_FILE, "r", encoding="utf-8") as f:
        lines = f.readlines()

    doc = docx.Document()

    # Page Margins: 1 inch on all sides
    for s in doc.sections:
        s.top_margin = Inches(1.0)
        s.bottom_margin = Inches(1.0)
        s.left_margin = Inches(1.0)
        s.right_margin = Inches(1.0)

    # Styles
    normal_style = doc.styles["Normal"]
    normal_style.font.name = "Calibri"
    normal_style.font.size = Pt(11)
    normal_style.font.color.rgb = RGBColor(30, 41, 59)

    in_table = False
    table_lines = []

    def flush_table(tbl_lines):
        if not tbl_lines:
            return
        rows_data = []
        for l in tbl_lines:
            if l.strip().startswith("|") and not ("---" in l):
                parts = [p.strip() for p in l.strip().split("|")[1:-1]]
                rows_data.append(parts)

        if not rows_data:
            return

        col_count = len(rows_data[0])
        table = doc.add_table(rows=len(rows_data), cols=col_count)
        table.alignment = WD_TABLE_ALIGNMENT.CENTER

        for r_idx, row in enumerate(rows_data):
            for c_idx, val in enumerate(row):
                if c_idx < col_count:
                    cell = table.cell(r_idx, c_idx)
                    cell.text = val
                    p = cell.paragraphs[0]
                    p.paragraph_format.space_before = Pt(3)
                    p.paragraph_format.space_after = Pt(3)
                    if r_idx == 0:
                        set_cell_background(cell, "1E3A8A")  # Navy Blue header
                        for run in p.runs:
                            run.font.bold = True
                            run.font.color.rgb = RGBColor(255, 255, 255)
                            run.font.size = Pt(10)
                    else:
                        if r_idx % 2 == 0:
                            set_cell_background(cell, "F8FAFC")  # Light alternate row
                        for run in p.runs:
                            run.font.size = Pt(9.5)
        doc.add_paragraph()  # Spacing after table

    for line in lines:
        raw = line.rstrip("\r\n")

        # Table detection
        if raw.strip().startswith("|"):
            in_table = True
            table_lines.append(raw)
            continue
        elif in_table:
            flush_table(table_lines)
            table_lines = []
            in_table = False

        # Headings
        if raw.startswith("# "):
            p = doc.add_paragraph()
            p.paragraph_format.space_before = Pt(18)
            p.paragraph_format.space_after = Pt(8)
            p.paragraph_format.keep_with_next = True
            run = p.add_run(raw[2:].strip())
            run.font.name = "Calibri"
            run.font.size = Pt(22)
            run.font.bold = True
            run.font.color.rgb = RGBColor(15, 23, 42)
        elif raw.startswith("## "):
            p = doc.add_paragraph()
            p.paragraph_format.space_before = Pt(14)
            p.paragraph_format.space_after = Pt(6)
            p.paragraph_format.keep_with_next = True
            run = p.add_run(raw[3:].strip())
            run.font.name = "Calibri"
            run.font.size = Pt(16)
            run.font.bold = True
            run.font.color.rgb = RGBColor(30, 58, 138)
        elif raw.startswith("### "):
            p = doc.add_paragraph()
            p.paragraph_format.space_before = Pt(10)
            p.paragraph_format.space_after = Pt(4)
            p.paragraph_format.keep_with_next = True
            run = p.add_run(raw[4:].strip())
            run.font.name = "Calibri"
            run.font.size = Pt(13)
            run.font.bold = True
            run.font.color.rgb = RGBColor(37, 99, 235)
        elif raw.startswith("- ") or raw.startswith("* "):
            p = doc.add_paragraph(style="List Bullet")
            p.paragraph_format.space_after = Pt(3)
            p.add_run(raw[2:].strip())
        elif raw.strip().startswith("> "):
            p = doc.add_paragraph()
            p.paragraph_format.left_indent = Inches(0.4)
            p.paragraph_format.space_before = Pt(4)
            p.paragraph_format.space_after = Pt(4)
            run = p.add_run(raw[2:].strip())
            run.font.italic = True
            run.font.color.rgb = RGBColor(71, 85, 105)
        elif raw.strip() == "---":
            continue
        elif raw.strip():
            p = doc.add_paragraph()
            p.paragraph_format.space_after = Pt(4)
            p.add_run(raw)

    if in_table:
        flush_table(table_lines)

    doc.save(str(DOCX_FILE))
    print(f"Successfully generated Word document: {DOCX_FILE}")


if __name__ == "__main__":
    build_docx()
