from __future__ import annotations

import re
import shutil
import tempfile
from copy import deepcopy
from pathlib import Path
from zipfile import ZIP_DEFLATED, ZipFile

from docx import Document
from docx.enum.text import WD_ALIGN_PARAGRAPH
from docx.oxml import OxmlElement
from docx.oxml.ns import qn
from docx.shared import Inches, Pt


WORKSPACE = Path(r"D:\proj")
TEMPLATE = Path(r"C:\Users\viswe\Downloads\BCSE497J Project I Report - Template FINAlL Updated  (2) (1).docx")
SOURCE_MD = WORKSPACE / "BCSE497J_Report.md"
OUTPUT = WORKSPACE / "BCSE497J_Project_I_Report_Improved.docx"


def cleaned(text: str) -> str:
    text = re.sub(r"!\[[^\]]*\]\([^)]*\)", "", text)
    text = re.sub(r"\[([^\]]+)\]\([^)]*\)", r"\1", text)
    text = text.replace("**", "").replace("*", "").replace("`", "")
    return text.replace("\\|", "|").strip()


def remove_paragraph(paragraph) -> None:
    parent = paragraph._element.getparent()
    parent.remove(paragraph._element)
    paragraph._p = paragraph._element = None


def clear_runs(paragraph) -> None:
    for child in list(paragraph._p):
        if child.tag in {qn("w:r"), qn("w:hyperlink")}:
            paragraph._p.remove(child)


def copy_para_format(target, source) -> None:
    source_ppr = source._p.pPr
    target_ppr = target._p.pPr
    if target_ppr is not None:
        target._p.remove(target_ppr)
    if source_ppr is not None:
        target._p.insert(0, deepcopy(source_ppr))
    else:
        target._p.get_or_add_pPr()


def first_rpr(paragraph):
    for run in paragraph.runs:
        if run._r.rPr is not None:
            return deepcopy(run._r.rPr)
    return None


def set_text(paragraph, text: str, source=None) -> None:
    source = source or paragraph
    rpr = first_rpr(source)
    clear_runs(paragraph)
    run = paragraph.add_run(text)
    if rpr is not None:
        run._r.insert(0, rpr)


def new_based_on(doc, source, text: str = "", *, page_break: bool = False, align=None):
    paragraph = doc.add_paragraph()
    copy_para_format(paragraph, source)
    set_text(paragraph, text, source)
    if page_break:
        paragraph.paragraph_format.page_break_before = True
    if align is not None:
        paragraph.alignment = align
    return paragraph


def set_cell_text(cell, text: str, source_cell=None, bold: bool = False) -> None:
    source_cell = source_cell or cell
    source_para = source_cell.paragraphs[0]
    paragraph = cell.paragraphs[0]
    copy_para_format(paragraph, source_para)
    set_text(paragraph, text, source_para)
    if paragraph.runs:
        paragraph.runs[0].bold = bold
    for extra in cell.paragraphs[1:]:
        remove_paragraph(extra)


def shade(cell, fill: str) -> None:
    tc_pr = cell._tc.get_or_add_tcPr()
    shd = tc_pr.find(qn("w:shd"))
    if shd is None:
        shd = OxmlElement("w:shd")
        tc_pr.append(shd)
    shd.set(qn("w:fill"), fill)


def add_table(doc, rows: list[list[str]], source_body) -> None:
    if not rows:
        return
    cols = max(len(row) for row in rows)
    table = doc.add_table(rows=len(rows), cols=cols)
    table.style = "Table Grid"
    table.autofit = True
    for row_index, row in enumerate(rows):
        for col_index in range(cols):
            value = row[col_index] if col_index < len(row) else ""
            cell = table.cell(row_index, col_index)
            set_cell_text(cell, value, bold=(row_index == 0))
            if row_index == 0:
                shade(cell, "D9E2F3")
            for paragraph in cell.paragraphs:
                for run in paragraph.runs:
                    run.font.name = "Times New Roman"
                    run.font.size = Pt(10)
    new_based_on(doc, source_body, "")


def parse_table(lines: list[str]) -> list[list[str]]:
    rows: list[list[str]] = []
    for line in lines:
        if re.match(r"^\|[\s|:-]+\|$", line):
            continue
        if not line.startswith("|"):
            continue
        cells = [cleaned(item) for item in line.strip().strip("|").split("|")]
        rows.append(cells)
    return rows


def set_front_matter(doc, paragraphs) -> None:
    title = "RESOURCE AWARE EDGE COMMUNICATION FRAMEWORK FOR ADAPTIVE TASK DISTRIBUTION ACROSS HETEROGENEOUS EDGE DEVICES"
    set_text(paragraphs[2], title)
    for index in [3, 43, 69, 94, 105, 128, 186, 188]:
        remove_paragraph(paragraphs[index])

    set_text(paragraphs[27], "I hereby declare that the project entitled Resource Aware Edge Communication Framework for Adaptive Task Distribution Across Heterogeneous Edge Devices submitted by me for the award of the degree of Bachelor of Technology in [Programme Name] is a record of bona fide work carried out under the supervision of [Guide Name].")
    set_text(paragraphs[28], "I further declare that this work has not been submitted, either in part or in full, for the award of any other degree or diploma in this institute or any other institution or university.")
    set_text(paragraphs[37], "Signature of the Candidate")

    set_text(paragraphs[47], "This is to certify that the project entitled Resource Aware Edge Communication Framework for Adaptive Task Distribution Across Heterogeneous Edge Devices submitted by [Student Name] ([Register Number]), [Department or School Name], Vellore Institute of Technology, is a bona fide record of work carried out under my supervision during the academic year 2026-2027.")
    set_text(paragraphs[49], "The contents of this report have not been submitted, either in part or in full, for the award of any other degree or diploma. In my opinion, the work meets the requirements for submission.")
    set_text(paragraphs[58], "Signature of the Guide")
    set_text(paragraphs[73], "[Head of the Department]")
    set_text(paragraphs[74], "[Programme Name]")

    acknowledgements = [
        "I thank [Guide Name] for the guidance and encouragement provided throughout this project. The discussions on system scope, distributed coordination, and prototype limitations helped shape the work into a practical demonstrator.",
        "I am grateful to the School of Computer Science and Engineering, Vellore Institute of Technology, for the academic environment and resources that supported this work.",
        "I also thank the classmates and reviewers who offered feedback during development and demonstration. Their questions highlighted practical issues such as mobile browser suspension, resource-reporting uncertainty, and the difference between a software prototype and a production deployment.",
        "Finally, I thank everyone who contributed time, advice, and encouragement during this work.",
    ]
    for index, text in zip([79, 81, 83, 85], acknowledgements):
        set_text(paragraphs[index], text)
    set_text(paragraphs[87], "")
    set_text(paragraphs[91], "[Student Name]")

    # Populate cover-page tables while retaining their existing geometry and styling.
    students = doc.tables[0]
    set_cell_text(students.cell(0, 0), "[Register Number]")
    set_cell_text(students.cell(0, 1), "[Student Name]")
    for row in students.rows[1:]:
        set_cell_text(row.cells[0], "")
        set_cell_text(row.cells[1], "")
    guide = doc.tables[1]
    set_cell_text(guide.cell(0, 0), "[Guide Name]", bold=True)
    set_cell_text(guide.cell(1, 0), "[Designation]")
    set_cell_text(guide.cell(2, 0), "School of Computer Science and Engineering")

    set_text(paragraphs[99], "LIST OF FIGURES")
    set_text(paragraphs[107], "LIST OF TABLES")
    set_text(paragraphs[109], "Table 2.1   Project Objectives")
    set_text(paragraphs[110], "Table 3.1   Functional Requirements")
    figures = doc.tables[3]
    set_cell_text(figures.cell(0, 0), "Figure No.", bold=True)
    set_cell_text(figures.cell(0, 1), "Title", bold=True)
    set_cell_text(figures.cell(0, 2), "Page No.", bold=True)
    set_cell_text(figures.cell(1, 0), "4.1")
    set_cell_text(figures.cell(1, 1), "RAECF Deployment Topology")
    set_cell_text(figures.cell(1, 2), "")
    set_cell_text(figures.cell(2, 0), "4.2")
    set_cell_text(figures.cell(2, 1), "End-to-End Data Flow")
    set_cell_text(figures.cell(2, 2), "")

    abbreviations = [
        "API\tApplication Programming Interface",
        "CPU\tCentral Processing Unit",
        "HTTP\tHypertext Transfer Protocol",
        "JSON\tJavaScript Object Notation",
        "LAN\tLocal Area Network",
        "RAM\tRandom Access Memory",
        "RAECF\tResource Aware Edge Communication Framework",
        "RTT\tRound-Trip Time",
    ]
    for index, text in zip(range(114, 122), abbreviations):
        set_text(paragraphs[index], text)
    set_text(paragraphs[130], "SYMBOLS AND NOTATIONS")
    set_text(paragraphs[132], "C\tNumber of CPU cores reported by a worker")
    set_text(paragraphs[133], "B\tReported battery percentage")

    abstract = (
        "This report presents the Resource Aware Edge Communication Framework (RAECF), a local-network prototype for distributing small data-processing tasks across a laptop and mobile browser workers. The framework recognises that nearby devices should not be treated as equally capable: a phone may be connected but unsuitable because its advertised memory is low, its battery is depleted, its capabilities do not match the task, or it is already busy. The laptop hosts a FastAPI application, dashboard, WebSocket relay, scheduler, task manager, optional Kafka connection, and SQLite history. Up to two Android phone browsers register as edge workers and members of a fixed three-voter group. They report capabilities, CPU cores, battery state where available, an operator-adjustable demonstration memory value, round-trip time, and task activity. Before dispatching work, the scheduler filters workers against task requirements and then selects an eligible worker using either a resource-aware score or round-robin policy. The supported operations are statistics, numeric filtering, and threshold anomaly analysis; when no phone is eligible, the laptop runs a labelled fallback. Automatic commands are proposed by the current leader when a reading crosses a default threshold or when a non-anomalous sequence reaches a multiple of ten. A command proceeds only after two of the three voters acknowledge it. Kafka, when available, carries event records by topic, while SQLite retains local history. The dashboard exposes resource reports, eligibility, voter state, readings, task results, and event activity. RAECF is a prototype rather than a production platform. Browser memory is simulated, battery support depends on the browser, the optional Arduino sketch emits synthetic readings, and physical-device performance has not yet been established. The work therefore demonstrates an inspectable software architecture and a repeatable evaluation procedure without claiming measured field performance."
    )
    set_text(paragraphs[187], abstract)
    paragraphs[187].alignment = WD_ALIGN_PARAGRAPH.JUSTIFY
    paragraphs[187].paragraph_format.line_spacing = 1.15

    toc = doc.tables[2]
    toc_rows = [
        ("", "Abstract", ""),
        ("1.", "INTRODUCTION", ""),
        ("", "1.1 Background", ""),
        ("", "1.2 Motivation", ""),
        ("", "1.3 Scope of the Project", ""),
        ("2.", "PROJECT DESCRIPTION AND GOALS", ""),
        ("", "2.1 Literature Review", ""),
        ("", "2.2 Research Gap", ""),
        ("", "2.3 Objectives", ""),
        ("", "2.4 Problem Statement", ""),
        ("", "2.5 Project Plan", ""),
        ("3.", "TECHNICAL SPECIFICATION", ""),
        ("", "3.1 Requirements", ""),
        ("", "3.2 Feasibility Study", ""),
        ("", "3.3 System Specification", ""),
        ("4.", "DESIGN APPROACH AND DETAILS", ""),
        ("", "4.1 System Architecture", ""),
        ("", "4.2 Component Design", ""),
        ("", "4.3 Data Flow Diagram", ""),
        ("", "4.4 Resource-Aware Scheduling", ""),
        ("5.", "METHODOLOGY AND TESTING", ""),
        ("6.", "PROJECT DEMONSTRATION", ""),
        ("7.", "RESULT AND DISCUSSION", ""),
        ("8.", "CONCLUSION", ""),
        ("9.", "REFERENCES", ""),
        ("", "APPENDIX A SAMPLE CODE", ""),
    ]
    for row, values in zip(toc.rows[1:], toc_rows):
        for cell, value in zip(row.cells, values):
            set_cell_text(cell, value)
    for row in toc.rows[len(toc_rows) + 1 :]:
        for cell in row.cells:
            set_cell_text(cell, "")


def emit_markdown_content(doc, markdown: str, chapter_source, heading_source, body_source, appendix_source, reference_section_break) -> None:
    start = markdown.index("# Chapter 1 Introduction")
    text = markdown[start:]
    lines = text.splitlines()
    index = 0
    first_chapter = True

    while index < len(lines):
        line = lines[index]
        stripped = line.strip()
        if not stripped:
            index += 1
            continue

        if stripped.startswith("```"):
            index += 1
            code_lines = []
            while index < len(lines) and not lines[index].strip().startswith("```"):
                code_lines.append(lines[index])
                index += 1
            for code_line in code_lines:
                paragraph = new_based_on(doc, body_source, code_line or " ")
                paragraph.paragraph_format.left_indent = Inches(0.3)
                paragraph.paragraph_format.line_spacing = 1.0
                for run in paragraph.runs:
                    run.font.name = "Courier New"
                    run.font.size = Pt(9)
            index += 1
            continue

        if stripped.startswith("# "):
            heading = cleaned(stripped[2:])
            if heading.lower().startswith("chapter "):
                match = re.match(r"Chapter\s+(\d+)\s+(.+)", heading, re.IGNORECASE)
                if match:
                    number, title = match.groups()
                    if number == "9":
                        # The retained template starts its reference material in
                        # the fourth section. Recreate that original boundary at
                        # the same point in the report flow.
                        new_based_on(doc, reference_section_break, "")
                    new_based_on(doc, chapter_source, f"CHAPTER {number}", page_break=not first_chapter, align=WD_ALIGN_PARAGRAPH.CENTER)
                    new_based_on(doc, heading_source, f"{number}. {title.upper()}")
                    first_chapter = False
                else:
                    new_based_on(doc, chapter_source, heading.upper(), page_break=not first_chapter, align=WD_ALIGN_PARAGRAPH.CENTER)
                    first_chapter = False
            elif heading.lower().startswith("appendix"):
                new_based_on(doc, appendix_source, heading.upper(), page_break=True, align=WD_ALIGN_PARAGRAPH.CENTER)
            else:
                new_based_on(doc, chapter_source, heading.upper(), page_break=True, align=WD_ALIGN_PARAGRAPH.CENTER)
            index += 1
            continue

        if stripped.startswith("## ") or stripped.startswith("### "):
            heading = cleaned(stripped.lstrip("# "))
            new_based_on(doc, heading_source, heading.upper())
            index += 1
            continue

        if stripped.startswith("|"):
            table_lines = []
            while index < len(lines) and lines[index].strip().startswith("|"):
                table_lines.append(lines[index].strip())
                index += 1
            add_table(doc, parse_table(table_lines), body_source)
            continue

        if re.match(r"^(\d+\.|[-*])\s+", stripped):
            paragraph = new_based_on(doc, body_source, cleaned(stripped))
            paragraph.paragraph_format.left_indent = Inches(0.3)
            paragraph.paragraph_format.first_line_indent = Inches(-0.2)
            index += 1
            continue

        block = [stripped]
        index += 1
        while index < len(lines):
            next_line = lines[index].strip()
            if not next_line or next_line.startswith("#") or next_line.startswith("|") or next_line.startswith("```") or re.match(r"^(\d+\.|[-*])\s+", next_line):
                break
            block.append(next_line)
            index += 1
        value = cleaned(" ".join(block))
        paragraph = new_based_on(doc, body_source, value)
        paragraph.alignment = WD_ALIGN_PARAGRAPH.JUSTIFY
        if value.lower().startswith(("figure ", "table ")):
            paragraph.alignment = WD_ALIGN_PARAGRAPH.CENTER
            for run in paragraph.runs:
                run.bold = True
                run.font.size = Pt(10)


def main() -> None:
    if not TEMPLATE.exists() or not SOURCE_MD.exists():
        raise FileNotFoundError("The template or the Markdown source report is missing.")
    shutil.copy2(TEMPLATE, OUTPUT)
    doc = Document(OUTPUT)
    paragraphs = list(doc.paragraphs)
    set_front_matter(doc, paragraphs)

    chapter_source = paragraphs[226]
    heading_source = paragraphs[227]
    body_source = paragraphs[79]
    appendix_source = paragraphs[255]
    reference_section_break = paragraphs[230]

    # The remaining template pages are placeholders and examples. Remove them,
    # but retain all earlier sections, page setup, headers, footers, and tables.
    body = doc._element.body
    start_element = chapter_source._p
    remove = False
    for child in list(body):
        if child is start_element:
            remove = True
        if remove and child.tag != qn("w:sectPr"):
            body.remove(child)

    emit_markdown_content(doc, SOURCE_MD.read_text(encoding="utf-8"), chapter_source, heading_source, body_source, appendix_source, reference_section_break)
    doc.core_properties.title = "Resource Aware Edge Communication Framework"
    doc.core_properties.subject = "BCSE497J Project I Report"
    doc.save(OUTPUT)

    # python-docx serialises unchanged template parts when saving. Repackage the
    # result with the original template parts so headers, footers, styles,
    # numbering, settings, themes, and relationships remain byte-for-byte
    # identical; only the completed main document body is replaced.
    with ZipFile(OUTPUT) as generated, ZipFile(TEMPLATE) as reference:
        completed_document = generated.read("word/document.xml")
        with tempfile.NamedTemporaryFile(suffix=".docx", delete=False, dir=OUTPUT.parent) as temporary:
            temporary_path = Path(temporary.name)
        try:
            with ZipFile(temporary_path, "w", ZIP_DEFLATED) as final:
                for info in reference.infolist():
                    payload = completed_document if info.filename == "word/document.xml" else reference.read(info.filename)
                    final.writestr(info, payload)
            shutil.move(str(temporary_path), OUTPUT)
        finally:
            temporary_path.unlink(missing_ok=True)
    print(OUTPUT)


if __name__ == "__main__":
    main()
