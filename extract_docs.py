import sys
import io
sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding='utf-8')

import docx
from docx import Document

for fname in ["proposal_topic120.docx", "analysis_report_topic120.docx", "design_doc_topic120.docx"]:
    doc = Document(f"D:/PTIT/Hoc_ky_2_nam_3_2026/CSDLPT/Topic120/{fname}")
    print(f"===== {fname} =====")
    print(f"Total paragraphs: {len(doc.paragraphs)}")
    print(f"Total tables: {len(doc.tables)}")
    print(f"Sections: {len(doc.sections)}")
    for i, p in enumerate(doc.paragraphs):
        style = p.style.name if p.style else "None"
        align = str(p.alignment) if p.alignment else "None"
        runs_info = []
        for r in p.runs:
            font = r.font
            runs_info.append(f"font={font.name}, size={font.size}, bold={font.bold}, italic={font.italic}")
        text = p.text.replace("'", "'").replace('"', '"')
        print(f"P[{i}] style='{style}' align='{align}' text='{text}' runs={runs_info}")
    for ti, t in enumerate(doc.tables):
        print(f"Table[{ti}]: {len(t.rows)} rows x {len(t.columns)} cols")
        for ri, row in enumerate(t.rows):
            for ci, cell in enumerate(row.cells):
                print(f"  T[{ti}][{ri},{ci}]: '{cell.text}'")
    print()
