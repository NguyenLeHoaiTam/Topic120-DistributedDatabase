import docx, sys, io
sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding="utf-8")

files = [
    "proposal_topic120_vi.docx",
    "analysis_report_topic120_vi.docx",
    "design_doc_topic120_vi.docx"
]

for fname in files:
    path = "D:/PTIT/Hoc_ky_2_nam_3_2026/CSDLPT/Topic120/" + fname
    doc = docx.Document(path)
    print("===== " + fname + " =====")
    print("Total paragraphs: " + str(len(doc.paragraphs)))
    print("Total tables: " + str(len(doc.tables)))
    for i, p in enumerate(doc.paragraphs):
        if p.text.strip():
            print("P[" + str(i) + "]: " + p.text)
    for ti, t in enumerate(doc.tables):
        print("")
        print("Table[" + str(ti) + "]: " + str(len(t.rows)) + " rows x " + str(len(t.columns)) + " cols")
        for ri, row in enumerate(t.rows):
            cells = [cell.text.strip() for cell in row.cells]
            print("  Row[" + str(ri) + "]: " + " | ".join(cells))
    print("")
    print("="*80)
    print("")
