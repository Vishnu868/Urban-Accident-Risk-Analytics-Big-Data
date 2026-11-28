"""Build docs/Project_Guide.pdf: the whole project explained, in simple words and technically.

    python scripts/make_figures.py && python scripts/make_guide_figures.py && python docs/build_guide_pdf.py

All numbers in the results chapters are read from results/ at build time.
"""
import json
import os

import pandas as pd
from reportlab.lib import colors
from reportlab.lib.enums import TA_CENTER
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle
from reportlab.lib.units import cm
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.ttfonts import TTFont
from reportlab.platypus import Image, KeepTogether, PageBreak, Paragraph, Preformatted, Spacer, Table, TableStyle
from reportlab.platypus.doctemplate import BaseDocTemplate, Frame, PageTemplate
from reportlab.platypus.tableofcontents import TableOfContents

ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
FIG = os.path.join(ROOT, "docs", "figures")
RES = os.path.join(ROOT, "results")
OUT = os.path.join(ROOT, "docs", "Project_Guide.pdf")

# ------------------------------------------------------------------ fonts & styles
F = "/usr/share/fonts/truetype/dejavu/"
L = "/usr/share/fonts/truetype/liberation/"
pdfmetrics.registerFont(TTFont("DV", F + "DejaVuSans.ttf"))
pdfmetrics.registerFont(TTFont("DV-B", F + "DejaVuSans-Bold.ttf"))
pdfmetrics.registerFont(TTFont("DV-I", L + "LiberationSans-Italic.ttf"))
pdfmetrics.registerFont(TTFont("DV-BI", L + "LiberationSans-BoldItalic.ttf"))
pdfmetrics.registerFont(TTFont("DVM", F + "DejaVuSansMono.ttf"))
pdfmetrics.registerFontFamily("DV", normal="DV", bold="DV-B", italic="DV-I", boldItalic="DV-BI")

INK, MUTED = colors.HexColor("#1F2328"), colors.HexColor("#57606A")
BLUE, GREEN = colors.HexColor("#2F5D9E"), colors.HexColor("#2E7D4F")
SIMPLE_BG, TECH_BG, NOTE_BG = colors.HexColor("#EAF5EE"), colors.HexColor("#EEF2FA"), colors.HexColor("#FFF6E0")
S = {
    "title": ParagraphStyle("title", fontName="DV-B", fontSize=23, leading=30, alignment=TA_CENTER, textColor=INK),
    "sub": ParagraphStyle("sub", fontName="DV", fontSize=12, leading=17, alignment=TA_CENTER, textColor=MUTED),
    "h1": ParagraphStyle("h1", fontName="DV-B", fontSize=17, leading=22, spaceBefore=4, spaceAfter=8, textColor=BLUE),
    "h2": ParagraphStyle("h2", fontName="DV-B", fontSize=12.5, leading=17, spaceBefore=10, spaceAfter=4,
                         textColor=INK, keepWithNext=1),
    "body": ParagraphStyle("body", fontName="DV", fontSize=9.6, leading=14.2, spaceAfter=5, textColor=INK),
    "bullet": ParagraphStyle("bullet", fontName="DV", fontSize=9.6, leading=14, leftIndent=14, bulletIndent=3,
                             spaceAfter=2, textColor=INK),
    "box": ParagraphStyle("box", fontName="DV", fontSize=9.4, leading=13.8, textColor=INK),
    "boxh": ParagraphStyle("boxh", fontName="DV-B", fontSize=9.4, leading=13, spaceAfter=2),
    "eq": ParagraphStyle("eq", fontName="DV", fontSize=10.2, leading=15, alignment=TA_CENTER, spaceBefore=3,
                         spaceAfter=6, textColor=INK),
    "cap": ParagraphStyle("cap", fontName="DV-I", fontSize=8.5, leading=11.5, alignment=TA_CENTER, textColor=MUTED,
                          spaceAfter=8),
    "cell": ParagraphStyle("cell", fontName="DV", fontSize=8.4, leading=11.2, textColor=INK),
    "cellb": ParagraphStyle("cellb", fontName="DV-B", fontSize=8.4, leading=11.2, textColor=INK),
    "code": ParagraphStyle("code", fontName="DVM", fontSize=7.8, leading=10.3, textColor=INK),
    "toc1": ParagraphStyle("toc1", fontName="DV", fontSize=10.5, leading=17, leftIndent=6),
}
story = []
_h1 = [0]


def P(text, style="body"):
    story.append(Paragraph(text, S[style]))


def H1(text):
    _h1[0] += 1
    story.append(PageBreak())
    p = Paragraph(f"{_h1[0]}. {text}", S["h1"])
    p._toc = f"{_h1[0]}. {text}"
    story.append(p)


def H2(text):
    story.append(Paragraph(text, S["h2"]))


def BUL(items):
    for it in items:
        story.append(Paragraph(it, S["bullet"], bulletText="•"))


def _callout(title, body, bg, edge, title_color):
    paras = [Paragraph(title, ParagraphStyle("t", parent=S["boxh"], textColor=title_color))]
    for b in (body if isinstance(body, list) else [body]):
        paras.append(Paragraph(b, S["box"]))
    t = Table([[paras]], colWidths=[16.6 * cm])
    t.setStyle(TableStyle([("BACKGROUND", (0, 0), (-1, -1), bg), ("LINEBEFORE", (0, 0), (0, -1), 3, edge),
                           ("LEFTPADDING", (0, 0), (-1, -1), 10), ("RIGHTPADDING", (0, 0), (-1, -1), 10),
                           ("TOPPADDING", (0, 0), (-1, -1), 7), ("BOTTOMPADDING", (0, 0), (-1, -1), 7)]))
    story.append(t)
    story.append(Spacer(1, 7))


def SIMPLE(body):
    _callout("In simple words", body, SIMPLE_BG, GREEN, GREEN)


def TECH(body):
    _callout("Technical detail", body, TECH_BG, BLUE, BLUE)


def NOTE(body, title="Watch out"):
    _callout(title, body, NOTE_BG, colors.HexColor("#C9971C"), colors.HexColor("#8A6510"))


def EQ(text):
    P(text, "eq")


def CODE(text):
    t = Table([[Preformatted(text, S["code"])]], colWidths=[16.6 * cm])
    t.setStyle(TableStyle([("BACKGROUND", (0, 0), (-1, -1), colors.HexColor("#F6F8FA")),
                           ("BOX", (0, 0), (-1, -1), 0.5, colors.HexColor("#D0D7DE")),
                           ("LEFTPADDING", (0, 0), (-1, -1), 8), ("TOPPADDING", (0, 0), (-1, -1), 6),
                           ("BOTTOMPADDING", (0, 0), (-1, -1), 6)]))
    story.append(t)
    story.append(Spacer(1, 7))


def TABLE(rows, widths, header=True, bold_rows=()):
    data = [[Paragraph(str(c), S["cellb"] if (header and r == 0) or r in bold_rows else S["cell"]) for c in row]
            for r, row in enumerate(rows)]
    t = Table(data, colWidths=[w * cm for w in widths], repeatRows=1 if header else 0)
    st = [("GRID", (0, 0), (-1, -1), 0.4, colors.HexColor("#D0D7DE")), ("VALIGN", (0, 0), (-1, -1), "TOP"),
          ("LEFTPADDING", (0, 0), (-1, -1), 5), ("RIGHTPADDING", (0, 0), (-1, -1), 5),
          ("TOPPADDING", (0, 0), (-1, -1), 3.2), ("BOTTOMPADDING", (0, 0), (-1, -1), 3.2)]
    if header:
        st.append(("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#E7ECF3")))
    for r in bold_rows:
        st.append(("BACKGROUND", (0, r), (-1, r), colors.HexColor("#F3F0FA")))
    t.setStyle(TableStyle(st))
    story.append(t)
    story.append(Spacer(1, 8))


def FIGURE(name, caption, width=16.4):
    path = os.path.join(FIG, name)
    if not os.path.exists(path):
        return
    img = Image(path)
    ratio = img.imageHeight / img.imageWidth
    img.drawWidth, img.drawHeight = width * cm, width * cm * ratio
    story.append(KeepTogether([img, Spacer(1, 3), Paragraph(caption, S["cap"])]))


def J(path):
    p = os.path.join(RES, path)
    return json.load(open(p)) if os.path.exists(p) else {}


def CSV(path):
    p = os.path.join(RES, path)
    return pd.read_csv(p) if os.path.exists(p) else pd.DataFrame()


def f3(x):
    return "–" if x is None or x != x else f"{x:.3f}"


def pc(x, d=1):
    return "–" if x is None or x != x else f"{x * 100:.{d}f}%"


# ------------------------------------------------------------------ results loaded once
ING, CLN, HOT = J("ingestion_stats.json"), J("cleaning_stats.json"), J("hotspots/summary.json")
MR = J("mapreduce/summary_hadoop.json")
SEV, KSI = J("severity_injury/metrics.json"), J("severity_ksi/metrics.json")
CD, RH = J("risk_cell_day/metrics.json"), J("risk_region_hour/metrics.json")
ST, BM = J("streaming/summary.json"), J("benchmark/benchmark.json")
YS = CSV("eda/yearly_summary.csv")
WE = CSV("eda/weather_exposure_rate.csv")
SYN_HOT = J("synthetic_sanity/hotspots/summary.json")
EXTRA = J("report_numbers.json")      # derived numbers computed by scripts/report_numbers.py

for _part in ("guide_content.py", "guide_discussion.py", "guide_tail.py"):
    _p = os.path.join(os.path.dirname(__file__), _part)
    if os.path.exists(_p):
        exec(open(_p, encoding="utf-8").read())


# ------------------------------------------------------------------ document template with TOC + page numbers
class Doc(BaseDocTemplate):
    def __init__(self, fn):
        super().__init__(fn, pagesize=A4, leftMargin=2.2 * cm, rightMargin=2.2 * cm, topMargin=2 * cm,
                         bottomMargin=2 * cm, title="Urban Accident Risk Analytics — Complete Project Guide",
                         author="Team 12, Amrita Vishwa Vidyapeetham")
        frame = Frame(self.leftMargin, self.bottomMargin, self.width, self.height, id="f")
        self.addPageTemplates([PageTemplate("p", [frame], onPage=self.footer)])

    @staticmethod
    def footer(canvas, doc):
        if doc.page == 1:
            return
        canvas.saveState()
        canvas.setFont("DV", 8)
        canvas.setFillColor(MUTED)
        canvas.drawString(2.2 * cm, 1.2 * cm, "Urban Accident Risk Analytics — Complete Project Guide")
        canvas.drawRightString(A4[0] - 2.2 * cm, 1.2 * cm, f"{doc.page}")
        canvas.restoreState()

    def afterFlowable(self, flowable):
        if hasattr(flowable, "_toc"):
            self.notify("TOCEntry", (0, flowable._toc, self.page))


if __name__ == "__main__":
    Doc(OUT).multiBuild(story)
    print("wrote", OUT)
