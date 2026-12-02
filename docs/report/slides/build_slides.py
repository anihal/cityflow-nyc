"""Build the CityFlow NYC presentation deck.

Run from the repo root:

    uv run --with python-pptx --with pillow python docs/report/slides/build_slides.py

Reads docs/report/results.json and docs/report/figures/*.png.
Writes docs/report/slides/cityflow_nyc.pptx.
"""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path

from PIL import Image
from pptx import Presentation
from pptx.chart.data import CategoryChartData
from pptx.dml.color import RGBColor
from pptx.enum.chart import XL_CHART_TYPE, XL_LABEL_POSITION, XL_LEGEND_POSITION
from pptx.enum.shapes import MSO_CONNECTOR, MSO_SHAPE
from pptx.enum.text import MSO_ANCHOR, PP_ALIGN
from pptx.oxml.ns import qn
from pptx.oxml.xmlchemy import OxmlElement
from pptx.util import Inches, Pt

ROOT = Path(__file__).resolve().parents[3]
REPORT = ROOT / "docs" / "report"
FIG = REPORT / "figures"
OUT = REPORT / "slides" / "cityflow_nyc.pptx"
RESULTS = json.loads((REPORT / "results.json").read_text())

# Palette: dark text on white, one teal accent, neutral grays.
INK = RGBColor(0x1B, 0x26, 0x30)
MUTED = RGBColor(0x55, 0x61, 0x6B)
ACCENT = RGBColor(0x0B, 0x72, 0x85)
TINT = RGBColor(0xE8, 0xF3, 0xF5)
LINE = RGBColor(0xC9, 0xD3, 0xD9)
WHITE = RGBColor(0xFF, 0xFF, 0xFF)
FONT = "Calibri"

W, H = 13.333, 7.5
MARGIN = 0.6
TITLE_Y = 0.45
BODY_Y = 1.6

prs = Presentation()
prs.slide_width = Inches(W)
prs.slide_height = Inches(H)
BLANK = prs.slide_layouts[6]

cp = prs.core_properties
cp.author = "Nihal Ajayakumar"
cp.last_modified_by = "Nihal Ajayakumar"
cp.title = "CityFlow NYC"
cp.subject = "Real-time urban mobility analytics and demand prediction"
cp.keywords = "NYC, TLC, congestion pricing, Spark, Kafka"
cp.comments = ""
cp.category = "NYU Big Data course project"
cp.created = cp.modified = datetime.now(UTC).replace(tzinfo=None, microsecond=0)
cp.revision = 1


# ---------------------------------------------------------------- helpers


def _style_run(run, size, bold=False, color=INK, italic=False):
    f = run.font
    f.name = FONT
    f.size = Pt(size)
    f.bold = bold
    f.italic = italic
    f.color.rgb = color


def text(
    slide,
    x,
    y,
    w,
    h,
    paras,
    size=18,
    color=INK,
    bold=False,
    align=PP_ALIGN.LEFT,
    anchor=MSO_ANCHOR.TOP,
    space_after=6,
    margin=0.0,
    name=None,
):
    """Add a text box. ``paras`` is a string or a list of items.

    Each item is a string or a list of (text, {size, bold, color, italic}) runs, or a dict
    {"runs": [...], "bullet": bool, "size": n}.
    """
    box = slide.shapes.add_textbox(Inches(x), Inches(y), Inches(w), Inches(h))
    if name:
        box.name = name
    tf = box.text_frame
    tf.word_wrap = True
    tf.vertical_anchor = anchor
    m = Inches(margin)
    tf.margin_left = tf.margin_right = tf.margin_top = tf.margin_bottom = m
    if isinstance(paras, str):
        paras = [paras]
    for i, item in enumerate(paras):
        p = tf.paragraphs[0] if i == 0 else tf.add_paragraph()
        p.alignment = align
        p.space_after = Pt(space_after)
        bullet = False
        psize = size
        if isinstance(item, dict):
            bullet = item.get("bullet", False)
            psize = item.get("size", size)
            runs = item["runs"]
        elif isinstance(item, str):
            runs = [(item, {})]
        else:
            runs = item
        if isinstance(runs, str):
            runs = [(runs, {})]
        if bullet:
            _bullet(p, psize)
        for t, opts in runs:
            r = p.add_run()
            r.text = t
            _style_run(
                r,
                opts.get("size", psize),
                opts.get("bold", bold),
                opts.get("color", color),
                opts.get("italic", False),
            )
    return box


def _bullet(p, size):
    pPr = p._p.get_or_add_pPr()
    indent = int(Pt(size) * 1.1)
    pPr.set("marL", str(indent))
    pPr.set("indent", str(-indent))
    for tag in ("a:buNone", "a:buChar", "a:buAutoNum", "a:buClr", "a:buFont"):
        for el in pPr.findall(qn(tag)):
            pPr.remove(el)
    clr = OxmlElement("a:buClr")
    srgb = OxmlElement("a:srgbClr")
    srgb.set("val", "0B7285")
    clr.append(srgb)
    pPr.append(clr)
    font = OxmlElement("a:buFont")
    font.set("typeface", "Arial")
    pPr.append(font)
    ch = OxmlElement("a:buChar")
    ch.set("char", "•")
    pPr.append(ch)


def bullets(items, size=18):
    out = []
    for it in items:
        runs = it if isinstance(it, list) else [(it, {})]
        out.append({"runs": runs, "bullet": True, "size": size})
    return out


def rect(
    slide,
    x,
    y,
    w,
    h,
    fill=TINT,
    line=None,
    shape=MSO_SHAPE.ROUNDED_RECTANGLE,
    name=None,
    radius=0.06,
):
    s = slide.shapes.add_shape(shape, Inches(x), Inches(y), Inches(w), Inches(h))
    if name:
        s.name = name
    if fill is None:
        s.fill.background()
    else:
        s.fill.solid()
        s.fill.fore_color.rgb = fill
    if line is None:
        s.line.fill.background()
    else:
        s.line.color.rgb = line
        s.line.width = Pt(1.25)
    s.shadow.inherit = False
    if shape == MSO_SHAPE.ROUNDED_RECTANGLE:
        s.adjustments[0] = radius
    s.text_frame.text = ""
    return s


def box_label(shape, lines, size=15, color=INK, bold_first=True):
    tf = shape.text_frame
    tf.word_wrap = True
    tf.vertical_anchor = MSO_ANCHOR.MIDDLE
    for side in ("margin_left", "margin_right"):
        setattr(tf, side, Inches(0.08))
    tf.margin_top = tf.margin_bottom = Inches(0.04)
    for i, line in enumerate(lines):
        p = tf.paragraphs[0] if i == 0 else tf.add_paragraph()
        p.alignment = PP_ALIGN.CENTER
        r = p.add_run()
        r.text = line
        first = i == 0 and bold_first
        _style_run(r, size if first else size - 3, bold=first, color=color if first else MUTED)


def arrow(slide, x1, y1, x2, y2, color=ACCENT, width=2.0, dashed=False):
    c = slide.shapes.add_connector(
        MSO_CONNECTOR.STRAIGHT, Inches(x1), Inches(y1), Inches(x2), Inches(y2)
    )
    c.line.color.rgb = color
    c.line.width = Pt(width)
    ln = c.line._get_or_add_ln()
    if dashed:
        dash = OxmlElement("a:prstDash")
        dash.set("val", "dash")
        ln.append(dash)
    tail = OxmlElement("a:tailEnd")
    tail.set("type", "triangle")
    tail.set("w", "med")
    tail.set("len", "med")
    ln.append(tail)
    return c


def picture(slide, path, x, y, w=None, h=None, crop=None):
    """Place an image inside the (x, y, w, h) box, keeping its aspect ratio, centred.

    ``crop`` = (left, top, right, bottom) fractions to trim before fitting.
    """
    with Image.open(path) as im:
        pw, ph = im.size
    cl, ct, cr, cb = crop or (0, 0, 0, 0)
    aspect = (pw * (1 - cl - cr)) / (ph * (1 - ct - cb))
    if w is not None and h is not None:
        if w / h > aspect:
            nw, nh = h * aspect, h
        else:
            nw, nh = w, w / aspect
        x, y = x + (w - nw) / 2, y + (h - nh) / 2
    elif w is not None:
        nw, nh = w, w / aspect
    else:
        nw, nh = h * aspect, h
    pic = slide.shapes.add_picture(str(path), Inches(x), Inches(y), Inches(nw), Inches(nh))
    if crop:
        pic.crop_left, pic.crop_top, pic.crop_right, pic.crop_bottom = cl, ct, cr, cb
    pic.line.color.rgb = LINE
    pic.line.width = Pt(0.75)
    return pic, (x, y, nw, nh)


slide_no = 0


def new_slide(title, notes):
    global slide_no
    slide_no += 1
    s = prs.slides.add_slide(BLANK)
    bg = s.background.fill
    bg.solid()
    bg.fore_color.rgb = WHITE
    if title:
        text(
            s,
            MARGIN,
            TITLE_Y,
            W - 2 * MARGIN,
            0.9,
            title,
            size=34,
            bold=True,
            anchor=MSO_ANCHOR.MIDDLE,
            name="Title",
        )
    s.notes_slide.notes_text_frame.text = notes
    if slide_no > 1:
        text(
            s,
            W - MARGIN - 3.0,
            H - 0.45,
            3.0,
            0.3,
            f"CityFlow NYC  |  {slide_no}",
            size=11,
            color=MUTED,
            align=PP_ALIGN.RIGHT,
            name="Footer",
        )
    return s


def stat(slide, x, y, w, big, label, sub=None, big_size=44, fill=TINT):
    h = 1.65 if sub else 1.4
    rect(slide, x, y, w, h, fill=fill)
    text(
        slide,
        x + 0.25,
        y + 0.1,
        w - 0.5,
        0.85,
        big,
        size=big_size,
        bold=True,
        color=ACCENT,
        anchor=MSO_ANCHOR.MIDDLE,
    )
    paras = [[(label, {"bold": True})]]
    if sub:
        paras.append([(sub, {"color": MUTED, "size": 14})])
    text(slide, x + 0.25, y + 0.95, w - 0.5, h - 1.0, paras, size=16, space_after=2)
    return h


def did(metric):
    for r in RESULTS["congestion_did"]:
        if r["metric"] == metric:
            return r
    raise KeyError(metric)


def weather(factor, metric):
    for r in RESULTS["weather_effects"]:
        if r["factor"] == factor and r["metric"] == metric:
            return r
    raise KeyError(factor)


def pct(v, digits=1):
    s = f"{v:+.{digits}f}%"
    return s.replace("-", "−")


def num(v, digits=1):
    return f"{v:+.{digits}f}".replace("-", "−")


tot = RESULTS["totals"]
TRIPS_M = tot["pickups"] / 1e6
SVC = tot["by_service"]

# ---------------------------------------------------------------- 1 title

s = new_slide(
    None,
    (
        "Good morning. This is CityFlow NYC, a briefing on what 18 months of taxi and ride-hail "
        "trips tell us about demand in New York City. I will cover the data pipeline we built, "
        "what we found about the congestion toll, weather and holidays, and how well we can "
        "forecast demand an hour ahead. I will close with recommendations for the agency."
    ),
)
rect(s, 8.35, 0, W - 8.35, H, fill=TINT, shape=MSO_SHAPE.RECTANGLE, name="Side panel")
text(s, MARGIN + 0.1, 1.7, 7.4, 1.3, "CityFlow NYC", size=60, bold=True, color=INK)
text(
    s,
    MARGIN + 0.1,
    3.0,
    7.3,
    1.3,
    "Real-time urban mobility analytics and demand prediction",
    size=28,
    color=ACCENT,
)
text(
    s,
    MARGIN + 0.1,
    4.75,
    7.3,
    1.0,
    [
        [("Nihal Ajayakumar, NYU", {"bold": True})],
        [
            (
                "Big Data course project  |  Briefing for NYC transportation planners",
                {"color": MUTED, "size": 16},
            )
        ],
    ],
    size=20,
    space_after=4,
)
for i, (big, label) in enumerate(
    [
        (f"{TRIPS_M:,.0f}M", "trips analysed"),
        ("18", "months, Jan 2024 – Jun 2025"),
        ("263", "taxi zones"),
    ]
):
    y = 1.55 + i * 1.5
    text(s, 8.95, y - 0.05, 3.9, 0.9, big, size=48, bold=True, color=ACCENT)
    text(s, 8.95, y + 0.8, 3.9, 0.45, label, size=18, color=INK)

# ---------------------------------------------------------------- 2 questions

s = new_slide(
    "Four questions for the agency",
    (
        "We framed the project around four questions an agency would ask. First, where and when "
        "do people take taxis and ride-hail trips. Second, did the congestion toll that started "
        "on 5 January 2025 change trips into the toll zone. Third, how much do rain, snow and "
        "holidays move demand. Fourth, can we forecast the next one to three hours and flag "
        "unusual demand as it happens."
    ),
)
qs = [
    ("1", "Demand patterns", "Where and when do New Yorkers take taxi and ride-hail trips?"),
    ("2", "Congestion pricing", "Did the January 2025 toll change trips in the toll zone?"),
    ("3", "Weather and holidays", "How much do rain, snow and holidays shift demand?"),
    (
        "4",
        "Forecast and live alerts",
        "Can we predict the next 1–3 hours and flag unusual demand as it happens?",
    ),
]
cw, ch_ = 5.85, 2.25
for i, (n, head, body) in enumerate(qs):
    x = MARGIN + (i % 2) * (cw + 0.4)
    y = BODY_Y + 0.1 + (i // 2) * (ch_ + 0.35)
    rect(s, x, y, cw, ch_, fill=TINT)
    circ = rect(s, x + 0.3, y + 0.35, 0.75, 0.75, fill=ACCENT, shape=MSO_SHAPE.OVAL)
    tf = circ.text_frame
    tf.vertical_anchor = MSO_ANCHOR.MIDDLE
    tf.margin_left = tf.margin_right = tf.margin_top = tf.margin_bottom = 0
    p = tf.paragraphs[0]
    p.alignment = PP_ALIGN.CENTER
    r = p.add_run()
    r.text = n
    _style_run(r, 24, bold=True, color=WHITE)
    text(s, x + 1.3, y + 0.35, cw - 1.6, 0.6, head, size=24, bold=True, anchor=MSO_ANCHOR.MIDDLE)
    text(s, x + 1.3, y + 1.0, cw - 1.6, 1.1, body, size=18, color=INK)

# ---------------------------------------------------------------- 3 data

s = new_slide(
    "18 months of city mobility data",
    (
        f"The core is every TLC trip record from January 2024 to June 2025: about "
        f"{TRIPS_M:,.0f} million trips after cleaning. Uber and Lyft trips (high-volume for-hire "
        "vehicles) are about 84 percent of the total, so leaving them out would miss most of "
        "the market. We join MTA hourly subway ridership, Central Park hourly weather and the "
        "holiday calendar, all mapped to the 263 TLC taxi zones. The toll zone is the MTA's "
        "official 38-zone Congestion Relief Zone."
    ),
)
cards = [
    (f"{TRIPS_M:,.1f}M", "trips after cleaning", "yellow, green and Uber/Lyft"),
    ("18", "months", "Jan 2024 – Jun 2025"),
    ("263", "taxi zones", "38 in the Congestion Relief Zone"),
]
cw = (W - 2 * MARGIN - 2 * 0.4) / 3
for i, (big, label, sub) in enumerate(cards):
    stat(s, MARGIN + i * (cw + 0.4), BODY_Y, cw, big, label, sub)

# Native bar chart: trips by service.
cd = CategoryChartData()
cd.categories = ["Uber / Lyft (HVFHV)", "Yellow taxi", "Green taxi"]
cd.add_series(
    "Trips (millions)",
    (round(SVC["fhvhv"] / 1e6, 1), round(SVC["yellow"] / 1e6, 1), round(SVC["green"] / 1e6, 1)),
)
gx, gy, gw, gh = MARGIN, 3.55, 6.6, 3.3
gf = s.shapes.add_chart(
    XL_CHART_TYPE.BAR_CLUSTERED, Inches(gx), Inches(gy), Inches(gw), Inches(gh), cd
)
ch = gf.chart
ch.has_legend = False
ch.has_title = True
ch.chart_title.text_frame.text = "Trips by service (millions)"
_style_run(ch.chart_title.text_frame.paragraphs[0].runs[0], 16, bold=True)
plot = ch.plots[0]
plot.gap_width = 60
plot.has_data_labels = True
dl = plot.data_labels
dl.number_format = '#,##0.0"M"'
dl.number_format_is_linked = False
dl.position = XL_LABEL_POSITION.OUTSIDE_END
dl.font.size = Pt(14)
dl.font.name = FONT
dl.font.color.rgb = INK
ser = plot.series[0]
ser.format.fill.solid()
ser.format.fill.fore_color.rgb = ACCENT
ca = ch.category_axis
ca.reverse_order = True
ca.tick_labels.font.size = Pt(14)
ca.tick_labels.font.name = FONT
ca.tick_labels.font.color.rgb = INK
ca.format.line.color.rgb = LINE
va = ch.value_axis
va.visible = False
va.has_major_gridlines = False
va.maximum_scale = 420

text(
    s,
    7.6,
    3.6,
    W - 7.6 - MARGIN,
    3.3,
    bullets(
        [
            [
                ("TLC trip records: ", {"bold": True}),
                ("every yellow, green and Uber/Lyft trip", {}),
            ],
            [("MTA: ", {"bold": True}), ("hourly subway ridership by station", {})],
            [("Weather: ", {"bold": True}), ("Central Park hourly weather (rain, snow)", {})],
            [("Calendar: ", {"bold": True}), ("public holiday calendar", {})],
            [("Geography: ", {"bold": True}), ("TLC zones + MTA Congestion Relief Zone", {})],
        ],
        size=17,
    ),
    size=17,
    space_after=8,
)

# ---------------------------------------------------------------- 4 architecture

s = new_slide(
    "Architecture: one lake, two paths, one dashboard",
    (
        "The batch path runs on the NYU Dataproc cluster. An Airflow DAG runs each month: it "
        "downloads the new files, submits the Spark jobs and loads the results. Spark writes "
        "three Parquet layers to HDFS: raw, clean and aggregated zone-hours. The streaming path "
        "replays historical trips into Kafka, and Spark Structured Streaming counts pickups per "
        "zone every 15 minutes. Both paths write small tables to PostgreSQL, which feeds the "
        "Streamlit dashboard."
    ),
)
bw, bh = 2.2, 1.25
xs = [MARGIN, MARGIN + bw + 0.55, MARGIN + 2 * (bw + 0.55)]
y_batch, y_stream = 2.75, 5.05
text(s, MARGIN, 1.55, 3.0, 0.35, "BATCH (monthly)", size=13, bold=True, color=ACCENT)
text(
    s,
    MARGIN,
    y_stream - 0.5,
    3.0,
    0.35,
    "STREAMING (15-minute windows)",
    size=13,
    bold=True,
    color=ACCENT,
)
# Airflow band over the batch row.
af = rect(s, xs[0], 1.92, xs[2] + bw - xs[0], 0.55, fill=WHITE, line=ACCENT)
box_label(af, ["Airflow monthly DAG:  download  →  submit Spark jobs  →  load Postgres"], size=15)
batch = [
    ("Open data", "TLC trips, MTA, weather, holidays"),
    ("Spark on Dataproc", "clean, join, aggregate"),
    ("HDFS data lake", "raw / clean / agg Parquet"),
]
stream = [
    ("Trip replay", "historical trips as events"),
    ("Kafka", "trip topic, 6 partitions"),
    ("Spark Structured Streaming", "15-min windows, 30-min watermark"),
]
for row, y in ((batch, y_batch), (stream, y_stream)):
    for i, (a, b) in enumerate(row):
        bx = rect(s, xs[i], y, bw, bh, fill=TINT)
        box_label(bx, [a, b], size=17)
        if i:
            arrow(s, xs[i - 1] + bw + 0.05, y + bh / 2, xs[i] - 0.05, y + bh / 2)
px = xs[2] + bw + 0.75
pg = rect(s, px, y_batch, 2.1, y_stream + bh - y_batch, fill=ACCENT)
box_label(
    pg, ["PostgreSQL", "zone-hour tables, forecasts, anomalies, run stats"], size=18, color=WHITE
)
for p in pg.text_frame.paragraphs[1:]:
    for r in p.runs:
        r.font.color.rgb = WHITE
arrow(s, xs[2] + bw + 0.05, y_batch + bh / 2, px - 0.05, y_batch + bh / 2)
arrow(s, xs[2] + bw + 0.05, y_stream + bh / 2, px - 0.05, y_stream + bh / 2)
sx = px + 2.1 + 0.45
st = rect(s, sx, 3.65, W - MARGIN - sx, 1.8, fill=TINT)
box_label(st, ["Streamlit", "8-page dashboard"], size=17)
arrow(s, px + 2.1 + 0.05, 4.55, sx - 0.05, 4.55)

# ---------------------------------------------------------------- 5 data quality

s = new_slide(
    "Data-quality catch: a vendor change hid 2025 demand",
    (
        "This was the most important finding for anyone using TLC data in 2025. A new yellow taxi "
        "vendor, vendor 7, about 1.6 percent of trips, records the drop-off time equal to the "
        "pickup time. Vendor 2 reports many ordinary trips with a negative fare but a positive "
        "total. Our original cleaning rules dropped these rows: the yellow drop rate rose from "
        "about 3 percent to as much as 9 percent, and 2025 yellow trips were undercounted by up "
        "to about 6 percent a month, starting the same month as the toll. That would have looked "
        "like a toll effect. We now keep these trips and mark fare or duration as unknown; the "
        "yellow drop rate is now 2.2 to 3.2 percent in both years."
    ),
)
picture(s, FIG / "report_drop_rates.png", MARGIN, BODY_Y, w=7.6, h=3.3)
text(
    s,
    MARGIN,
    5.15,
    7.6,
    1.8,
    bullets(
        [
            [("Vendor 7 (~1.6% of trips): ", {"bold": True}), ("drop-off time = pickup time", {})],
            [
                ("Vendor 2: ", {"bold": True}),
                ("many ordinary trips with negative fare, positive total", {}),
            ],
            [("Fix: ", {"bold": True}), ("keep these trips; mark fare / duration as unknown", {})],
        ],
        size=17,
    ),
    size=17,
    space_after=6,
)
rx = MARGIN + 7.6 + 0.45
rw = W - MARGIN - rx
stat(
    s,
    rx,
    BODY_Y,
    rw,
    "up to ~6%",
    "2025 yellow trips undercounted",
    "per month by the old rules, from Jan 2025",
    big_size=40,
)
stat(
    s,
    rx,
    BODY_Y + 1.95,
    rw,
    "8.7% → 2.5%",
    "June 2025 yellow drop rate",
    "after the fix; 2.2–3.2% in both years",
    big_size=38,
)
text(
    s,
    rx,
    BODY_Y + 3.9,
    rw,
    1.3,
    "Lesson: a reporting change can look exactly like a policy effect.",
    size=18,
    bold=True,
    color=ACCENT,
)

# ---------------------------------------------------------------- 6 demand patterns

s = new_slide(
    "Demand peaks on weekday evenings and weekend nights",
    (
        "Each cell is the average number of pickups per hour across the city for that hour and "
        "day of the week. Weekdays show a morning peak at 8 a.m. and a larger evening peak "
        "around 6 p.m. Friday and Saturday evenings are the busiest hours of the week, and "
        "demand stays high past midnight into Saturday and Sunday mornings. The quietest hours "
        "are 3 to 5 a.m. on weekdays."
    ),
)
picture(s, FIG / "demand_hour_dow.png", MARGIN, BODY_Y, w=8.3, h=5.2)
tx = MARGIN + 8.3 + 0.4
text(
    s,
    tx,
    BODY_Y + 0.2,
    W - MARGIN - tx,
    5.0,
    [
        [("Weekday commute", {"bold": True, "color": ACCENT})],
        "Peaks at 8 a.m. and a larger one at 6 p.m.",
        [("Friday and Saturday nights", {"bold": True, "color": ACCENT})],
        "Busiest hours of the week; demand stays high past midnight.",
        [("Quietest", {"bold": True, "color": ACCENT})],
        "3–5 a.m. on weekdays.",
    ],
    size=18,
    space_after=8,
)

# ---------------------------------------------------------------- 7 congestion method

all_ = did("log_trips_all")
all_p = did("log_trips_all_placebo")
s = new_slide(
    "Congestion pricing: compare the same season a year apart",
    (
        "The toll started on 5 January 2025, and the average fee paid was $1.25 per pickup in "
        "the toll zone. We compare the 38 toll-zone taxi zones with the rest of the city, for "
        "5 January to 30 June 2025 against the same dates in 2024, with zone and week fixed "
        "effects and standard errors clustered by zone. The headline: trips starting in the toll "
        "zone fell about 5 percent relative to the rest of the city. A placebo with a fake start "
        "date in April 2024 finds no effect, which supports the design. Our first design, which "
        "compared all months before and after, failed its placebo because the toll zone and the "
        "rest of the city have different seasonal patterns."
    ),
)
steps = [
    ("Treated", "38 taxi zones in the MTA Congestion Relief Zone"),
    ("Control", "the other taxi zones in NYC"),
    ("Same season", "Jan 5 – Jun 30, 2025 vs the same dates in 2024"),
    ("Model", "zone + week fixed effects; SE clustered by zone"),
    ("Placebo", "fake start date 2024-04-01 should show no effect"),
]
for i, (k, v) in enumerate(steps):
    y = BODY_Y + 0.05 + i * 0.82
    rect(s, MARGIN, y, 6.9, 0.68, fill=TINT)
    text(
        s, MARGIN + 0.2, y, 1.8, 0.68, k, size=18, bold=True, color=ACCENT, anchor=MSO_ANCHOR.MIDDLE
    )
    text(s, MARGIN + 2.0, y, 4.8, 0.68, v, size=17, anchor=MSO_ANCHOR.MIDDLE)
text(
    s,
    MARGIN,
    BODY_Y + 4.25,
    6.9,
    0.9,
    [
        [
            ("Methods lesson: ", {"bold": True}),
            (
                (
                    "an all-months before/after comparison failed its placebo, because the toll zone and "
                    "the rest of NYC have different seasonal patterns."
                ),
                {},
            ),
        ],
    ],
    size=16,
    color=INK,
)
rx = MARGIN + 6.9 + 0.5
rw = W - MARGIN - rx
rect(s, rx, BODY_Y + 0.05, rw, 4.0, fill=ACCENT)
text(s, rx + 0.35, BODY_Y + 0.3, rw - 0.7, 0.45, "HEADLINE", size=15, bold=True, color=WHITE)
text(s, rx + 0.35, BODY_Y + 0.7, rw - 0.7, 1.45, pct(all_["pct"]), size=80, bold=True, color=WHITE)
text(
    s,
    rx + 0.35,
    BODY_Y + 2.15,
    rw - 0.7,
    1.8,
    [
        [("trips starting in the toll zone, all services, vs the rest of NYC", {"bold": True})],
        f"95% CI {pct(all_['pct_lo'])} to {pct(all_['pct_hi'])}",
        f"Placebo {pct(all_p['pct'])}, not significant",
    ],
    size=17,
    color=WHITE,
    space_after=4,
)
text(
    s,
    rx,
    BODY_Y + 4.25,
    rw,
    0.9,
    "Average toll paid: $1.25 per toll-zone pickup after 5 Jan 2025.",
    size=16,
    color=MUTED,
)

# ---------------------------------------------------------------- 8 congestion results

fh = did("log_trips_fhvhv")
fh_p = did("log_trips_fhvhv_placebo")
du = did("avg_duration_min_all")
du_p = did("avg_duration_min_all_placebo")
fa = did("avg_fare_all")
fa_p = did("avg_fare_all_placebo")
sw = did("log_subway_entries")
sw_p = did("log_subway_entries_placebo")
s = new_slide(
    "Congestion pricing: what we can and cannot claim",
    (
        "The all-services drop of 5 percent is our headline because its placebo is clean. Uber "
        "and Lyft trips fell more, about 9 percent, but their placebo is also significant, so "
        "part of that may be a trend that started before the toll. We do not report a yellow-only "
        "number: app-booked flex-fare yellow trips roughly tripled outside Manhattan in 2025, "
        "which has nothing to do with the toll. Trips in the zone got about half a minute "
        "shorter, which is suggestive. We see no fare effect beyond the seasonal drift, and the "
        "subway estimate is too noisy to call."
    ),
)
rows = [
    ("Outcome (toll zone vs rest of NYC)", "Effect (95% CI)", "Placebo", "Reading"),
    (
        "All-services trips",
        f"{pct(all_['pct'])}  ({pct(all_['pct_lo'])} to {pct(all_['pct_hi'])})",
        f"{pct(all_p['pct'])}, not significant",
        "Headline",
    ),
    (
        "Uber / Lyft trips",
        f"{pct(fh['pct'])}  ({pct(fh['pct_lo'])} to {pct(fh['pct_hi'])})",
        f"{pct(fh_p['pct'])}, significant",
        "Part may be prior trend",
    ),
    ("Yellow taxi trips", "Not reported", "—", "Flex-fare trips ~3× outside Manhattan"),
    (
        "Trip duration, all services",
        f"{num(du['estimate'], 2)} min  (≈ 2–3% faster)",
        f"{num(du_p['estimate'], 2)} min, opposite sign",
        "Suggestive",
    ),
    (
        "Average fare",
        f"{num(fa['estimate'], 2)} $",
        f"{num(fa_p['estimate'], 2)} $, same size",
        "No effect beyond season",
    ),
    (
        "Subway entries in toll zone",
        f"{pct(sw['pct'])}  ({pct(sw['pct_lo'])} to {pct(sw['pct_hi'])})",
        f"{pct(sw_p['pct'])}, not significant",
        "CI includes 0",
    ),
]
cols = [3.5, 3.55, 2.85, 2.2]
tbl = s.shapes.add_table(
    len(rows),
    len(cols),
    Inches(MARGIN),
    Inches(BODY_Y),
    Inches(sum(cols)),
    Inches(0.62 * len(rows)),
).table
for j, cwid in enumerate(cols):
    tbl.columns[j].width = Inches(cwid)
for i, row in enumerate(rows):
    tbl.rows[i].height = Inches(0.62)
    for j, val in enumerate(row):
        cell = tbl.cell(i, j)
        cell.fill.solid()
        cell.fill.fore_color.rgb = ACCENT if i == 0 else (TINT if i == 1 else WHITE)
        cell.vertical_anchor = MSO_ANCHOR.MIDDLE
        cell.margin_left = cell.margin_right = Inches(0.1)
        tf = cell.text_frame
        tf.word_wrap = True
        p = tf.paragraphs[0]
        r = p.add_run()
        r.text = val
        if i == 0:
            _style_run(r, 15, bold=True, color=WHITE)
        else:
            _style_run(r, 15, bold=(j == 0 or (i == 1 and j == 3)), color=ACCENT if j == 3 else INK)
tbl_xml = tbl._tbl
tblPr = tbl_xml.tblPr
tblPr.set("bandRow", "0")
tblPr.set("firstRow", "0")
text(
    s,
    MARGIN,
    BODY_Y + 0.62 * len(rows) + 0.3,
    W - 2 * MARGIN,
    0.9,
    [
        [
            ("Caveats: ", {"bold": True}),
            (
                (
                    "one pre-toll year only; app-booked yellow flex fares grew outside Manhattan in 2025 "
                    "(outer-borough yellow pickups ~116K in June 2024 → ~355K in June 2025), so yellow-only results "
                    "mix two changes."
                ),
                {},
            ),
        ],
    ],
    size=15,
    color=MUTED,
)

# ---------------------------------------------------------------- 9 weather

rain = weather("rain", "log_pickups")
hol = weather("holiday", "avg_duration_min")
s = new_slide(
    "Rain lifts demand; holidays shorten trips",
    (
        "We estimate how hourly pickups per zone change in rainy, snowy and holiday hours, "
        "with 95 percent confidence intervals. In a rainy hour, pickups rise about 8.5 percent. Snow shows no "
        "significant effect, but there were only 83 snow hours in 18 months, so we cannot rule one "
        "out. On holidays the number of trips is about the same, but trips are 0.9 minutes "
        "shorter, which fits lighter traffic."
    ),
)
cw = (W - 2 * MARGIN - 2 * 0.4) / 3
stat(
    s,
    MARGIN,
    BODY_Y,
    cw,
    pct(rain["pct"]),
    "pickups in a rainy hour",
    f"95% CI {pct(rain['pct_lo'])} to {pct(rain['pct_hi'])}",
)
stat(
    s,
    MARGIN + cw + 0.4,
    BODY_Y,
    cw,
    "Not significant",
    "effect of snow on pickups",
    "only 83 snow hours in 18 months",
    big_size=34,
)
stat(
    s,
    MARGIN + 2 * (cw + 0.4),
    BODY_Y,
    cw,
    f"{num(hol['estimate'])} min",
    "trip time on holidays",
    "trip volume unchanged",
)
picture(s, FIG / "weather_effects.png", MARGIN, 3.45, w=W - 2 * MARGIN, h=3.5)

# ---------------------------------------------------------------- 10 forecast

fm = RESULTS.get("forecast_metrics") or []
_g1 = [r for r in fm if r["model"] == "gbt" and r["horizon_h"] == 1]
if _g1 and _g1[0].get("mae_improvement_pct") is not None:
    FORECAST_TITLE = (
        f"Forecast cuts next-hour error by {_g1[0]['mae_improvement_pct']:.0f}% vs last week"
    )
else:
    FORECAST_TITLE = "Forecast: next-hour demand per zone"
s = new_slide(FORECAST_TITLE, "")
FORECAST_SLIDE = s
method = [
    [("Model: ", {"bold": True}), ("Spark MLlib gradient-boosted trees (GBT)", {})],
    [("Baseline: ", {"bold": True}), ("same hour last week", {})],
    [("Target: ", {"bold": True}), ("pickups per zone per hour, 1, 2 and 3 hours ahead", {})],
    [("Test period: ", {"bold": True}), ("Apr – Jun 2025, 574,392 zone-hours per horizon", {})],
]
text(s, MARGIN, BODY_Y, 4.6, 3.4, bullets(method, size=17), size=17, space_after=10)
if fm:
    gbt = {r["horizon_h"]: r for r in fm if r["model"] == "gbt"}
    base = {r["horizon_h"]: r for r in fm if r["model"] != "gbt"}
    hs = sorted(set(gbt) & set(base))
    cd = CategoryChartData()
    cd.categories = [f"{h} h ahead" for h in hs]
    cd.add_series("GBT", [round(gbt[h]["mae"], 2) for h in hs])
    cd.add_series("Same hour last week", [round(base[h]["mae"], 2) for h in hs])
    gx = MARGIN + 4.9
    gf = s.shapes.add_chart(
        XL_CHART_TYPE.COLUMN_CLUSTERED,
        Inches(gx),
        Inches(BODY_Y),
        Inches(W - MARGIN - gx),
        Inches(5.2),
        cd,
    )
    ch = gf.chart
    ch.has_title = True
    ch.chart_title.text_frame.text = "Mean absolute error (pickups per zone-hour; lower is better)"
    _style_run(ch.chart_title.text_frame.paragraphs[0].runs[0], 16, bold=True)
    ch.has_legend = True
    ch.legend.position = XL_LEGEND_POSITION.BOTTOM
    ch.legend.include_in_layout = False
    ch.legend.font.size = Pt(14)
    ch.legend.font.name = FONT
    plot = ch.plots[0]
    plot.gap_width = 70
    plot.overlap = -10
    plot.has_data_labels = True
    dl = plot.data_labels
    dl.number_format = "0.00"
    dl.number_format_is_linked = False
    dl.position = XL_LABEL_POSITION.OUTSIDE_END
    dl.font.size = Pt(14)
    dl.font.name = FONT
    dl.font.color.rgb = INK
    for ser, col in zip(plot.series, (ACCENT, RGBColor(0xB4, 0xBE, 0xC5))):
        ser.format.fill.solid()
        ser.format.fill.fore_color.rgb = col
    ca = ch.category_axis
    ca.tick_labels.font.size = Pt(14)
    ca.tick_labels.font.name = FONT
    ca.format.line.color.rgb = LINE
    va = ch.value_axis
    va.visible = False
    va.has_major_gridlines = False
    h1 = hs[0]
    imp = gbt[h1].get("mae_improvement_pct")
    if imp is None:
        imp = (1 - gbt[h1]["mae"] / base[h1]["mae"]) * 100
    word = "lower" if imp >= 0 else "higher"
    big = f"{abs(imp):.0f}%"
    mape_txt = ""
    if gbt[h1].get("mape_pct") is not None and base[h1].get("mape_pct") is not None:
        mape_txt = (
            f"MAPE {gbt[h1]['mape_pct']:.0f}% vs {base[h1]['mape_pct']:.0f}% for the baseline"
        )
    stat(
        s,
        MARGIN,
        BODY_Y + 3.45,
        4.6,
        big,
        f"{word} 1-hour error than the baseline",
        mape_txt or None,
        big_size=44,
    )
    rows_txt = "; ".join(
        f"{h} hour{'s' if h > 1 else ''} ahead: GBT {gbt[h]['mae']:.2f} vs baseline "
        f"{base[h]['mae']:.2f}"
        for h in hs
    )
    s.notes_slide.notes_text_frame.text = (
        "We forecast pickups per zone per hour, one to three hours ahead, with gradient-boosted "
        "trees in Spark MLlib. We compare against a simple baseline that a dispatcher could use "
        "today: the same hour last week. On the April to June 2025 test period, 574,392 "
        "zone-hours per horizon, mean absolute "
        f"error was: {rows_txt}. At one hour ahead the model's error is {abs(imp):.0f} percent "
        f"{word} than the baseline. The gain shrinks as the horizon grows, to "
        f"{gbt[hs[-1]].get('mae_improvement_pct') or 0:.0f} percent at {hs[-1]} hours, so the "
        "1-hour forecast is the most useful one for dispatch and curb planning."
    )
else:
    gx = MARGIN + 4.9
    ph = rect(s, gx, BODY_Y, W - MARGIN - gx, 5.2, fill=WHITE, line=ACCENT)
    box_label(
        ph,
        [
            "PLACEHOLDER: forecast results pending",
            "Rebuild the deck after forecast_metrics appears in docs/report/results.json",
        ],
        size=22,
        color=ACCENT,
    )
    s.notes_slide.notes_text_frame.text = (
        "PLACEHOLDER: the final forecast run had not finished when this deck was built. "
        "We forecast pickups per zone per hour, one to three hours ahead, with gradient-boosted "
        "trees, and compare against the same hour last week on April to June 2025. Rebuild the "
        "deck once the forecast metrics are in results.json."
    )

# ---------------------------------------------------------------- 11 streaming

s = new_slide(
    "Real-time stream flags unusual demand within one window",
    (
        "For the live path, we replay historical trips into Kafka as if they were happening now. "
        "Spark Structured Streaming counts pickups per zone in 15-minute windows and accepts "
        "events up to 30 minutes late; anything later is counted, not silently lost. Each window "
        "is compared with a baseline for that zone and hour of the week, built from all 18 "
        "months. A spike above 3 standard deviations is flagged at once; a drop is only flagged "
        "after the window closes, because a window that is still filling always looks low. In a "
        "test, we injected a spike and the stream caught it with a z-score of 3.31."
    ),
)
text(
    s,
    MARGIN,
    BODY_Y,
    5.3,
    3.4,
    bullets(
        [
            [("Kafka replay → Spark Structured Streaming", {"bold": True})],
            "15-minute windows, 30-minute watermark; late events counted",
            "Baseline per zone × hour of week, from 18 months",
            [("Spike: ", {"bold": True}), ("flag at z > 3 at once", {})],
            [("Drop: ", {"bold": True}), ("flag only after the window closes", {})],
        ],
        size=17,
    ),
    size=17,
    space_after=8,
)
stat(
    s,
    MARGIN,
    BODY_Y + 3.6,
    5.3,
    "z = 3.31",
    "injected test spike caught",
    "above the z > 3 alert threshold",
    big_size=44,
)
picture(
    s,
    FIG / "dashboard_live_stream.png",
    MARGIN + 5.7,
    BODY_Y,
    w=W - 2 * MARGIN - 5.7,
    h=5.3,
    crop=(0.225, 0.10, 0.04, 0.12),
)

# ---------------------------------------------------------------- 12 dashboard

s = new_slide(
    "Dashboard: eight pages for planners",
    (
        "The Streamlit dashboard reads only from PostgreSQL, so it stays fast. The overview shows "
        "trips per month by service. The demand map shows pickups per zone for any period, with "
        "the toll zone outlined. The congestion pricing page shows the toll zone against the rest "
        "of the city and the estimates from the previous slides. Other pages cover trends, "
        "weather, the forecast, the live stream and pipeline health."
    ),
)
shots = [
    ("dashboard_overview.png", "Overview: trips per month by service"),
    ("dashboard_demand_map.png", "Demand map: pickups per zone"),
    ("dashboard_congestion_pricing.png", "Congestion pricing: toll zone vs rest of NYC"),
]
sw_ = (W - 2 * MARGIN - 2 * 0.3) / 3
for i, (f, cap) in enumerate(shots):
    x = MARGIN + i * (sw_ + 0.3)
    _, (px_, py_, pw_, ph_) = picture(
        s, FIG / f, x, BODY_Y + 0.2, w=sw_, crop=(0.2, 0.08, 0.0, 0.0)
    )
    text(s, x, py_ + ph_ + 0.2, sw_, 0.7, cap, size=16, bold=True)
text(
    s,
    MARGIN,
    6.2,
    W - 2 * MARGIN,
    0.5,
    [
        [
            ("Pages: ", {"bold": True, "color": ACCENT}),
            (
                (
                    "Overview · Demand map · Trends · Congestion pricing · Weather · "
                    "Forecast · Live stream · Pipeline"
                ),
                {},
            ),
        ],
    ],
    size=16,
)

# ---------------------------------------------------------------- 13 recommendations

s = new_slide(
    "Recommendations for the agency",
    (
        "Six recommendations. First, watch for vendor reporting changes with an alert on the drop "
        "rate of each cleaning rule; that is how we caught the 2025 problem. Second, evaluate "
        "pricing policies with same-season comparisons, and always include Uber and Lyft, which "
        "are most of the trips. Third, use the one-hour forecast for dispatch and curb planning. "
        "Fourth, plan for rain-day surges of around 8 percent. Fifth, ask TLC to document the "
        "flex-fare field. Sixth, add January to June 2023 so the placebo test has a second "
        "pre-toll year."
    ),
)
recs = [
    (
        "Monitor data feeds",
        ("Alert on the drop rate of each cleaning rule to catch vendor reporting changes."),
    ),
    (
        "Evaluate pricing fairly",
        ("Use same-season comparisons and include Uber/Lyft, ~84% of trips."),
    ),
    ("Use 1-hour forecasts", "Feed it into dispatch and curb-space planning."),
    ("Plan for rain", "Expect about 8% more pickups in rainy hours."),
    ("Document flex fares", "Ask TLC to document the app-booked flex-fare field."),
    ("Strengthen the test", "Add Jan – Jun 2023 data for a cleaner placebo."),
]
cw, ch_ = (W - 2 * MARGIN - 2 * 0.35) / 3, 2.4
for i, (head, body) in enumerate(recs):
    x = MARGIN + (i % 3) * (cw + 0.35)
    y = BODY_Y + (i // 3) * (ch_ + 0.35)
    rect(s, x, y, cw, ch_, fill=TINT)
    text(s, x + 0.3, y + 0.25, 0.7, 0.6, f"{i + 1}", size=30, bold=True, color=ACCENT)
    text(s, x + 0.95, y + 0.3, cw - 1.2, 0.6, head, size=20, bold=True, anchor=MSO_ANCHOR.MIDDLE)
    text(s, x + 0.3, y + 1.0, cw - 0.6, ch_ - 1.1, body, size=17)

# ---------------------------------------------------------------- 14 limitations

s = new_slide(
    "Limitations and next steps",
    (
        "The toll study has one pre-toll year, so a trend that started in 2024 is hard to separate "
        "from the toll; the Uber and Lyft placebo shows this risk. Yellow-only results mix the "
        "toll with the growth of flex-fare trips. Snow effects rest on only 83 hours. The stream "
        "is a replay of historical trips, not a live feed. Next, we would add 2023 data, get the "
        "flex-fare field documented, and connect the stream to live feeds."
    ),
)
colw = (W - 2 * MARGIN - 0.5) / 2
for i, (head, items) in enumerate(
    [
        (
            "Limitations",
            [
                "One pre-toll year; Uber/Lyft placebo is significant",
                "Yellow-only toll effect mixed with flex-fare growth",
                "Snow effect based on only 83 snow hours",
                "Stream demo replays historical trips, not a live feed",
                "Forecast tested on one quarter (Apr – Jun 2025)",
            ],
        ),
        (
            "Next steps",
            [
                "Add Jan – Jun 2023 for a second placebo year",
                "Get the flex-fare field documented; re-run yellow",
                "Add per-rule drop-rate alerts to the monthly DAG",
                "Connect the stream to live trip and MTA feeds",
                "Re-test the forecast as new months arrive",
            ],
        ),
    ]
):
    x = MARGIN + i * (colw + 0.5)
    rect(s, x, BODY_Y, colw, 5.2, fill=TINT if i == 0 else WHITE, line=None if i == 0 else ACCENT)
    text(s, x + 0.35, BODY_Y + 0.25, colw - 0.7, 0.6, head, size=24, bold=True, color=ACCENT)
    text(
        s, x + 0.35, BODY_Y + 1.0, colw - 0.7, 4.0, bullets(items, size=18), size=18, space_after=12
    )

# ---------------------------------------------------------------- 15 thanks

s = new_slide(
    None,
    (
        "Thank you. The code, the pipeline and the report are on GitHub at the link on the slide. "
        "I am happy to take questions, about the toll study, the data-quality problem or the "
        "pipeline itself."
    ),
)
rect(s, 0, 0, W, H, fill=TINT, shape=MSO_SHAPE.RECTANGLE, name="Background panel")
text(s, MARGIN + 0.1, 2.0, W - 2 * MARGIN, 1.2, "Thank you", size=60, bold=True)
text(s, MARGIN + 0.1, 3.2, W - 2 * MARGIN, 0.7, "Questions?", size=32, color=ACCENT)
link = text(
    s, MARGIN + 0.1, 4.4, W - 2 * MARGIN, 0.6, "github.com/anihal/cityflow-nyc", size=26, bold=True
)
link.text_frame.paragraphs[0].runs[0].hyperlink.address = "https://github.com/anihal/cityflow-nyc"
_style_run(link.text_frame.paragraphs[0].runs[0], 26, bold=True, color=INK)
text(s, MARGIN + 0.1, 5.2, W - 2 * MARGIN, 0.5, "Nihal Ajayakumar, NYU", size=20, color=MUTED)

prs.save(OUT)
print(f"wrote {OUT} ({slide_no} slides, forecast={'yes' if fm else 'placeholder'})")
