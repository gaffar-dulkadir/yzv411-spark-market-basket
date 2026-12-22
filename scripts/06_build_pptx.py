"""
Step 6: Build a clean, modern 16:9 PowerPoint presentation (.pptx) with python-pptx.

Every number is read from presentation/generated/metrics.json and outputs/*.csv
(written by 09_export_report_data.py) instead of being typed by hand, so the
slides cannot drift from the measured results. Values that do not exist yet are
shown as "??".

Run order: 05_plot_results.py -> 09_export_report_data.py -> 06_build_pptx.py
"""

import json
import os
from pathlib import Path

import pandas as pd

from bench_stats import load_benchmarks, summarise_benchmarks

from pptx import Presentation
from pptx.dml.color import RGBColor
from pptx.enum.shapes import MSO_SHAPE
from pptx.enum.text import PP_ALIGN
from pptx.util import Inches, Pt

NAVY = RGBColor(24, 58, 107)
TEAL = RGBColor(27, 158, 119)
ORANGE = RGBColor(217, 95, 2)
DARK_TEXT = RGBColor(35, 39, 46)
MUTED = RGBColor(95, 105, 120)
LIGHT_BG = RGBColor(244, 247, 251)
WHITE = RGBColor(255, 255, 255)
BORDER = RGBColor(215, 223, 234)
TOTAL_PAGES = 13


def add_header(slide, title_text, subtitle_text=""):
    # Top navy banner
    bar = slide.shapes.add_shape(MSO_SHAPE.RECTANGLE, Inches(0), Inches(0), Inches(13.333), Inches(1.05))
    bar.fill.solid()
    bar.fill.fore_color.rgb = NAVY
    bar.line.fill.background()

    # Thin teal accent stripe
    stripe = slide.shapes.add_shape(MSO_SHAPE.RECTANGLE, Inches(0), Inches(1.05), Inches(13.333), Inches(0.06))
    stripe.fill.solid()
    stripe.fill.fore_color.rgb = TEAL
    stripe.line.fill.background()

    tb = slide.shapes.add_textbox(Inches(0.55), Inches(0.18), Inches(12.2), Inches(0.75))
    tf = tb.text_frame
    tf.word_wrap = True
    p = tf.paragraphs[0]
    p.text = title_text
    p.font.size = Pt(24)
    p.font.bold = True
    p.font.color.rgb = WHITE
    if subtitle_text:
        p2 = tf.add_paragraph()
        p2.text = subtitle_text
        p2.font.size = Pt(12)
        p2.font.color.rgb = RGBColor(210, 224, 245)


def add_footer(slide, page_num, total_pages=TOTAL_PAGES):
    tb = slide.shapes.add_textbox(Inches(0.55), Inches(7.1), Inches(12.2), Inches(0.3))
    tf = tb.text_frame
    p = tf.paragraphs[0]
    p.text = f"YZV411E Big Data Analytics  |  Majidov, Dulkadir, Korkut  |  {page_num} / {total_pages}"
    p.font.size = Pt(10)
    p.font.color.rgb = MUTED
    p.alignment = PP_ALIGN.RIGHT


def add_bullets(slide, left, top, width, height, heading, items, font_size=14):
    tb = slide.shapes.add_textbox(left, top, width, height)
    tf = tb.text_frame
    tf.word_wrap = True

    if heading:
        p0 = tf.paragraphs[0]
        p0.text = heading
        p0.font.size = Pt(font_size + 2)
        p0.font.bold = True
        p0.font.color.rgb = NAVY
        p0.space_after = Pt(6)
        first = False
    else:
        first = True

    for item in items:
        p = tf.paragraphs[0] if first else tf.add_paragraph()
        first = False
        p.text = f"•  {item}"
        p.font.size = Pt(font_size)
        p.font.color.rgb = DARK_TEXT
        p.space_after = Pt(6)


def add_box(slide, left, top, width, height, text, fill, bold_first=True, font_size=11):
    """Rounded box with centred text; the first line is bold (used for the pipeline diagram)."""
    box = slide.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE, left, top, width, height)
    box.fill.solid()
    box.fill.fore_color.rgb = fill
    box.line.color.rgb = BORDER
    tf = box.text_frame
    tf.word_wrap = True
    for i, line in enumerate(text.split("\n")):
        para = tf.paragraphs[0] if i == 0 else tf.add_paragraph()
        para.text = line
        para.alignment = PP_ALIGN.CENTER
        para.font.size = Pt(font_size if i == 0 else font_size - 1)
        para.font.bold = bold_first and i == 0
        para.font.color.rgb = DARK_TEXT
    return box


def add_arrow(slide, left, top, width, height, direction="right"):
    shape = MSO_SHAPE.RIGHT_ARROW if direction == "right" else MSO_SHAPE.DOWN_ARROW
    arrow = slide.shapes.add_shape(shape, left, top, width, height)
    arrow.fill.solid()
    arrow.fill.fore_color.rgb = MUTED
    arrow.line.fill.background()


def add_kpi_card(slide, left, top, width, height, value, label, accent=NAVY):
    card = slide.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE, left, top, width, height)
    card.fill.solid()
    card.fill.fore_color.rgb = LIGHT_BG
    card.line.color.rgb = BORDER
    card.line.width = Pt(1)

    tf = card.text_frame
    tf.word_wrap = True
    p1 = tf.paragraphs[0]
    p1.text = value
    p1.font.size = Pt(24)
    p1.font.bold = True
    p1.font.color.rgb = accent
    p1.alignment = PP_ALIGN.CENTER

    p2 = tf.add_paragraph()
    p2.text = label
    p2.font.size = Pt(11)
    p2.font.color.rgb = MUTED
    p2.alignment = PP_ALIGN.CENTER


def add_table(slide, left, top, width, height, headers, rows, font_size=11):
    shape = slide.shapes.add_table(len(rows) + 1, len(headers), left, top, width, height)
    table = shape.table
    for c_idx, h in enumerate(headers):
        cell = table.cell(0, c_idx)
        cell.fill.solid()
        cell.fill.fore_color.rgb = NAVY
        p = cell.text_frame.paragraphs[0]
        p.text = h
        p.font.size = Pt(font_size)
        p.font.bold = True
        p.font.color.rgb = WHITE
        p.alignment = PP_ALIGN.CENTER

    for r_idx, row in enumerate(rows):
        for c_idx, val in enumerate(row):
            cell = table.cell(r_idx + 1, c_idx)
            cell.fill.solid()
            cell.fill.fore_color.rgb = WHITE if r_idx % 2 == 0 else LIGHT_BG
            p = cell.text_frame.paragraphs[0]
            p.text = str(val)
            p.font.size = Pt(font_size)
            p.font.color.rgb = DARK_TEXT
            p.alignment = PP_ALIGN.CENTER if c_idx > 0 else PP_ALIGN.LEFT


def load_metrics(base_dir: Path):
    path = base_dir / "presentation" / "generated" / "metrics.json"
    if not path.exists():
        raise SystemExit(f"{path} not found - run scripts/09_export_report_data.py first.")
    return json.load(open(path, encoding="utf-8"))


def read_csv(path: Path):
    return pd.read_csv(path) if path.exists() else None


def main():
    base_dir = Path(os.environ.get("PROJECT_DIR", Path(__file__).resolve().parent.parent))
    out_dir = Path(os.environ.get("OUTPUT_DIR", base_dir / "outputs"))
    fig_dir = base_dir / "presentation" / "figures"
    out_path = base_dir / "presentation" / "yzv411_presentation.pptx"
    metrics = load_metrics(base_dir)

    def m(key, suffix=""):
        val = metrics.get(key)
        return "??" if val is None else f"{val}{suffix}"

    def pic(slide, name, left, top, width=None, height=None):
        path = fig_dir / name
        if path.exists():
            slide.shapes.add_picture(str(path), left, top, width=width, height=height)
            return
        # before the run: a visible placeholder instead of an empty area
        w = width or Inches(6)
        h = height or Inches(2.5)
        add_box(slide, left, top, w, min(h, Inches(2.5)), f"?? {name}\nnot generated yet (run 05_plot_results.py)",
                LIGHT_BG, font_size=14)

    bench_all = load_benchmarks(out_dir)
    envs = set() if bench_all is None else set(bench_all["env"].dropna())
    standalone_run, dataproc_run = "standalone" in envs, "dataproc" in envs

    prs = Presentation()
    prs.slide_width = Inches(13.333)
    prs.slide_height = Inches(7.5)
    blank = prs.slide_layouts[6]

    # ------------------------------------------------------------------
    # Slide 1: Title
    # ------------------------------------------------------------------
    s1 = prs.slides.add_slide(blank)
    bg = s1.shapes.add_shape(MSO_SHAPE.RECTANGLE, Inches(0), Inches(0), Inches(13.333), Inches(7.5))
    bg.fill.solid()
    bg.fill.fore_color.rgb = NAVY
    bg.line.fill.background()
    accent = s1.shapes.add_shape(MSO_SHAPE.RECTANGLE, Inches(0), Inches(6.95), Inches(13.333), Inches(0.15))
    accent.fill.solid()
    accent.fill.fore_color.rgb = TEAL
    accent.line.fill.background()
    tf = s1.shapes.add_textbox(Inches(0.9), Inches(1.5), Inches(11.5), Inches(4.5)).text_frame
    tf.word_wrap = True
    for i, (text, size, bold, color, space) in enumerate([
        ("YZV411E  •  BIG DATA ANALYTICS  •  FINAL PROJECT", 14, True, RGBColor(120, 225, 195), 18),
        ("Large Scale Market Basket and Product Recommendation System with Apache Spark", 36, True, WHITE, 28),
        ("Azizagha Majidov (150230910)   •   Gaffar Dulkadir (150210306)   •   Hüseyin Korkut (150210314)",
         16, False, RGBColor(225, 234, 248), 10),
        ("Istanbul Technical University — Department of Artificial Intelligence and Data Engineering",
         13, False, RGBColor(175, 195, 225), 0),
    ]):
        p = tf.paragraphs[0] if i == 0 else tf.add_paragraph()
        p.text, p.font.size, p.font.bold, p.font.color.rgb, p.space_after = text, Pt(size), bold, color, Pt(space)

    # ------------------------------------------------------------------
    # Slide 2: Problem & Motivation
    # ------------------------------------------------------------------
    s2 = prs.slides.add_slide(blank)
    add_header(s2, "1. Problem & Motivation", "A scalability study of a distributed design")
    add_bullets(s2, Inches(0.6), Inches(1.4), Inches(6.3), Inches(2.8), "Why distribute?", [
        "Grocery platforms produce millions of baskets and tens of millions of interactions.",
        f"Generic single-node FP-Growth needs a one-hot basket matrix: ~{m('SnOneHotGiB')} GiB here.",
        f"The raw rows fit in RAM ({m('SnFrameMiB')} MiB in Pandas): we measure scaling, not 'Pandas crashes'.",
    ], font_size=14)
    add_bullets(s2, Inches(0.6), Inches(4.3), Inches(6.3), Inches(2.6), "Goals", [
        "Spark pipeline on >1 GiB of real retail data.",
        "FP-Growth rules validated on unseen baskets; ALS judged with baselines and ranking metrics.",
        "Like-for-like CSV vs. Parquet; repeated 1 / 2 / 4-worker scaling runs.",
    ], font_size=13)
    add_kpi_card(s2, Inches(7.3), Inches(1.5), Inches(2.6), Inches(1.45), f"{m('RawCsvGiB')} GiB", f"Raw CSV\n({m('RawCsvMiB')} MiB)", NAVY)
    add_kpi_card(s2, Inches(10.1), Inches(1.5), Inches(2.6), Inches(1.45), m("TotalBasketsM"), "Instacart\nBaskets", TEAL)
    add_kpi_card(s2, Inches(7.3), Inches(3.25), Inches(2.6), Inches(1.45), m("UnifiedRowsM"), "Unified ALS\nInteractions", ORANGE)
    add_kpi_card(s2, Inches(10.1), Inches(3.25), Inches(2.6), Inches(1.45), m("FmtAggSpeedup"), "Parquet aggregate\nspeedup (1:1)", NAVY)
    add_kpi_card(s2, Inches(7.3), Inches(5.0), Inches(5.4), Inches(1.3), "Apache Spark 3.5.5 + MLlib",
                 "PySpark DataFrames • FP-Growth • ALS • Multi-Worker Cluster", TEAL)
    add_footer(s2, 2)

    # ------------------------------------------------------------------
    # Slide 3: Datasets & unification
    # ------------------------------------------------------------------
    s3 = prs.slides.add_slide(blank)
    add_header(s3, "2. Datasets & Schema Unification", "Instacart + Amazon Grocery ratings, no cross-platform JOIN")
    add_table(s3, Inches(0.6), Inches(1.45), Inches(6.2), Inches(3.0), ["Dataset", "Raw size (MiB)", "Rows"], [
        ["Instacart (6 CSVs)", m("InstacartCsvMiB"), f"{m('OrderProductRowsM')} order-products"],
        ["Amazon Grocery ratings", m("AmazonCsvMiB"), f"{m('AmazonRowsM')} ratings"],
        ["Total raw CSV", m("RawCsvMiB"), ""],
        ["Unified ALS table", "—", f"{m('UnifiedRowsM')} interactions"],
    ], font_size=12)
    add_bullets(s3, Inches(7.1), Inches(1.45), Inches(5.7), Inches(5.3), "Unification", [
        "Instacart baskets kept intact for FP-Growth; both sources mapped to (user_id, item_id, interaction, source).",
        f"Instacart ({m('UnifiedInstacartPct')}): reorder count = c - 1, so interaction = min(5, 1 + ln(2c)).",
        f"Amazon ({m('UnifiedAmazonPct')}): 1-5 stars; collision-free dense IDs (hashing would merge {m('AmazonHashUserCollisions')} users).",
        f"Amazon is sparse: median user has {m('AmazonRevPerUserMedian')} rating(s).",
    ], font_size=13)
    add_footer(s3, 3)

    # ------------------------------------------------------------------
    # Slide 4: Pipeline
    # ------------------------------------------------------------------
    sp = prs.slides.add_slide(blank)
    add_header(sp, "3. Pipeline", "Every step reads the Parquet tables of step 01; every number comes from outputs/")
    step_fill = RGBColor(228, 236, 248)
    add_box(sp, Inches(0.9), Inches(1.5), Inches(2.6), Inches(1.0), f"Raw CSV\nInstacart + Amazon ({m('RawCsvGiB')} GiB)", LIGHT_BG)
    add_arrow(sp, Inches(3.6), Inches(1.85), Inches(0.6), Inches(0.3))
    add_box(sp, Inches(4.3), Inches(1.5), Inches(4.0), Inches(1.0), "01 ETL\nDDL schema, bad-record counts, partitionBy", step_fill)
    add_arrow(sp, Inches(8.4), Inches(1.85), Inches(0.6), Inches(0.3))
    add_box(sp, Inches(9.1), Inches(1.5), Inches(2.6), Inches(1.0), "Parquet\n(Snappy)", LIGHT_BG)
    add_arrow(sp, Inches(6.15), Inches(2.6), Inches(0.3), Inches(0.4), "down")
    for row, steps in enumerate([
        [("02 FP-Growth", "sweep, holdout, aisles"), ("03 Explicit ALS", "tuning, RMSE vs. baseline"),
         ("07 Implicit ALS", "ranking, temporal split")],
        [("04 Benchmark", "1 / 2 / 4 workers, event logs"), ("10 Spark tuning", "partitions, AQE, joins, Arrow"),
         ("08 pandas vs. Spark", "same operations, one machine")],
    ]):
        for col, (name, desc) in enumerate(steps):
            add_box(sp, Inches(0.9 + col * 3.75), Inches(3.1 + row * 1.15), Inches(3.5), Inches(0.95),
                    f"{name}\n{desc}", step_fill)
    add_arrow(sp, Inches(6.15), Inches(5.35), Inches(0.3), Inches(0.4), "down")
    add_box(sp, Inches(0.9), Inches(5.85), Inches(11.0), Inches(0.95),
            "outputs/: CSV, JSON, saved models, physical plans\n05 figures  •  09 every number in the report and on these slides",
            LIGHT_BG)
    add_footer(sp, 4)

    # ------------------------------------------------------------------
    # Slide 5: Cluster
    # ------------------------------------------------------------------
    s4 = prs.slides.add_slide(blank)
    add_header(s4, "4. Where Spark Runs", "One settings module, three run modes: standalone, local[*], Dataproc")
    add_bullets(s4, Inches(0.6), Inches(1.3), Inches(12.1), Inches(1.15), "", [
        f"This run: {m('EnvMode')} {m('EnvDocker')} on an {m('EnvCpu')} ({m('EnvThreads')} threads, {m('EnvMemGiB')} GiB); "
        f"benchmark: Standalone master + 1 / 2 / 4 workers ({m('BenchCoresPerWorker')} cores, {m('BenchEnvExecutorMem')} each).",
        "Dataproc: same scripts via spark-submit on YARN, data on GCS; " +
        ("results on the scaling slide." if dataproc_run else "scripts ready, not run for this version."),
    ], font_size=13)
    pic(s4, "spark_ui.jpg", Inches(0.85), Inches(2.45), width=Inches(11.6))
    add_footer(s4, 5)

    # ------------------------------------------------------------------
    # Slide 6: CSV vs Parquet & partitions
    # ------------------------------------------------------------------
    s5 = prs.slides.add_slide(blank)
    add_header(s5, "5. CSV vs. Parquet & Partition Balance", "Like-for-like format benchmark and hash-partition skew")
    pic(s5, "csv_vs_parquet.png", Inches(0.45), Inches(1.4), width=Inches(6.3))
    pic(s5, "partition_balance.png", Inches(6.9), Inches(1.4), width=Inches(6.0))
    add_bullets(s5, Inches(0.55), Inches(4.5), Inches(6.1), Inches(2.2), "Format (1:1 conversion)", [
        f"{m('FmtCompression')} smaller, {m('FmtAggSpeedup')} faster aggregates ({m('BenchRepeats')} warmed-up runs).",
        f"Pipeline footprint {m('PipelineReduction')} also includes aggregation (reported separately).",
    ], font_size=13)
    add_bullets(s5, Inches(6.95), Inches(4.5), Inches(5.8), Inches(2.2), "Partitioning", [
        f"Hash partitions measured before write: max/min = {m('HashSkew')}.",
        f"Byte-based read splits (max/min {m('ReadSplitSkew')}) say nothing about hashing.",
        f"Key skew: top 1% users hold {m('TopOnePctShare')} of rows.",
    ], font_size=13)
    add_footer(s5, 6)

    # ------------------------------------------------------------------
    # Slide 7: FP-Growth
    # ------------------------------------------------------------------
    s6 = prs.slides.add_slide(blank)
    add_header(s6, "6. Market Basket Analysis (FP-Growth)", f"Frequent pattern mining on {m('TotalBaskets')} baskets")
    fp_df = read_csv(out_dir / "fpgrowth_experiments.csv")
    fp_rows = [] if fp_df is None else [
        [f"{r['min_support']:.3f}", f"{r['min_confidence']:.2f}", f"{int(r['frequent_itemsets']):,}",
         f"{int(r['association_rules']):,}", f"{r['runtime_sec']:.1f}"] for _, r in fp_df.iterrows()]
    add_table(s6, Inches(0.55), Inches(1.45), Inches(4.9), Inches(2.3),
              ["minSup", "minConf", "Itemsets", "Rules", "Time (s)"], fp_rows or [["??"] * 5], font_size=11)
    add_bullets(s6, Inches(0.55), Inches(4.0), Inches(4.9), Inches(2.9), "Insights", [
        f"{m('FirstRuleAnte')} -> {m('FirstRuleCons')} (lift {m('FirstRuleLift')}).",
        f"{m('RulesBananaCons')} of {m('RulesTotal')} rules end in a banana product (popularity).",
        f"Holdout: {m('HoldoutLiftGtOne')}/{m('PriorRules')} rules keep lift > 1 on unseen last orders.",
        f"Aisle level: {m('AisleRules')} rules, up to {m('AisleMaxAnte')} aisles per antecedent.",
    ], font_size=12)
    pic(s6, "fpgrowth_rules.png", Inches(5.65), Inches(1.45), width=Inches(7.3))
    add_footer(s6, 7)

    # ------------------------------------------------------------------
    # Slide 8: Explicit ALS
    # ------------------------------------------------------------------
    s7 = prs.slides.add_slide(blank)
    add_header(s7, "7. Explicit ALS: Tuning and Error vs. Baseline",
               f"TrainValidationSplit on a {m('AlsTuneSampleFrac')} sample ({m('AlsTuneGridSize')} settings) -> "
               f"rank={m('AlsBestRank')}, regParam={m('AlsBestReg')}, maxIter={m('AlsMaxIter')}")
    add_table(s7, Inches(0.55), Inches(1.45), Inches(6.0), Inches(2.6), ["", "Instacart", "Amazon"], [
        ["Tuned ALS RMSE", m("RmseInstacart"), m("RmseAmazon")],
        [f"Default ALS (rank {m('AlsDefaultRank')}) RMSE", m("RmseDefaultInstacart"), m("RmseDefaultAmazon")],
        ["Mean baseline RMSE", m("RmseBaseInstacart"), m("RmseBaseAmazon")],
        ["Target std", m("StdInstacart"), m("StdAmazon")],
        ["Cold-start dropped", m("ColdDropInstacart"), m("ColdDropAmazon")],
    ], font_size=12)
    add_bullets(s7, Inches(0.55), Inches(4.4), Inches(6.0), Inches(2.5), "Reading RMSE honestly", [
        "Instacart target is a narrow transform of the purchase count: low RMSE is partly the target.",
        f"Top-5 lists of {m('CovUsers')} users contain only {m('CovUnfDistinct')} distinct products "
        f"({m('CovFiltDistinct')} with a >= {m('MinItemBuyers')}-buyer filter).",
    ], font_size=12)
    recs = read_csv(out_dir / "sample_recommendations.csv")
    rec_rows = [] if recs is None else [
        [f"{r['user_id']} ({r['activity']})" if "activity" in recs.columns else str(r["user_id"]),
         f"#{r['rank']}", r["product_name"], f"{r['predicted_score']:.3f}"] for _, r in recs.head(10).iterrows()]
    add_table(s7, Inches(6.9), Inches(1.45), Inches(6.0), Inches(5.2), ["User", "Rank", "Recommended product", "Pred."],
              rec_rows or [["??"] * 4], font_size=10)
    add_footer(s7, 8)

    # ------------------------------------------------------------------
    # Slide 9: Ranking evaluation
    # ------------------------------------------------------------------
    s8 = prs.slides.add_slide(blank)
    add_header(s8, "8. Next-Basket Recommendation as Ranking",
               f"Tune on the last prior order, test on the final order ({m('RankEvalUsers')} users, K={m('RankK')})")
    rk = read_csv(out_dir / "ranking_metrics.csv")
    rk_rows = [] if rk is None else [[r["model"], f"{r['precisionAtK']:.4f}", f"{r['recallAtK']:.4f}",
                                      f"{r['ndcgAtK']:.4f}", f"{r['meanAveragePrecisionAtK']:.4f}"]
                                     for _, r in rk.iterrows()]
    add_table(s8, Inches(0.6), Inches(1.5), Inches(7.0), Inches(2.8), ["Model", "P@K", "R@K", "NDCG@K", "MAP@K"],
              rk_rows or [["??"] * 5], font_size=12)
    pic(s8, "ranking_metrics.png", Inches(7.8), Inches(1.5), width=Inches(5.1))
    add_bullets(s8, Inches(0.6), Inches(4.7), Inches(12.0), Inches(2.0), "Why this matters", [
        "RMSE measures rating error; recommendation quality is about ranking the right products first.",
        "Personal popularity (a user's own top products) is the bar to beat: most next-basket items are reorders.",
        f"Implicit ALS chosen on validation NDCG: rank={m('ImplicitBestRank')}, alpha={m('ImplicitBestAlpha')}, "
        f"regParam={m('ImplicitBestReg')} ({m('ImplicitGridSize')} settings); the test order is used once.",
    ], font_size=13)
    add_footer(s8, 9)

    # ------------------------------------------------------------------
    # Slide 10: Scaling
    # ------------------------------------------------------------------
    s9 = prs.slides.add_slide(blank)
    add_header(s9, "9. Scaling: 1 vs. 2 vs. 4 Workers", f"Mean of {m('BenchRuns')} runs per worker count, shuffled order")
    pic(s9, "speedup_benchmark.png", Inches(2.05), Inches(1.22), height=Inches(3.6))
    bench = None if bench_all is None else bench_all[bench_all["env"] == "standalone"]
    bench_rows = [] if bench is None or bench.empty else [
        [str(int(r.workers)), str(int(r.total_cores)), f"{r.fpgrowth_mean:.1f}", f"{r.als_mean:.1f}",
         f"{r.total_mean:.1f}", f"{r.total_speedup:.2f}x",
         "—" if pd.isna(r.fpgrowth_karp_flatt) else f"{r.fpgrowth_karp_flatt:.2f}"]
        for r in summarise_benchmarks(bench).itertuples()]
    add_table(s9, Inches(0.55), Inches(5.0), Inches(6.6), Inches(1.8),
              ["Workers", "Cores", "FP (s)", "ALS (s)", "Total (s)", "Total Sp.", "FP e_p"],
              bench_rows or [["??"] * 7], font_size=11)
    takeaways = [
        f"Total speedup {m('SpeedupTotalTwo')} (2W) and {m('SpeedupTotalFour')} (4W): "
        f"FP-Growth {m('SpeedupFpFour')}, ALS {m('SpeedupAlsFour')} at 4W.",
        f"Karp-Flatt e_p, FP-Growth 2W -> 4W: {m('KfFpTwo')} -> {m('KfFpFour')} (a rising e_p = overhead grows with workers).",
        f"Event logs (FP, 1->4W): fetch wait {m('FetchFpOne')} s -> {m('FetchFpFour')} s, GC {m('GcFpOne')} s -> {m('GcFpFour')} s.",
    ] if standalone_run else ["The scaling benchmark has not been run for this version."]
    if dataproc_run:
        takeaways.append(f"Dataproc (separate VMs): total speedup {m('DpSpeedupTotalTwo')} (2W), {m('DpSpeedupTotalFour')} (4W).")
    add_bullets(s9, Inches(7.4), Inches(4.95), Inches(5.5), Inches(2.0), "Takeaways", takeaways, font_size=11)
    add_footer(s9, 10)

    # ------------------------------------------------------------------
    # Slide 11: Tuning Spark itself
    # ------------------------------------------------------------------
    s10 = prs.slides.add_slide(blank)
    add_header(s10, "10. Tuning Spark: Partitions, AQE, Joins, Arrow, Cache",
               f"Median of {m('TuneRepeats')} warmed-up runs on {m('TuneCores')} cores; plans saved with explain()")
    pic(s10, "spark_tuning.png", Inches(0.45), Inches(1.3), width=Inches(12.4))
    add_bullets(s10, Inches(0.6), Inches(5.15), Inches(12.1), Inches(1.8), "", [
        f"Basket groupBy: best {m('BestPartsBasket')} shuffle partitions (AQE {m('BestPartsBasketAqe')}) "
        f"{m('BestPartsBasketSec')} s vs. default 200: {m('DefaultPartsBasketSec')} s (AQE on), {m('DefaultPartsBasketNoAqeSec')} s (off).",
        f"Broadcasting the product table instead of sort-merge: {m('BroadcastSpeedup')}; "
        f"Arrow for toPandas ({m('ToPandasRows')} rows): {m('ArrowSpeedup')}; cache vs. re-reading Parquet: {m('CacheSpeedup')}.",
    ], font_size=12)
    add_footer(s10, 11)

    # ------------------------------------------------------------------
    # Slide 12: Single machine vs Spark
    # ------------------------------------------------------------------
    s11 = prs.slides.add_slide(blank)
    add_header(s11, "11. Do We Need Spark? pandas vs. Spark on One Machine",
               "Same operations, same machine, same timing method")
    pic(s11, "single_node_vs_spark.png", Inches(0.45), Inches(1.4), width=Inches(7.4))
    add_bullets(s11, Inches(8.1), Inches(1.45), Inches(4.8), Inches(5.3), "Reading the result", [
        f"{m('SnRowsM')} order lines fit in pandas ({m('SnFrameMiB')} MiB); load {m('SnLoadSec')} s, "
        f"{m('SnLoadPyarrowSec')} s with the pyarrow engine.",
        f"Pair rules: pandas {m('SnPandasPairRulesSec')} s vs. Spark local[{m('SnSparkParallelism')}] {m('SnSparkPairRulesSec')} s.",
        f"A one-hot basket matrix (mlxtend input) would need ~{m('SnOneHotGiB')} GiB.",
        "Where pandas is faster, it avoids Spark's fixed per-job cost (scheduling, JVM, Python-JVM transfer); "
        "Spark pays off when data or the search space outgrow one machine.",
    ], font_size=13)
    add_footer(s11, 12)

    # ------------------------------------------------------------------
    # Slide 13: Conclusion
    # ------------------------------------------------------------------
    s12 = prs.slides.add_slide(blank)
    add_header(s12, "12. Conclusion & Future Work", "What we measured and what comes next")
    add_bullets(s12, Inches(0.65), Inches(1.5), Inches(6.0), Inches(4.8), "Findings", [
        f"Parquet: {m('FmtCompression')} smaller, {m('FmtAggSpeedup')} faster (like-for-like).",
        f"Hash partitions balanced (max/min {m('HashSkew')}); key skew measured.",
        "FP-Growth rules interpretable and checked on unseen baskets.",
        "ALS judged against baselines and with ranking metrics on a temporal split.",
        *([f"Single host: total speedup {m('SpeedupTotalTwo')} (2W), {m('SpeedupTotalFour')} (4W)."] if standalone_run else []),
        "Hyperparameters chosen on validation data, Spark settings measured, models saved for reuse.",
    ], font_size=14)
    add_bullets(s12, Inches(7.0), Inches(1.5), Inches(5.7), Inches(3.2), "Next steps", [
        "Weak-scaling study (data grows with workers) on Dataproc." if dataproc_run
        else "Multi-machine and weak-scaling runs on Dataproc.",
        "Hybrid recommender: FP-Growth rules re-rank ALS candidates.",
        "Incremental updates with Structured Streaming.",
    ], font_size=14)
    qa_box = s12.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE, Inches(7.0), Inches(4.85), Inches(5.7), Inches(1.65))
    qa_box.fill.solid()
    qa_box.fill.fore_color.rgb = NAVY
    qa_box.line.fill.background()
    tf = qa_box.text_frame
    p1 = tf.paragraphs[0]
    p1.text, p1.font.size, p1.font.bold, p1.font.color.rgb = "Thank You!  —  Questions?", Pt(22), True, WHITE
    p1.alignment = PP_ALIGN.CENTER
    p2 = tf.add_paragraph()
    p2.text, p2.font.size, p2.font.color.rgb = "Azizagha Majidov  •  Gaffar Dulkadir  •  Hüseyin Korkut", Pt(12), RGBColor(200, 220, 245)
    p2.alignment = PP_ALIGN.CENTER
    add_footer(s12, 13)

    prs.save(out_path)
    print(f"Presentation saved to: {out_path} ({out_path.stat().st_size / 1024:.1f} KB)")


if __name__ == "__main__":
    main()
