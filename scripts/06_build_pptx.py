"""
Step 6: Build a clean, modern 16:9 PowerPoint presentation (.pptx)
using python-pptx with all real results and generated figures.
"""

from pathlib import Path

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


def add_footer(slide, page_num, total_pages=9):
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


def main():
    base_dir = Path(__file__).resolve().parent.parent
    fig_dir = base_dir / "presentation" / "figures"
    out_path = base_dir / "presentation" / "yzv411_presentation.pptx"

    prs = Presentation()
    prs.slide_width = Inches(13.333)
    prs.slide_height = Inches(7.5)
    blank = prs.slide_layouts[6]

    # ------------------------------------------------------------------
    # Slide 1: Title Slide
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

    tb = s1.shapes.add_textbox(Inches(0.9), Inches(1.5), Inches(11.5), Inches(4.5))
    tf = tb.text_frame
    tf.word_wrap = True

    p_tag = tf.paragraphs[0]
    p_tag.text = "YZV411E  •  BIG DATA ANALYTICS  •  FINAL PROJECT"
    p_tag.font.size = Pt(14)
    p_tag.font.bold = True
    p_tag.font.color.rgb = RGBColor(120, 225, 195)
    p_tag.space_after = Pt(18)

    p_title = tf.add_paragraph()
    p_title.text = "Large Scale Market Basket and Product Recommendation System with Apache Spark"
    p_title.font.size = Pt(36)
    p_title.font.bold = True
    p_title.font.color.rgb = WHITE
    p_title.space_after = Pt(28)

    p_team = tf.add_paragraph()
    p_team.text = "Azizagha Majidov (150230910)   •   Gaffar Dulkadir (150210306)   •   Hüseyin Korkut (150210314)"
    p_team.font.size = Pt(16)
    p_team.font.color.rgb = RGBColor(225, 234, 248)
    p_team.space_after = Pt(10)

    p_dept = tf.add_paragraph()
    p_dept.text = "Istanbul Technical University — Department of Artificial Intelligence and Data Engineering"
    p_dept.font.size = Pt(13)
    p_dept.font.color.rgb = RGBColor(175, 195, 225)

    # ------------------------------------------------------------------
    # Slide 2: Problem & Motivation
    # ------------------------------------------------------------------
    s2 = prs.slides.add_slide(blank)
    add_header(s2, "1. Problem Definition & Motivation", "Why distributed Apache Spark is required at e-commerce scale")
    add_bullets(
        s2, Inches(0.6), Inches(1.4), Inches(6.2), Inches(5.3),
        "Why Traditional Single-Machine Tools Fail",
        [
            "Online supermarkets process millions of baskets and tens of millions of user-item interactions.",
            "Pandas / single-node scripts hit out-of-memory errors or take hours on FP-Growth & matrix factorization.",
            "Apache Spark partitions data across worker nodes for parallel ETL and MLlib training.",
        ],
        font_size=15,
    )
    add_bullets(
        s2, Inches(0.6), Inches(4.2), Inches(6.2), Inches(2.5),
        "Project Goals",
        [
            "Process >1 GB real retail data with Parquet & hash partitioning.",
            "Find frequent basket rules (FP-Growth) & personalized recommendations (ALS).",
            "Benchmark CSV vs. Parquet and 1 vs. 2 vs. 4 Spark workers.",
        ],
        font_size=14,
    )
    add_kpi_card(s2, Inches(7.3), Inches(1.5), Inches(2.6), Inches(1.45), "1.43 GB", "Raw CSV Dataset\n(1,459.2 MB)", NAVY)
    add_kpi_card(s2, Inches(10.1), Inches(1.5), Inches(2.6), Inches(1.45), "3.35M", "Instacart Shopping\nBaskets", TEAL)
    add_kpi_card(s2, Inches(7.3), Inches(3.25), Inches(2.6), Inches(1.45), "27.94M", "Unified ALS\nInteractions", ORANGE)
    add_kpi_card(s2, Inches(10.1), Inches(3.25), Inches(2.6), Inches(1.45), "16.17x", "Parquet Analytical\nScan Speedup", NAVY)
    add_kpi_card(s2, Inches(7.3), Inches(5.0), Inches(5.4), Inches(1.3), "Apache Spark 3.5.5 + MLlib", "PySpark DataFrames • FP-Growth • ALS • Multi-Worker Cluster", TEAL)
    add_footer(s2, 2)

    # ------------------------------------------------------------------
    # Slide 3: Dataset & Unification
    # ------------------------------------------------------------------
    s3 = prs.slides.add_slide(blank)
    add_header(s3, "2. Datasets & Schema Unification", "Combining Instacart + Amazon Grocery Reviews (> 1 GB) without expensive JOINs")
    add_table(
        s3, Inches(0.6), Inches(1.45), Inches(6.2), Inches(3.4),
        ["Dataset / Table", "Raw Size", "Row Count"],
        [
            ["Instacart Orders & Baskets", "680.3 MB", "33.82M order-products"],
            ["Amazon Grocery Reviews", "778.9 MB", "14.08M star ratings"],
            ["Total Raw CSV", "1,459.2 MB", "47.90M raw rows"],
            ["Converted Parquet (Snappy)", "330.7 MB", "4.41x compression"],
            ["Unified ALS Table (UNION)", "—", "27.94M interactions"],
        ],
        font_size=12,
    )
    add_bullets(
        s3, Inches(7.1), Inches(1.45), Inches(5.7), Inches(5.3),
        "Clean Unification Strategy",
        [
            "No cross-platform JOIN: Instacart tables are kept intact for FP-Growth.",
            "Both sources mapped to common schema: (user_id, item_id, interaction, source).",
            "Instacart (13.86M rows, 49.6%): interaction = min(5.0, 1 + ln(1 + purchases + reorders)).",
            "Amazon (14.08M rows, 50.4%): 1–5 star ratings with +10M ID offset (xxhash64) to avoid ID collisions.",
            "Combined via unionByName and hash-partitioned with repartition(16, 'user_id').",
        ],
        font_size=14,
    )
    add_footer(s3, 3)

    # ------------------------------------------------------------------
    # Slide 4: Spark Cluster Architecture & Live UI
    # ------------------------------------------------------------------
    s4 = prs.slides.add_slide(blank)
    add_header(s4, "3. Distributed Spark Cluster Setup", "1 Spark Master + scalable Workers (1 / 2 / 4) with shared /data storage")
    add_bullets(
        s4, Inches(0.6), Inches(1.3), Inches(12.1), Inches(1.15),
        "",
        [
            "Multi-node setup: 1 Spark Master (port 7077, Web UI 8080) + 1, 2, or 4 Workers (2 cores & 2 GB RAM each).",
            "Shared local /data mount (Docker Compose + local Standalone cluster) avoids heavy HDFS setup overhead.",
        ],
        font_size=13,
    )
    s4.shapes.add_picture(str(fig_dir / "spark_ui.jpg"), Inches(0.85), Inches(2.45), width=Inches(11.6))
    add_footer(s4, 4)

    # ------------------------------------------------------------------
    # Slide 5: CSV vs Parquet & Partition Balance
    # ------------------------------------------------------------------
    s5 = prs.slides.add_slide(blank)
    add_header(s5, "4. CSV vs. Parquet & Partition Load Balance", "Columnar storage gains and hash partitioning skew verification")
    s5.shapes.add_picture(str(fig_dir / "csv_vs_parquet.png"), Inches(0.45), Inches(1.4), width=Inches(6.3))
    s5.shapes.add_picture(str(fig_dir / "partition_balance.png"), Inches(6.9), Inches(1.4), width=Inches(6.0))
    add_bullets(
        s5, Inches(0.55), Inches(4.5), Inches(6.1), Inches(2.2),
        "Why Parquet Wins",
        [
            "4.41x smaller disk footprint (1,459.2 MB → 330.7 MB).",
            "16.17x faster analytical aggregation scan (9.76 s → 0.60 s).",
            "Column pruning skips unused columns + binary typed storage.",
        ],
        font_size=13,
    )
    add_bullets(
        s5, Inches(6.95), Inches(4.5), Inches(5.8), Inches(2.2),
        "No Data Skew Across Workers",
        [
            "Hash partitioning by user_id splits 27.94M rows evenly (~6.99M/split).",
            "Max/Min partition ratio = 1.004 (< 0.4% imbalance).",
            "Eliminates straggler tasks during distributed shuffles.",
        ],
        font_size=13,
    )
    add_footer(s5, 5)

    # ------------------------------------------------------------------
    # Slide 6: FP-Growth Market Basket Analysis
    # ------------------------------------------------------------------
    s6 = prs.slides.add_slide(blank)
    add_header(s6, "5. Market Basket Analysis (Spark MLlib FP-Growth)", "Frequent pattern mining across 3,346,083 Instacart shopping baskets")
    add_table(
        s6, Inches(0.55), Inches(1.45), Inches(4.9), Inches(2.3),
        ["minSup", "minConf", "Itemsets", "Rules", "Time (s)"],
        [
            ["0.015", "0.20", "69", "6", "50.6"],
            ["0.010", "0.20", "116", "11", "91.6"],
            ["0.005", "0.20", "328", "37", "230.9"],
            ["0.005", "0.30", "328", "5", "227.7"],
        ],
        font_size=11,
    )
    add_bullets(
        s6, Inches(0.55), Inches(4.0), Inches(4.9), Inches(2.9),
        "Supermarket Insights",
        [
            "Integer product_id baskets minimize JVM memory & shuffle size.",
            "Recipe pairs: Cilantro → Limes (lift 5.80) and Garlic → Yellow Onion (lift 5.72).",
            "Strong organic affinity: Organic berries & avocados cluster together.",
            "Top confidence: Organic Fuji Apple → Banana (37.8%).",
        ],
        font_size=13,
    )
    s6.shapes.add_picture(str(fig_dir / "fpgrowth_rules.png"), Inches(5.65), Inches(1.45), width=Inches(7.3))
    add_footer(s6, 6)

    # ------------------------------------------------------------------
    # Slide 7: ALS Collaborative Filtering
    # ------------------------------------------------------------------
    s7 = prs.slides.add_slide(blank)
    add_header(s7, "6. Personalized Recommendations (Spark MLlib ALS)", "Matrix factorization on 27.94M unified interactions (80% Train / 20% Test)")
    add_kpi_card(s7, Inches(0.55), Inches(1.45), Inches(2.5), Inches(1.3), "1.2386", "Overall Test RMSE\n(MAE = 0.8675)", NAVY)
    add_kpi_card(s7, Inches(3.2), Inches(1.45), Inches(2.5), Inches(1.3), "0.6562", "Instacart RMSE\n(Dense Repeat Buys)", TEAL)
    add_kpi_card(s7, Inches(0.55), Inches(2.95), Inches(2.5), Inches(1.3), "1.7828", "Amazon RMSE\n(Sparse 0-Core)", ORANGE)
    add_kpi_card(s7, Inches(3.2), Inches(2.95), Inches(2.5), Inches(1.3), "92.3 s", "ALS Training Time\n(22.35M rows, 2W)", NAVY)
    add_bullets(
        s7, Inches(0.55), Inches(4.5), Inches(5.15), Inches(2.3),
        "Model Configuration",
        [
            "rank=10, maxIter=10, regParam=0.1, nonnegative=True.",
            "coldStartStrategy='drop' evaluates 4.64M test pairs cleanly.",
            "Dense Instacart histories yield much lower error than sparse Amazon reviews.",
        ],
        font_size=13,
    )
    add_table(
        s7, Inches(6.0), Inches(1.45), Inches(6.8), Inches(5.2),
        ["User ID", "Rank", "Top-5 Unseen Product Recommendation", "Pred."],
        [
            ["31310", "#1", "Orange Energy Shots", "4.343"],
            ["31310", "#2", "Pure Zero", "3.954"],
            ["31310", "#3", "Resin IIPA", "3.765"],
            ["31310", "#4", "Bean Cheese XXL Burrito", "3.738"],
            ["31310", "#5", "Zero Peach Nutrient Enhanced Water", "3.725"],
            ["182401", "#1", "Orange Energy Shots", "4.509"],
            ["182401", "#2", "Pure Zero", "4.267"],
            ["182401", "#3", "Very Rare Blended Scotch Whisky", "4.132"],
            ["182401", "#4", "Resin IIPA", "4.080"],
            ["182401", "#5", "Chocolate Brownie Mochi", "4.036"],
        ],
        font_size=11,
    )
    add_footer(s7, 7)

    # ------------------------------------------------------------------
    # Slide 8: Distributed Speed-up Benchmarks
    # ------------------------------------------------------------------
    s8 = prs.slides.add_slide(blank)
    add_header(s8, "7. Distributed Performance & Speed-up Benchmarks", "Scaling across 1, 2, and 4 Spark workers (2 cores & 2 GB RAM per worker)")
    s8.shapes.add_picture(str(fig_dir / "speedup_benchmark.png"), Inches(2.05), Inches(1.22), height=Inches(3.7))
    add_table(
        s8, Inches(0.65), Inches(5.12), Inches(6.1), Inches(1.75),
        ["Workers", "Cores", "FP-Growth (s)", "ALS (s)", "Total (s)", "ALS Sp."],
        [
            ["1", "2", "87.7", "111.0", "198.7", "1.00x"],
            ["2", "4", "60.0", "74.6", "134.6", "1.49x"],
            ["4", "8", "75.4", "66.7", "142.1", "1.66x"],
        ],
        font_size=11,
    )
    add_bullets(
        s8, Inches(7.0), Inches(5.08), Inches(5.7), Inches(1.85),
        "Scaling Takeaways",
        [
            "1 → 2 workers cuts total runtime by 32% (1.48x speedup).",
            "ALS scales monotonically to 4 workers (1.66x faster).",
            "FP-Growth peaks at 2 workers due to single-host shuffle/I/O overhead (Amdahl's Law).",
        ],
        font_size=12,
    )
    add_footer(s8, 8)

    # ------------------------------------------------------------------
    # Slide 9: Conclusion & Q&A
    # ------------------------------------------------------------------
    s9 = prs.slides.add_slide(blank)
    add_header(s9, "8. Conclusion & Future Work", "Summary of achievements and next steps")
    add_bullets(
        s9, Inches(0.65), Inches(1.5), Inches(6.0), Inches(4.5),
        "Key Achievements",
        [
            "Built a complete Apache Spark pipeline over 1.43 GB real retail data.",
            "Parquet achieved 4.41x compression & 16.17x faster analytical scans.",
            "Hash partitioning by user_id prevented skew (max/min = 1.004).",
            "FP-Growth found clear grocery rules (lift up to 5.80) on 3.35M baskets.",
            "ALS trained on 27.94M interactions (Instacart RMSE = 0.6562).",
            "Measured real multi-worker speedups (up to 1.66x on ALS).",
        ],
        font_size=14,
    )
    add_bullets(
        s9, Inches(7.0), Inches(1.5), Inches(5.7), Inches(3.2),
        "Future Work",
        [
            "Implicit-feedback ALS (implicitPrefs=True) + popularity debiasing.",
            "Automated CrossValidator hyperparameter tuning.",
            "Multi-machine cloud deployment to eliminate single-host I/O contention.",
        ],
        font_size=14,
    )
    qa_box = s9.shapes.add_shape(MSO_SHAPE.ROUNDED_RECTANGLE, Inches(7.0), Inches(4.85), Inches(5.7), Inches(1.65))
    qa_box.fill.solid()
    qa_box.fill.fore_color.rgb = NAVY
    qa_box.line.fill.background()
    tf = qa_box.text_frame
    p1 = tf.paragraphs[0]
    p1.text = "Thank You!  —  Questions?"
    p1.font.size = Pt(22)
    p1.font.bold = True
    p1.font.color.rgb = WHITE
    p1.alignment = PP_ALIGN.CENTER
    p2 = tf.add_paragraph()
    p2.text = "Azizagha Majidov  •  Gaffar Dulkadir  •  Hüseyin Korkut"
    p2.font.size = Pt(12)
    p2.font.color.rgb = RGBColor(200, 220, 245)
    p2.alignment = PP_ALIGN.CENTER
    add_footer(s9, 9)

    prs.save(out_path)
    print(f"Presentation saved successfully to: {out_path} ({out_path.stat().st_size / 1024:.1f} KB)")


if __name__ == "__main__":
    main()
