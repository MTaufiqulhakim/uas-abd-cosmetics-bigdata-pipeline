from pathlib import Path
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
import matplotlib.ticker as mtick
import matplotlib.dates as mdates
import matplotlib.image as mpimg
import numpy as np
import pandas as pd
import seaborn as sns

BASE_DIR = Path(__file__).resolve().parent.parent
DATA_DIR = BASE_DIR / "data" / "output"
CHARTS_DIR = BASE_DIR / "viz" / "charts"
SCREENSHOTS_DIR = BASE_DIR / "docs" / "screenshots"

CHARTS_DIR.mkdir(parents=True, exist_ok=True)
SCREENSHOTS_DIR.mkdir(parents=True, exist_ok=True)

# Gaya visual konsisten & profesional untuk laporan PDF dan slide
plt.rcParams.update({
    "text.parse_math": False,
    "font.family": "DejaVu Sans",
    "axes.edgecolor": "#CBD5E1",
    "axes.linewidth": 0.9,
    "axes.titlesize": 12.5,
    "axes.titleweight": "bold",
    "axes.labelsize": 10.5,
    "xtick.labelsize": 9.5,
    "ytick.labelsize": 9.5,
    "figure.facecolor": "white",
    "axes.facecolor": "white",
    "grid.color": "#E2E8F0",
    "grid.linestyle": "--",
    "grid.alpha": 0.8,
})

NAVY = "#1B365D"
TEAL = "#0D9488"
CORAL = "#E05A47"
AMBER = "#D97706"
SLATE = "#475569"
LIGHT_BLUE = "#3B82F6"


def fmt_usd(val):
    if val >= 1_000_000:
        return f"${val / 1_000_000:.2f}M"
    if val >= 1_000:
        return f"${val / 1_000:.1f}K"
    return f"${val:.0f}"


def plot_pb1():
    funnel_df = pd.read_csv(DATA_DIR / "pb1_funnel_bulanan.csv")
    conv_df = pd.read_csv(DATA_DIR / "pb1_konversi_bulanan.csv")
    tot = conv_df[conv_df["periode"] == "TOTAL"].iloc[0]
    okt = conv_df[conv_df["periode"] == "2019-10"].iloc[0]
    nov = conv_df[conv_df["periode"] == "2019-11"].iloc[0]

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(14.5, 6.0), gridspec_kw={"width_ratios": [1.05, 1.15]})

    # --- Panel Kiri: Funnel Berbasis Sesi (Total Okt-Nov 2019) ---
    stages = ["View\n(Melihat Produk)", "Cart\n(Tambah Keranjang)", "Purchase\n(Pembelian)"]
    values = [tot["view_sessions"], tot["cart_sessions"], tot["purchase_sessions"]]
    colors = [NAVY, LIGHT_BLUE, TEAL]
    y_pos = np.arange(len(stages))[::-1]

    bars = ax1.barh(y_pos, values, height=0.55, color=colors, edgecolor="none")
    ax1.set_yticks(y_pos)
    ax1.set_yticklabels(stages, fontweight="bold")
    ax1.set_xlabel("Jumlah Sesi Unik (Unique Sessions)")
    ax1.set_title("A. Funnel Konversi Berbasis Sesi (Okt–Nov 2019)")
    ax1.xaxis.set_major_formatter(mtick.FuncFormatter(lambda x, _: f"{x/1e6:.1f}M" if x >= 1e6 else f"{x/1e3:.0f}K"))
    ax1.set_xlim(0, max(values) * 1.32)
    ax1.grid(axis="x")
    ax1.spines["top"].set_visible(False)
    ax1.spines["right"].set_visible(False)

    pct_labels = [
        f"{int(values[0]):,} sesi\n(100,0% baseline)",
        f"{int(values[1]):,} sesi\n({tot['session_view_to_cart_pct']:.2f}% dari View)",
        f"{int(values[2]):,} sesi\n({tot['session_cart_to_purchase_pct']:.2f}% dari Cart)",
    ]
    for bar, lbl in zip(bars, pct_labels):
        ax1.text(bar.get_width() + max(values) * 0.02, bar.get_y() + bar.get_height() / 2,
                 lbl, va="center", ha="left", fontsize=9.2, fontweight="bold", color="#1E293B")

    # Callout box drop-off terbesar
    ax1.text(
        0.97, 0.14,
        f"DROP-OFF TERBESAR: Cart → Purchase\n"
        f"• Cart Abandonment Rate : {tot['session_cart_abandonment_pct']:.2f}%\n"
        f"• AOV per Sesi Beli     : ${tot['avg_order_value_usd']:.2f}\n"
        f"• Total Pendapatan      : ${tot['total_revenue']:,.2f}",
        transform=ax1.transAxes, ha="right", va="bottom", fontsize=9.0,
        bbox=dict(boxstyle="round,pad=0.55", facecolor="#FEF2F2", edgecolor=CORAL, linewidth=1.2),
        color="#7F1D1D",
    )

    # --- Panel Kanan: Grouped Bar Chart Okt vs Nov 2019 ---
    event_order = ["view", "cart", "remove_from_cart", "purchase"]
    event_labels = ["View", "Cart", "Remove\nfrom Cart", "Purchase"]
    okt_vals = [funnel_df[(funnel_df["event_month"] == "2019-10") & (funnel_df["event_type"] == e)]["total_events"].values[0] for e in event_order]
    nov_vals = [funnel_df[(funnel_df["event_month"] == "2019-11") & (funnel_df["event_type"] == e)]["total_events"].values[0] for e in event_order]

    x = np.arange(len(event_order))
    w = 0.36
    b1 = ax2.bar(x - w / 2, okt_vals, width=w, label=f"Oktober 2019 (Rev: {fmt_usd(okt['total_revenue'])})", color=NAVY)
    b2 = ax2.bar(x + w / 2, nov_vals, width=w, label=f"November 2019 (Rev: {fmt_usd(nov['total_revenue'])})", color=TEAL)

    ax2.set_xticks(x)
    ax2.set_xticklabels(event_labels, fontweight="bold")
    ax2.set_ylabel("Jumlah Event")
    ax2.set_title("B. Perbandingan Event Funnel: Oktober vs November 2019")
    ax2.yaxis.set_major_formatter(mtick.FuncFormatter(lambda y, _: f"{y/1e6:.1f}M" if y >= 1e6 else f"{y/1e3:.0f}K"))
    ax2.set_ylim(0, max(nov_vals) * 1.24)
    ax2.grid(axis="y")
    ax2.spines["top"].set_visible(False)
    ax2.spines["right"].set_visible(False)
    ax2.legend(loc="upper right", frameon=True, facecolor="white", edgecolor="#CBD5E1")

    for i, (ov, nv) in enumerate(zip(okt_vals, nov_vals)):
        growth = (nv - ov) / ov * 100
        ax2.text(x[i] - w / 2, ov + max(nov_vals) * 0.015, f"{ov/1e6:.2f}M" if ov >= 1e6 else f"{ov/1e3:.0f}K",
                 ha="center", va="bottom", fontsize=8.3, color=NAVY, fontweight="bold")
        ax2.text(x[i] + w / 2, nv + max(nov_vals) * 0.015, f"{nv/1e6:.2f}M" if nv >= 1e6 else f"{nv/1e3:.0f}K",
                 ha="center", va="bottom", fontsize=8.3, color=TEAL, fontweight="bold")
        ax2.text(x[i], max(ov, nv) + max(nov_vals) * 0.085, f"({growth:+.1f}%)",
                 ha="center", va="bottom", fontsize=8.8, fontweight="bold",
                 color=CORAL if event_order[i] == "remove_from_cart" else "#0F766E")

    fig.suptitle("PB-1: Analisis Funnel Konversi Pelanggan & Perbandingan Bulanan (Spark SQL)",
                 fontsize=14, fontweight="bold", color=NAVY, y=0.98)
    plt.tight_layout(rect=[0, 0, 1, 0.94])
    out = CHARTS_DIR / "01_pb1_funnel_dan_bulanan.png"
    fig.savefig(out, dpi=300)
    plt.close(fig)
    print(f"[OK] {out}")
    return out


def plot_pb2_brands():
    df = pd.read_csv(DATA_DIR / "pb2_top_brands.csv")
    unknown_row = df[df["brand"] == "unknown"].iloc[0]
    named = df[df["brand"] != "unknown"].head(15).copy()
    named = named.iloc[::-1]  # Agar peringkat #1 berada di paling atas

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(15.0, 7.0), gridspec_kw={"width_ratios": [1.25, 1.0]})

    # --- Panel Kiri: Horizontal Bar Top 15 Brand berdasarkan Pendapatan ---
    colors = [CORAL if b == "strong" else NAVY for b in named["brand"]]
    bars = ax1.barh(named["brand"], named["total_revenue"], color=colors, height=0.68)
    ax1.set_title("A. Top 15 Brand Bernama berdasarkan Pendapatan (USD)")
    ax1.set_xlabel("Total Pendapatan (USD)")
    ax1.xaxis.set_major_formatter(mtick.FuncFormatter(lambda x, _: f"${x/1e3:.0f}K"))
    ax1.set_xlim(0, named["total_revenue"].max() * 1.28)
    ax1.grid(axis="x")
    ax1.spines["top"].set_visible(False)
    ax1.spines["right"].set_visible(False)

    for bar, (_, r) in zip(bars, named.iterrows()):
        suffix = "  ★ High-Ticket ($186/item)" if r["brand"] == "strong" else ""
        ax1.text(
            bar.get_width() + 2000,
            bar.get_y() + bar.get_height() / 2,
            f"${r['total_revenue']:,.0f} ({r['revenue_share_pct']:.2f}%){suffix}",
            va="center", ha="left", fontsize=8.5,
            fontweight="bold" if r["brand"] in ("runail", "strong") else "normal",
            color=CORAL if r["brand"] == "strong" else "#1E293B",
        )

    ax1.text(
        0.97, 0.04,
        f"Catatan Transparansi:\n"
        f"Brand 'unknown' (41,72% data mentah)\n"
        f"menyumbang ${unknown_row['total_revenue']:,.0f} ({unknown_row['revenue_share_pct']:.2f}%)\n"
        f"dan dipisah agar skala Top 15 terbaca jelas.",
        transform=ax1.transAxes, ha="right", va="bottom", fontsize=8.5,
        bbox=dict(boxstyle="round,pad=0.45", facecolor="#F8FAFC", edgecolor="#94A3B8"),
        color=SLATE,
    )

    # --- Panel Kanan: Efisiensi Konversi (View->Purchase % & Avg Item Price) ---
    conv_colors = [TEAL if v >= 15 else (CORAL if v < 5 else AMBER) for v in named["view_to_purchase_pct"]]
    bars2 = ax2.barh(named["brand"], named["view_to_purchase_pct"], color=conv_colors, height=0.68)
    ax2.set_title("B. Efisiensi Konversi (View → Purchase %) & Harga Rata-Rata")
    ax2.set_xlabel("View-to-Purchase Conversion Rate (%)")
    ax2.set_xlim(0, named["view_to_purchase_pct"].max() * 1.38)
    ax2.grid(axis="x")
    ax2.spines["top"].set_visible(False)
    ax2.spines["right"].set_visible(False)
    ax2.tick_params(axis="y", labelleft=False)

    for bar, (_, r) in zip(bars2, named.iterrows()):
        ax2.text(
            bar.get_width() + 0.4,
            bar.get_y() + bar.get_height() / 2,
            f"{r['view_to_purchase_pct']:.2f}%  (Avg ${r['avg_item_price']:.2f})",
            va="center", ha="left", fontsize=8.5, color="#1E293B",
            fontweight="bold" if r["brand"] in ("bpw.style", "runail", "strong") else "normal",
        )

    fig.suptitle("PB-2: Kontribusi Pendapatan & Efisiensi Konversi Top 15 Brand (Spark DataFrame API)",
                 fontsize=14, fontweight="bold", color=NAVY, y=0.98)
    plt.tight_layout(rect=[0, 0, 1, 0.94])
    out = CHARTS_DIR / "02_pb2_top15_brand.png"
    fig.savefig(out, dpi=300)
    plt.close(fig)
    print(f"[OK] {out}")
    return out


def plot_pb2_categories():
    cat_df = pd.read_csv(DATA_DIR / "pb2_top_category_ids.csv", dtype={"category_id": str}).head(15).copy()
    main_df = pd.read_csv(DATA_DIR / "pb2_main_category.csv")

    cat_df["label"] = cat_df.apply(
        lambda r: f"...{r['category_id'][-6:]}\n({r['category_code_label'].split('.')[-1]})"
        if r["category_code_label"] != "uncategorized"
        else f"...{r['category_id'][-6:]}",
        axis=1,
    )
    cat_df["cum_share_pct"] = cat_df["revenue_share_pct"].cumsum()

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(15.0, 6.2), gridspec_kw={"width_ratios": [1.45, 0.85]})

    # --- Panel Kiri: Pareto Chart Top 15 category_id ---
    x = np.arange(len(cat_df))
    bar_colors = [CORAL if p >= 30 else NAVY for p in cat_df["avg_item_price"]]
    ax1.bar(x, cat_df["total_revenue"], color=bar_colors, width=0.68, alpha=0.92, label="Pendapatan per Kategori")
    ax1.set_xticks(x)
    ax1.set_xticklabels(cat_df["label"], rotation=45, ha="right", fontsize=8.3)
    ax1.set_ylabel("Total Pendapatan (USD)", color=NAVY, fontweight="bold")
    ax1.yaxis.set_major_formatter(mtick.FuncFormatter(lambda y, _: f"${y/1e3:.0f}K"))
    ax1.set_ylim(0, cat_df["total_revenue"].max() * 1.18)
    ax1.grid(axis="y")
    ax1.spines["top"].set_visible(False)

    ax1_r = ax1.twinx()
    ax1_r.plot(x, cat_df["cum_share_pct"], color=AMBER, marker="o", linewidth=2.2, markersize=5.5,
               label="Kumulatif % terhadap Total Pendapatan")
    ax1_r.set_ylabel("Kontribusi Kumulatif (% Total Revenue $2,74M)", color=AMBER, fontweight="bold")
    ax1_r.set_ylim(0, cat_df["cum_share_pct"].max() * 1.25)
    ax1_r.yaxis.set_major_formatter(mtick.PercentFormatter())
    ax1_r.spines["top"].set_visible(False)

    for idx in [0, 1, 6, 14]:
        # Latar putih tipis agar 6.5% & 12.1% kontras di atas batang gelap
        bbox = (
            dict(boxstyle="round,pad=0.18", facecolor="white", edgecolor="#FDE68A", alpha=0.92, linewidth=0.7)
            if idx in (0, 1) else None
        )
        ax1_r.text(
            idx, cat_df["cum_share_pct"].iloc[idx] + 1.4,
            f"{cat_df['cum_share_pct'].iloc[idx]:.1f}%",
            ha="center", va="bottom", fontsize=8.3, fontweight="bold", color="#B45309",
            bbox=bbox,
        )

    ax1.set_title("A. Pareto Top 15 Category ID (0% Null, 499 Kategori Unik)")
    ax1.text(
        0.98, 0.40,
        "Batang merah = kategori high-ticket\n(avg item price ≥ $30):\n"
        "• ...255120 : $92,74/item\n"
        "• ...586771 : appliances.vacuum ($34,54)\n"
        "• ...717646 : $37,78/item\n"
        f"Top 15 menyumbang {cat_df['cum_share_pct'].iloc[-1]:.1f}% total revenue.",
        transform=ax1.transAxes, ha="right", va="center", fontsize=8.3,
        bbox=dict(boxstyle="round,pad=0.45", facecolor="#FFFBEB", edgecolor=AMBER),
        color="#78350F",
    )

    # --- Panel Kanan: Breakdown main_category yang Terisi ---
    known_cat = main_df[(main_df["main_category"] != "uncategorized") & (main_df["total_revenue"] > 0)].iloc[::-1]
    uncat_row = main_df[main_df["main_category"] == "uncategorized"].iloc[0]

    bars_m = ax2.barh(known_cat["main_category"], known_cat["total_revenue"], color=TEAL, height=0.58)
    ax2.set_title("B. Pendapatan Kategori Berlabel (category_code)")
    ax2.set_xlabel("Total Pendapatan (USD)")
    ax2.xaxis.set_major_formatter(mtick.FuncFormatter(lambda x, _: f"${x/1e3:.0f}K"))
    ax2.set_xlim(0, known_cat["total_revenue"].max() * 1.42)
    ax2.grid(axis="x")
    ax2.spines["top"].set_visible(False)
    ax2.spines["right"].set_visible(False)

    for bar, (_, r) in zip(bars_m, known_cat.iterrows()):
        ax2.text(
            bar.get_width() + 900,
            bar.get_y() + bar.get_height() / 2,
            f"${r['total_revenue']:,.0f}\n(Conv {r['view_to_purchase_pct']:.1f}%)",
            va="center", ha="left", fontsize=8.5, color="#1E293B",
        )

    ax2.text(
        0.96, 0.05,
        f"Catatan Audit:\n"
        f"98,36% baris memiliki category_code\n"
        f"kosong ('uncategorized') dengan total\n"
        f"${uncat_row['total_revenue']:,.0f} ({uncat_row['revenue_share_pct']:.1f}% revenue).",
        transform=ax2.transAxes, ha="right", va="bottom", fontsize=8.3,
        bbox=dict(boxstyle="round,pad=0.45", facecolor="#F8FAFC", edgecolor="#94A3B8"),
        color=SLATE,
    )

    fig.suptitle("PB-2: Analisis Pareto Kategori Produk (category_id & main_category)",
                 fontsize=14, fontweight="bold", color=NAVY, y=0.98)
    plt.tight_layout(rect=[0, 0, 1, 0.94])
    out = CHARTS_DIR / "03_pb2_pareto_kategori.png"
    fig.savefig(out, dpi=300)
    plt.close(fig)
    print(f"[OK] {out}")
    return out


def plot_pb3_heatmap():
    hm_df = pd.read_csv(DATA_DIR / "pb3_heatmap_hari_jam.csv")
    jam_df = pd.read_csv(DATA_DIR / "pb3_per_jam.csv")
    hari_df = pd.read_csv(DATA_DIR / "pb3_per_hari.csv").sort_values("day_order")

    day_order_names = hari_df["day_name"].tolist()
    pivot = hm_df.pivot(index="day_name", columns="event_hour", values="total_revenue").reindex(day_order_names)
    pivot_k = pivot / 1_000.0  # dalam ribuan USD ($K)

    fig = plt.figure(figsize=(15.0, 8.2))
    gs = fig.add_gridspec(2, 2, height_ratios=[1.25, 1.0], width_ratios=[3.2, 1.0], hspace=0.35, wspace=0.14)

    ax_hm = fig.add_subplot(gs[0, 0])
    ax_day = fig.add_subplot(gs[0, 1])
    ax_hr = fig.add_subplot(gs[1, :])

    # --- Heatmap Hari x Jam ---
    sns.heatmap(
        pivot_k, ax=ax_hm, cmap="YlGnBu", linewidths=0.4, linecolor="white",
        cbar_kws={"label": "Pendapatan (Ribu USD / $K)", "pad": 0.02},
        annot=True, fmt=".0f", annot_kws={"size": 7.5},
    )
    ax_hm.set_title("A. Heatmap Pendapatan Belanja: Hari × Jam (UTC, dalam Ribu USD)")
    ax_hm.set_xlabel("Jam (UTC 00–23)")
    ax_hm.set_ylabel("")

    # --- Bar Total per Hari (Senin–Minggu) ---
    day_colors = [CORAL if d in ("Kamis", "Jumat") else NAVY for d in hari_df["day_name"]]
    y_idx = np.arange(len(hari_df))
    bars_d = ax_day.barh(y_idx, hari_df["total_revenue"] / 1e3, color=day_colors, height=0.65)
    ax_day.set_yticks(y_idx)
    ax_day.set_yticklabels(hari_df["day_name"])
    ax_day.invert_yaxis()
    ax_day.set_xlabel("Pendapatan ($K)")
    ax_day.set_title("B. Total per Hari")
    ax_day.set_xlim(0, (hari_df["total_revenue"].max() / 1e3) * 1.32)
    ax_day.grid(axis="x")
    ax_day.spines["top"].set_visible(False)
    ax_day.spines["right"].set_visible(False)
    for bar, (_, r) in zip(bars_d, hari_df.iterrows()):
        ax_day.text(bar.get_width() + 8, bar.get_y() + bar.get_height() / 2,
                    f"${r['total_revenue']/1e3:.0f}K", va="center", ha="left", fontsize=8.5,
                    fontweight="bold" if r["day_name"] in ("Kamis", "Jumat") else "normal")

    # --- Grafik Bawah: Pendapatan vs Total Event per Jam (UTC 00-23) ---
    ax_hr.bar(jam_df["event_hour"], jam_df["total_revenue"] / 1e3, color=TEAL, alpha=0.82, width=0.65,
              label="Pendapatan per Jam ($K)")
    ax_hr.set_xticks(range(24))
    ax_hr.set_xticklabels([f"{h:02d}:00" for h in range(24)], rotation=45, ha="right", fontsize=8.5)
    ax_hr.set_ylabel("Pendapatan (Ribu USD / $K)", color=TEAL, fontweight="bold")
    ax_hr.set_xlabel("Jam (UTC)")
    ax_hr.set_ylim(0, (jam_df["total_revenue"].max() / 1e3) * 1.25)
    ax_hr.grid(axis="y")
    ax_hr.spines["top"].set_visible(False)

    ax_hr2 = ax_hr.twinx()
    ax_hr2.plot(jam_df["event_hour"], jam_df["total_events"] / 1e3, color=CORAL, marker="o", linewidth=2.2,
                markersize=5, label="Total Event Aktivitas (Ribu)")
    ax_hr2.set_ylabel("Total Event (Ribu)", color=CORAL, fontweight="bold")
    ax_hr2.set_ylim(0, (jam_df["total_events"].max() / 1e3) * 1.25)
    ax_hr2.spines["top"].set_visible(False)

    # Anotasi 2 puncak jam
    ax_hr.annotate(
        "Puncak Revenue: 11:00 UTC\n($191,1K | 37.491 transaksi)",
        xy=(11, 191.15), xytext=(6.2, 212),
        arrowprops=dict(arrowstyle="->", color=NAVY, lw=1.3),
        fontsize=8.8, fontweight="bold", color=NAVY,
        bbox=dict(boxstyle="round,pad=0.35", facecolor="#EFF6FF", edgecolor=NAVY),
    )
    ax_hr2.annotate(
        "Puncak Traffic: 19:00 UTC\n(539,8K event | $161,3K)",
        xy=(19, 539.84), xytext=(15.5, 600),
        arrowprops=dict(arrowstyle="->", color=CORAL, lw=1.3),
        fontsize=8.8, fontweight="bold", color="#991B1B",
        bbox=dict(boxstyle="round,pad=0.35", facecolor="#FEF2F2", edgecolor=CORAL),
    )

    h1, l1 = ax_hr.get_legend_handles_labels()
    h2, l2 = ax_hr2.get_legend_handles_labels()
    ax_hr.legend(h1 + h2, l1 + l2, loc="upper left", frameon=True, facecolor="white")
    ax_hr.set_title("C. Pola Aktivitas & Pendapatan per Jam (00–23 UTC): Dua Gelombang Belanja")

    fig.suptitle("PB-3: Analisis Puncak Aktivitas Belanja per Hari & per Jam (UTC)",
                 fontsize=14, fontweight="bold", color=NAVY, y=0.98)
    out = CHARTS_DIR / "04_pb3_heatmap_hari_jam.png"
    fig.savefig(out, dpi=300, bbox_inches="tight")
    plt.close(fig)
    print(f"[OK] {out}")
    return out


def plot_pb3_daily_trend():
    df = pd.read_csv(DATA_DIR / "pb3_tren_harian.csv")
    df["event_date"] = pd.to_datetime(df["event_date"])
    df = df.sort_values("event_date")

    avg_okt = df[df["event_month"] == "2019-10"]["total_revenue"].mean()
    avg_nov = df[df["event_month"] == "2019-11"]["total_revenue"].mean()

    fig, (ax1, ax2) = plt.subplots(2, 1, figsize=(14.5, 7.2), sharex=True, gridspec_kw={"height_ratios": [2.2, 1.0]})

    # --- Panel Atas: Pendapatan Harian ---
    ax1.fill_between(df["event_date"], df["total_revenue"] / 1e3, color=NAVY, alpha=0.12)
    ax1.plot(df["event_date"], df["total_revenue"] / 1e3, color=NAVY, linewidth=2.2, marker="o", markersize=3.8,
             label="Pendapatan Harian ($K)")

    okt_dates = df[df["event_month"] == "2019-10"]["event_date"]
    nov_dates = df[df["event_month"] == "2019-11"]["event_date"]
    ax1.hlines(avg_okt / 1e3, okt_dates.min(), okt_dates.max(), colors=SLATE, linestyles="--", linewidth=1.4,
               label=f"Rata-rata Okt: ${avg_okt/1e3:.1f}K/hari")
    ax1.hlines(avg_nov / 1e3, nov_dates.min(), nov_dates.max(), colors=TEAL, linestyles="--", linewidth=1.4,
               label=f"Rata-rata Nov: ${avg_nov/1e3:.1f}K/hari (+{(avg_nov-avg_okt)/avg_okt*100:.1f}%)")

    # Sorot 4 tanggal lonjakan utama
    peaks = [
        ("2019-11-08", "8 Nov (Jum)\nEarly 11.11\n$83,5K", (-75, 10)),
        ("2019-11-22", "22 Nov (Jum)\nPre-Black Friday\n$102,9K (#1)", (-108, -2)),
        ("2019-11-24", "24 Nov (Min)\n$88,0K (#2)", (14, 14)),
        ("2019-11-29", "29 Nov (Jum)\nBlack Friday\n$78,2K", (12, -10)),
    ]
    for d_str, label, offset in peaks:
        row = df[df["event_date"] == pd.Timestamp(d_str)].iloc[0]
        ax1.scatter(row["event_date"], row["total_revenue"] / 1e3, color=CORAL, s=65, zorder=5)
        ax1.annotate(
            label,
            xy=(row["event_date"], row["total_revenue"] / 1e3),
            xytext=offset, textcoords="offset points",
            arrowprops=dict(arrowstyle="->", color=CORAL, lw=1.3),
            fontsize=8.3, fontweight="bold", color="#991B1B",
            bbox=dict(boxstyle="round,pad=0.3", facecolor="#FEF2F2", edgecolor=CORAL),
        )

    ax1.axvline(pd.Timestamp("2019-11-01"), color="#94A3B8", linestyle=":", linewidth=1.2)
    ax1.set_ylabel("Pendapatan Harian ($K)", fontweight="bold")
    ax1.set_ylim(0, (df["total_revenue"].max() / 1e3) * 1.22)
    ax1.set_xlim(df["event_date"].min() - pd.Timedelta(days=1), df["event_date"].max() + pd.Timedelta(days=7))
    ax1.grid(True)
    ax1.spines["top"].set_visible(False)
    ax1.spines["right"].set_visible(False)
    ax1.legend(loc="upper left", frameon=True, facecolor="white")
    ax1.set_title("A. Tren Pendapatan Harian (1 Okt – 30 Nov 2019) & Deteksi Lonjakan Promo November")

    # --- Panel Bawah: Volume Transaksi (Purchase Count) Harian ---
    bar_c = [CORAL if m == "2019-11" and p >= 15000 else (TEAL if m == "2019-11" else LIGHT_BLUE)
             for m, p in zip(df["event_month"], df["purchase_count"])]
    ax2.bar(df["event_date"], df["purchase_count"] / 1e3, color=bar_c, width=0.75, alpha=0.88)
    ax2.set_ylabel("Transaksi (Ribu)", fontweight="bold")
    ax2.set_xlabel("Tanggal (UTC)")
    ax2.grid(axis="y")
    ax2.spines["top"].set_visible(False)
    ax2.spines["right"].set_visible(False)
    ax2.xaxis.set_major_locator(mdates.DayLocator(interval=5))
    ax2.xaxis.set_major_formatter(mdates.DateFormatter("%d %b"))
    ax2.set_title("B. Volume Pembelian (Purchase) Harian — Merah: Hari Promo >15.000 Transaksi")

    fig.suptitle("PB-3: Tren Harian & Deteksi Lonjakan Black Friday (Oktober–November 2019)",
                 fontsize=14, fontweight="bold", color=NAVY, y=0.98)
    plt.tight_layout(rect=[0, 0, 1, 0.94])
    out = CHARTS_DIR / "05_pb3_tren_harian_blackfriday.png"
    fig.savefig(out, dpi=300)
    plt.close(fig)
    print(f"[OK] {out}")
    return out


def plot_pb3_streaming_cassandra():
    csv_path = DATA_DIR / "pb3_streaming_cassandra.csv"
    if not csv_path.exists():
        print(f"[SKIP] {csv_path} belum ada. Jalankan ekspor Cassandra COPY dulu untuk membuat grafik 06.")
        return None

    df = pd.read_csv(csv_path)
    df["waktu_mulai"] = pd.to_datetime(df["waktu_mulai"], utc=True, errors="coerce")
    df["jumlah"] = pd.to_numeric(df["jumlah"], errors="coerce")
    df["total"] = pd.to_numeric(df["total"], errors="coerce")
    df = df.dropna(subset=["waktu_mulai", "jumlah", "total"])

    # Agregasi per menit lintas seluruh kategori
    per_min = (
        df.groupby("waktu_mulai", as_index=False)
        .agg(total_event=("jumlah", "sum"), total_nilai=("total", "sum"))
        .sort_values("waktu_mulai")
    )
    per_min["rolling_15m"] = per_min["total_nilai"].rolling(15, min_periods=1).mean()

    # Top 10 kategori (di luar unknown) dari hasil streaming Cassandra
    top_cat = (
        df[df["kategori"] != "unknown"]
        .groupby("kategori", as_index=False)
        .agg(total_event=("jumlah", "sum"), total_nilai=("total", "sum"))
        .sort_values("total_nilai", ascending=False)
        .head(10)
        .iloc[::-1]
    )

    fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(15.0, 5.8), gridspec_kw={"width_ratios": [1.45, 1.0]})

    # --- Panel Kiri: Time-series Tumbling Window 1 Menit ---
    ax1.plot(per_min["waktu_mulai"], per_min["total_nilai"], color=LIGHT_BLUE, alpha=0.45, linewidth=0.9,
             label="Total Nilai per Menit (1-Min Tumbling Window)")
    ax1.plot(per_min["waktu_mulai"], per_min["rolling_15m"], color=NAVY, linewidth=2.2,
             label="Moving Average 15 Menit")
    ax1.set_title("A. Pemantauan Nilai Event per Menit — Black Friday (2019-11-29 UTC)")
    ax1.set_xlabel("Waktu (UTC) — Sumber: Cassandra uas.ringkasan_per_menit")
    ax1.set_ylabel("Total Nilai Event per Menit (USD)", fontweight="bold")
    ax1.xaxis.set_major_formatter(mdates.DateFormatter("%H:%M"))
    ax1.yaxis.set_major_formatter(mtick.FuncFormatter(lambda y, _: f"${y:,.0f}"))
    ax1.grid(True)
    ax1.spines["top"].set_visible(False)
    ax1.spines["right"].set_visible(False)
    ax1.legend(loc="upper left", frameon=True, facecolor="white")

    peak_row = per_min.loc[per_min["total_nilai"].idxmax()]
    ax1.scatter(peak_row["waktu_mulai"], peak_row["total_nilai"], color=CORAL, s=55, zorder=5)
    ax1.annotate(
        f"Puncak: {peak_row['waktu_mulai'].strftime('%H:%M')} UTC\n"
        f"${peak_row['total_nilai']:,.0f} ({int(peak_row['total_event'])} event/mnt)",
        xy=(peak_row["waktu_mulai"], peak_row["total_nilai"]),
        xytext=(-130, -15), textcoords="offset points",
        arrowprops=dict(arrowstyle="->", color=CORAL, lw=1.2),
        fontsize=8.5, fontweight="bold", color="#991B1B",
        bbox=dict(boxstyle="round,pad=0.35", facecolor="#FEF2F2", edgecolor=CORAL),
    )

    # --- Panel Kanan: Top 10 Brand di Cassandra ---
    bars = ax2.barh(top_cat["kategori"], top_cat["total_nilai"], color=TEAL, height=0.65)
    ax2.set_title("B. Top 10 Brand Stream Black Friday (Cassandra)")
    ax2.set_xlabel("Akumulasi Nilai Event Stream (USD)")
    ax2.xaxis.set_major_formatter(mtick.FuncFormatter(lambda x, _: f"${x/1e3:.0f}K"))
    ax2.set_xlim(0, top_cat["total_nilai"].max() * 1.28)
    ax2.grid(axis="x")
    ax2.spines["top"].set_visible(False)
    ax2.spines["right"].set_visible(False)

    for bar, (_, r) in zip(bars, top_cat.iterrows()):
        ax2.text(bar.get_width() + top_cat["total_nilai"].max() * 0.02,
                 bar.get_y() + bar.get_height() / 2,
                 f"${r['total_nilai']:,.0f} ({int(r['total_event']):,})",
                 va="center", ha="left", fontsize=8.4, color="#1E293B")

    fig.suptitle(
        f"PB-3 (Jalur Bonus Streaming): Ringkasan Real-Time Kafka → Spark → Cassandra ({len(df):,} Baris Unik)",
        fontsize=13.5, fontweight="bold", color=NAVY, y=0.98,
    )
    plt.tight_layout(rect=[0, 0, 1, 0.94])
    out = CHARTS_DIR / "06_pb3_streaming_cassandra.png"
    fig.savefig(out, dpi=300)
    plt.close(fig)
    print(f"[OK] {out}")
    return out


def build_summary_collage(paths):
    fig, axes = plt.subplots(2, 2, figsize=(20, 11.5))
    for ax, p in zip(axes.flat, paths):
        img = mpimg.imread(p)
        ax.imshow(img)
        ax.axis("off")

    fig.suptitle(
        "Ringkasan Visualisasi Utama UAS Analisis Big Data — PB-1, PB-2, & PB-3 (REES46 Cosmetics, 8,26 Juta Event Bersih)",
        fontsize=16, fontweight="bold", color=NAVY, y=0.99,
    )
    plt.tight_layout(rect=[0, 0, 1, 0.97])
    out = SCREENSHOTS_DIR / "09_charts_pb1_pb2_pb3.png"
    fig.savefig(out, dpi=220)
    plt.close(fig)
    print(f"[OK] Bukti checklist #9 : {out}")


def main():
    print("=" * 65)
    print("MEMBUAT GRAFIK VISUALISASI (PB-1, PB-2, PB-3 + CASSANDRA)")
    print("=" * 65)
    p1 = plot_pb1()
    p2 = plot_pb2_brands()
    plot_pb2_categories()
    p4 = plot_pb3_heatmap()
    p5 = plot_pb3_daily_trend()
    plot_pb3_streaming_cassandra()
    build_summary_collage([p1, p2, p4, p5])
    print("=" * 65)
    print(f"SELESAI! Cek hasil di {CHARTS_DIR} dan {SCREENSHOTS_DIR}")
    print("=" * 65)


if __name__ == "__main__":
    main()