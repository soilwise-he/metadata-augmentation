"""Figures for results_report.md. Reads the keyword-extractor output from the DB (POSTGRES_* in the repo-root .env).
Needs matplotlib, which is not in ../.venv: `.venv/bin/pip install matplotlib` before running, uninstall afterwards."""
import os, json, collections as C
import psycopg2, numpy as np
import matplotlib; matplotlib.use("Agg")
import matplotlib.pyplot as plt
from dotenv import load_dotenv
ROOT = "/home/li422/repos/isric/metadata-augmentation"; OUT = f"{ROOT}/keyword-extractor/report_figures"
load_dotenv(f"{ROOT}/.env")
c = psycopg2.connect(host=os.environ["POSTGRES_HOST"], port=os.environ["POSTGRES_PORT"], dbname=os.environ["POSTGRES_DB"], user=os.environ["POSTGRES_USER"], password=os.environ["POSTGRES_PASSWORD"], connect_timeout=10)
cur = c.cursor()
cur.execute("""select r.identifier, coalesce(length(trim(r.title)),0), coalesce(length(trim(r.abstract)),0)
 from metadata.records r join metadata.augment_status s on s.record_id=r.identifier and s.process='keyword-extractor'""")
R = cur.fetchall()
cur.execute("select record_id, value from metadata.augments where process='keyword-extractor'"); KW = cur.fetchall()
n = C.Counter(r for r, _ in KW); N = np.array([n[r[0]] for r in R])

TXT, TXT2, GRID, BLUE, GRAY = "#191919", "#666666", "#e6e6e6", "#257de0", "#bdbdbd"
plt.rcParams.update({"font.size": 10, "text.color": TXT, "axes.labelcolor": TXT2, "xtick.color": TXT2, "ytick.color": TXT2,
    "axes.edgecolor": GRID, "axes.spines.top": False, "axes.spines.right": False, "axes.titlesize": 12, "axes.titleweight": "bold",
    "axes.titlelocation": "left", "figure.facecolor": "white", "savefig.dpi": 150, "savefig.bbox": "tight"})

def titles(ax, title, sub):
    ax.set_title(title, pad=24)
    ax.text(0, 1.03, sub, transform=ax.transAxes, color=TXT2, fontsize=9, va="bottom")

# 1. distribution
cnt = np.bincount(N, minlength=16)
fig, ax = plt.subplots(figsize=(8, 4))
ax.bar(range(16), cnt, width=0.8, color=[GRAY if k == 0 else BLUE for k in range(16)], edgecolor="white", linewidth=1)
ax.set_xticks(range(16)); ax.set_xlabel("Keywords per record"); ax.set_ylabel("Records")
ax.yaxis.grid(True, color=GRID, linewidth=0.8); ax.set_axisbelow(True)
ax.yaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda v, _: f"{v:,.0f}"))
titles(ax, f"Keywords per record (n = {len(N):,} records)",
       f"mean {N.mean():.2f} · median {np.median(N):.0f} · {cnt[0]:,} records ({cnt[0]/len(N):.1%}) without keywords (grey)")
for k in (0, 10):
    ax.annotate(f"{cnt[k]:,}", (k, cnt[k]), ha="center", va="bottom", xytext=(0, 2), textcoords="offset points", fontsize=8, color=TXT)
ax.axvline(10.5, color=TXT2, linestyle=(0, (3, 3)), linewidth=1)
ax.text(10.7, cnt.max()*0.95, "prompt limit: 10\n(> 10 = shared labels)", fontsize=8, color=TXT2, va="top")
fig.savefig(f"{OUT}/keywords_per_record_distribution.png"); plt.close(fig)

# 2. box plot by text length
def grp(a):
    if a == 0: return 0
    return 1 if a <= 300 else 2 if a <= 1000 else 3 if a <= 2000 else 4
names = ["Title only", "Abstract\n1–300 chars", "Abstract\n301–1,000", "Abstract\n1,001–2,000", "Abstract\n> 2,000"]
G = [[] for _ in names]
for r, k in zip(R, N): G[grp(r[2])].append(k)
G = [np.array(g) for g in G]
fig, ax = plt.subplots(figsize=(8, 4.4))
ax.boxplot(G, widths=0.5, patch_artist=True, showmeans=True, whis=(5, 95), showfliers=False,
    boxprops=dict(facecolor="#cce3fd", edgecolor=BLUE, linewidth=1.2), medianprops=dict(color="#0e3d7e", linewidth=2),
    whiskerprops=dict(color=BLUE, linewidth=1), capprops=dict(color=BLUE, linewidth=1),
    meanprops=dict(marker="D", markerfacecolor="white", markeredgecolor="#0e3d7e", markersize=6))
ax.set_xticks(range(1, 6), [f"{nm}\nn = {len(g):,}\n{(g==0).mean():.1%} empty" for nm, g in zip(names, G)], fontsize=8.5)
ax.set_ylabel("Keywords per record"); ax.set_ylim(-0.5, 15.5); ax.set_yticks(range(0, 16, 3))
ax.yaxis.grid(True, color=GRID, linewidth=0.8); ax.set_axisbelow(True)
titles(ax, "Keywords per record by available text",
       "box = quartiles · dark bar = median · ◇ = mean · whiskers = 5th–95th percentile")
fig.savefig(f"{OUT}/keywords_by_text_length.png"); plt.close(fig)

print("ok")
