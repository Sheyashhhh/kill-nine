"""Draws chart.png from results/chaos.json. Every dot is 100 edits."""
import json
from pathlib import Path
import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

HERE = Path(__file__).parent
INK, RED, PAPER = "#141214", "#b3120c", "#c8a8ff"
RUNS = {"early": "Saves its place first, then the data", "late": "Saves the data first, its place now and then", "exact": "Saves both together"}
PER, TALL = 100, 8                                             # edits per dot, dots per column
plt.rcParams.update({"font.family": ["Segoe UI", "Arial", "DejaVu Sans"], "text.color": INK})

data = json.loads((HERE / "results/chaos.json").read_text())
total, kills = data["events"], data["runs"]["exact"]["kills"]
whole = round(total / PER)

fig = plt.figure(figsize=(12, 7), facecolor=PAPER)
fig.text(.05, .865, f"Killed {kills} times each. Only one got it right", size=32, weight="bold")
fig.text(.05, .795, f"{total:,} live Wikipedia edits, three ways of saving them. Each dot is {PER} edits", size=19)

ax = fig.add_axes([.05, .03, .9, .7])
ax.set_axis_off()
ax.set_aspect("equal")
for row, (run, name) in enumerate(RUNS.items()):
    r, top = data["runs"][run], -row * 17.5
    lost, twice = round(r["missing"] / PER), round(r["repeated"] / PER)
    def dots(start, stop, **look):
        ax.scatter([i // TALL for i in range(start, stop)], [top - i % TALL for i in range(start, stop)], **look)
    dots(0, whole - lost, s=21, color=INK, linewidth=0)
    dots(whole - lost, whole, s=15, facecolor="none", edgecolor=INK, linewidth=1)     # holes where edits should be
    dots(whole, whole + twice, s=21, color=RED, linewidth=0)
    said = ", ".join(t for t in (f"{r['repeated']:,} saved twice" if r["repeated"] else "", f"{r['missing']:,} lost" if r["missing"] else "") if t)
    ax.text(-.5, top + 2.6, name, size=20)
    ax.text(whole / TALL + 23.5, top + 2.6, said or "0 saved twice, 0 lost", size=20, weight="bold", ha="right")
ax.set_xlim(-.5, whole / TALL + 23.5)
ax.set_ylim(-43, 6)

fig.savefig(HERE / "chart.png", dpi=200)
