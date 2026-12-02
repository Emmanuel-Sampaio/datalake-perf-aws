"""
Análise estatística dos resultados.

Lê results/results.csv (gerado por `python -m experiment.run collect`) e grava em
analysis/out/:
  - resumo_e1.csv, resumo_e2.csv, resumo_e3.csv  (média, desvio, n, IC 95%)
  - anova_e1.txt, anova_e2.txt, anova_e3.txt     (ANOVA + % da variação explicada)
  - figuras .png para o artigo
  - resultados.md                                 (tabelas prontas para o relatório)

Uso: python analysis/analyze.py [--csv results/results.csv] [--out analysis/out]
"""
import argparse
import os
import warnings

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import numpy as np  # noqa: E402
import pandas as pd  # noqa: E402
from scipy import stats  # noqa: E402
from scipy.optimize import curve_fit  # noqa: E402
import statsmodels.api as sm  # noqa: E402
from statsmodels.formula.api import ols  # noqa: E402
from statsmodels.stats.multicomp import pairwise_tukeyhsd  # noqa: E402

warnings.filterwarnings("ignore")

QUERIES = ["q1_filtro_data", "q2_agreg_zona", "q3_top_n", "q4_join", "q5_agreg_larga"]
INK, ACCENT, MUTED = "#14213D", "#1F5FA8", "#8A96A8"
plt.rcParams.update({"figure.dpi": 150, "font.size": 10, "axes.spines.top": False,
                     "axes.spines.right": False, "axes.edgecolor": MUTED,
                     "axes.titleweight": "bold", "axes.titlesize": 11})

LABELS = {
    "processing_s": "Tempo de processamento (s)",
    "glue_execution_s": "Tempo cobrado no Glue (s)",
    "startup_overhead_s": "Overhead de inicialização (s)",
    "out_gb": "Tamanho no S3 (GB)",
    "out_files": "Número de arquivos",
    "avg_file_mb": "Tamanho médio do arquivo (MB)",
    "athena_engine_s": "Tempo total das 5 consultas (s)",
    "athena_scanned_gb": "Bytes varridos nas 5 consultas (GB)",
    "q1_filtro_data_engine_s": "Tempo da consulta de filtro por data (s)",
    "q1_filtro_data_scanned_gb": "Bytes varridos no filtro por data (GB)",
    "cost_total_usd": "Custo por rodada (US$)",
    "throughput_mb_s": "Vazão (MB/s de entrada)",
}


# ----------------------------------------------------------------- preparo
def load(path):
    df = pd.read_csv(path)
    df = df[df["status"] == "ok"].copy()
    df["layout"] = df["fmt"] + "+" + df["codec"]
    df["compressed"] = np.where(df["codec"] == "none", "sem", "com")
    df["executors"] = df["workers"] - 1
    df["out_gb"] = df["out_bytes"] / 1e9
    df["avg_file_mb"] = df["out_bytes"] / df["out_files"].clip(lower=1) / 1e6
    df["throughput_mb_s"] = df["input_bytes"] / df["processing_s"] / 1e6
    eng = [f"{q}_engine_ms" for q in QUERIES]
    scn = [f"{q}_scanned_bytes" for q in QUERIES]
    if set(eng) <= set(df.columns):
        df["athena_engine_s"] = df[eng].sum(axis=1, min_count=5) / 1000
        df["athena_scanned_gb"] = df[scn].sum(axis=1, min_count=5) / 1e9
        df["q1_filtro_data_engine_s"] = df["q1_filtro_data_engine_ms"] / 1000
        df["q1_filtro_data_scanned_gb"] = df["q1_filtro_data_scanned_bytes"] / 1e9
    return df


def ci95(x):
    x = pd.Series(x).dropna()
    if len(x) < 2:
        return np.nan
    return stats.t.ppf(0.975, len(x) - 1) * x.std(ddof=1) / np.sqrt(len(x))


def summarize(df, by, metrics):
    rows = []
    for key, g in df.groupby(by, sort=False):
        key = key if isinstance(key, tuple) else (key,)
        row = dict(zip(by, key))
        row["n"] = len(g)
        for m in metrics:
            if m in g:
                row[f"{m}_media"] = g[m].mean()
                row[f"{m}_dp"] = g[m].std(ddof=1)
                row[f"{m}_ic95"] = ci95(g[m])
        rows.append(row)
    return pd.DataFrame(rows)


def anova(df, response, formula_rhs, title):
    d = df.dropna(subset=[response])
    model = ols(f"{response} ~ {formula_rhs}", data=d).fit()
    tab = sm.stats.anova_lm(model, typ=2)
    tab["pct_variacao"] = 100 * tab["sum_sq"] / tab["sum_sq"].sum()
    resid_p = stats.shapiro(model.resid)[1] if 3 <= len(model.resid) <= 5000 else np.nan
    text = (f"\n=== {title}: {response} ~ {formula_rhs}\n"
            f"{tab.round(4).to_string()}\n"
            f"R² = {model.rsquared:.3f} | Shapiro-Wilk dos resíduos p = {resid_p:.3g}\n")
    return text, tab


# ----------------------------------------------------------------- gráficos
def bar_ci(summary, cat, metric, path, title, sort=True, color=ACCENT):
    s = summary.dropna(subset=[f"{metric}_media"])
    if sort:
        s = s.sort_values(f"{metric}_media")
    fig, ax = plt.subplots(figsize=(7, 0.35 * len(s) + 1.2))
    ax.barh(s[cat], s[f"{metric}_media"], xerr=s[f"{metric}_ic95"], color=color,
            ecolor=INK, capsize=3, height=0.6)
    ax.set_xlabel(LABELS.get(metric, metric) + "  (média ± IC 95%)")
    ax.set_title(title, loc="left")
    fig.tight_layout()
    fig.savefig(path)
    plt.close(fig)


def heatmap(summary, rows, cols, metric, path, title, row_order, col_order, fmt="{:.1f}"):
    piv = summary.pivot(index=rows, columns=cols, values=f"{metric}_media")
    piv = piv.reindex(index=[r for r in row_order if r in piv.index],
                      columns=[c for c in col_order if c in piv.columns])
    fig, ax = plt.subplots(figsize=(5.5, 3.6))
    im = ax.imshow(piv.values, cmap="Blues", aspect="auto")
    ax.set_xticks(range(len(piv.columns)), piv.columns)
    ax.set_yticks(range(len(piv.index)), piv.index)
    ax.set_xlabel("Tamanho de arquivo")
    ax.set_ylabel("Particionamento")
    vmax = np.nanmax(piv.values)
    for i in range(piv.shape[0]):
        for j in range(piv.shape[1]):
            v = piv.values[i, j]
            if not np.isnan(v):
                ax.text(j, i, fmt.format(v), ha="center", va="center",
                        color="white" if v > 0.6 * vmax else INK, fontsize=9)
    ax.set_title(title + "\n" + LABELS.get(metric, metric), loc="left")
    fig.colorbar(im, ax=ax, shrink=0.8)
    fig.tight_layout()
    fig.savefig(path)
    plt.close(fig)


def amdahl(n, p):
    return 1.0 / ((1 - p) + p / n)


def pareto(points):
    """Índices dos pontos não dominados (menor x e menor y)."""
    idx = []
    for i, (x, y) in enumerate(points):
        if not any((x2 <= x and y2 <= y) and (x2 < x or y2 < y) for x2, y2 in points):
            idx.append(i)
    return idx


# ----------------------------------------------------------------- experimentos
def analyze_e1(df, out, md, log):
    e = df[df["exp"] == "e1"]
    if e.empty:
        return
    metrics = ["processing_s", "glue_execution_s", "out_gb", "out_files",
               "athena_engine_s", "athena_scanned_gb", "cost_total_usd"]
    s = summarize(e, ["layout", "fmt", "codec"], metrics)
    s.to_csv(f"{out}/resumo_e1.csv", index=False)
    for m, t in [("processing_s", "E1 · Tempo de ETL por formato e compressão"),
                 ("out_gb", "E1 · Tamanho armazenado"),
                 ("athena_engine_s", "E1 · Tempo das consultas no Athena"),
                 ("athena_scanned_gb", "E1 · Dados varridos pelo Athena"),
                 ("cost_total_usd", "E1 · Custo por rodada (ETL + consultas)")]:
        bar_ci(s, "layout", m, f"{out}/e1_{m}.png", t)

    # custo x desempenho: tempo de consulta vs bytes varridos, com fronteira de Pareto
    pts = list(zip(s["athena_engine_s_media"], s["athena_scanned_gb_media"]))
    front = set(pareto(pts))
    fig, ax = plt.subplots(figsize=(6.5, 4.2))
    for i, r in s.reset_index(drop=True).iterrows():
        c = ACCENT if i in front else MUTED
        ax.scatter(r["athena_engine_s_media"], r["athena_scanned_gb_media"], color=c, s=40, zorder=3)
        ax.annotate(r["layout"], (r["athena_engine_s_media"], r["athena_scanned_gb_media"]),
                    fontsize=7, xytext=(4, 3), textcoords="offset points")
    ax.set_xscale("log")
    ax.set_yscale("log")
    ax.set_xlabel(LABELS["athena_engine_s"] + " — escala log")
    ax.set_ylabel(LABELS["athena_scanned_gb"] + " (∝ custo) — log")
    ax.set_title("E1 · Desempenho × custo das consultas (azul = fronteira de Pareto)", loc="left")
    fig.tight_layout()
    fig.savefig(f"{out}/e1_pareto.png")
    plt.close(fig)

    txt = ""
    for resp in ["processing_s", "out_gb", "athena_engine_s", "athena_scanned_gb"]:
        t, _ = anova(e, resp, "C(fmt) * C(compressed)", "E1 (formato × compressão sim/não)")
        txt += t
        t, _ = anova(e, resp, "C(layout)", "E1 (layout, fator único)")
        txt += t
        tk = pairwise_tukeyhsd(e[resp], e["layout"])
        txt += f"\nTukey HSD ({resp}):\n{tk.summary()}\n"
    open(f"{out}/anova_e1.txt", "w").write(txt)

    cols = ["layout", "n", "processing_s_media", "out_gb_media", "athena_engine_s_media",
            "athena_scanned_gb_media", "cost_total_usd_media"]
    md.append("## E1 – Formato × compressão\n")
    md.append(s[cols].sort_values("athena_scanned_gb_media").round(3).to_markdown(index=False))
    log("E1 ok")


def analyze_e2(df, out, md, log):
    e = df[df["exp"] == "e2"]
    if e.empty:
        return
    metrics = ["processing_s", "out_files", "avg_file_mb", "athena_engine_s",
               "athena_scanned_gb", "q1_filtro_data_engine_s", "q1_filtro_data_scanned_gb",
               "cost_total_usd"]
    s = summarize(e, ["partition", "size"], metrics)
    s.to_csv(f"{out}/resumo_e2.csv", index=False)
    po, so = ["none", "month", "day", "zone"], ["small", "medium", "large"]
    heatmap(s, "partition", "size", "athena_engine_s", f"{out}/e2_athena_tempo.png", "E2", po, so)
    heatmap(s, "partition", "size", "processing_s", f"{out}/e2_etl_tempo.png", "E2", po, so)
    heatmap(s, "partition", "size", "out_files", f"{out}/e2_arquivos.png", "E2", po, so, "{:.0f}")
    heatmap(s, "partition", "size", "q1_filtro_data_scanned_gb", f"{out}/e2_filtro_bytes.png",
            "E2", po, so, "{:.3f}")
    txt = ""
    for resp in ["processing_s", "athena_engine_s", "athena_scanned_gb", "q1_filtro_data_engine_s"]:
        t, _ = anova(e, resp, "C(partition) * C(size)", "E2 (partição × tamanho de arquivo)")
        txt += t
    open(f"{out}/anova_e2.txt", "w").write(txt)
    cols = ["partition", "size", "n", "out_files_media", "avg_file_mb_media", "processing_s_media",
            "athena_engine_s_media", "q1_filtro_data_scanned_gb_media"]
    md.append("\n## E2 – Particionamento × tamanho de arquivo\n")
    md.append(s[cols].round(3).to_markdown(index=False))
    log("E2 ok")


def analyze_e3(df, out, md, log):
    e = df[df["exp"] == "e3"]
    if e.empty:
        return
    metrics = ["processing_s", "glue_execution_s", "startup_overhead_s", "throughput_mb_s",
               "cost_total_usd"]
    s = summarize(e, ["volume", "workers", "executors"], metrics)
    rows, fits = [], []
    fig, ax = plt.subplots(figsize=(6, 4))
    for i, vol in enumerate(["3m", "12m", "24m"]):
        g = s[s["volume"] == vol].sort_values("executors")
        if g.empty or 1 not in set(g["executors"]):
            continue
        base = g.loc[g["executors"] == 1, "processing_s_media"].iloc[0]
        g = g.assign(speedup=base / g["processing_s_media"])
        g = g.assign(eficiencia=g["speedup"] / g["executors"])
        rows.append(g)
        try:
            (p,), _ = curve_fit(amdahl, g["executors"], g["speedup"], p0=[0.8], bounds=(0, 1))
        except Exception:
            p = np.nan
        fits.append({"volume": vol, "p_paralelo_amdahl": p,
                     "speedup_max_teorico": 1 / (1 - p) if p < 1 else np.inf})
        shade = [MUTED, ACCENT, INK][i]
        ax.plot(g["executors"], g["speedup"], "o-", color=shade, label=f"{vol} (medido)")
        if not np.isnan(p):
            n = np.linspace(1, g["executors"].max(), 50)
            ax.plot(n, amdahl(n, p), "--", color=shade, alpha=0.6, label=f"{vol} Amdahl p={p:.2f}")
    if rows:
        ex = pd.concat(rows)["executors"].max()
        ax.plot([1, ex], [1, ex], ":", color=MUTED, label="ideal (linear)")
    ax.set_xlabel("Executores Spark (workers G.1X − 1)")
    ax.set_ylabel("Speedup relativo a 1 executor")
    ax.set_title("E3 · Escalabilidade do job no Glue", loc="left")
    ax.legend(fontsize=7, frameon=False)
    fig.tight_layout()
    fig.savefig(f"{out}/e3_speedup.png")
    plt.close(fig)
    s2 = pd.concat(rows) if rows else s
    s2.to_csv(f"{out}/resumo_e3.csv", index=False)
    fits = pd.DataFrame(fits)
    fits.to_csv(f"{out}/e3_amdahl.csv", index=False)

    txt = ""
    for resp in ["processing_s", "glue_execution_s"]:
        t, _ = anova(e.assign(log_resp=np.log(e[resp])), "log_resp",
                     "C(workers) * C(volume)", f"E3 (log de {resp})")
        txt += t
    open(f"{out}/anova_e3.txt", "w").write(txt)
    md.append("\n## E3 – Escalabilidade (workers × volume)\n")
    cols = [c for c in ["volume", "workers", "executors", "n", "processing_s_media",
                        "startup_overhead_s_media", "speedup", "eficiencia",
                        "cost_total_usd_media"] if c in s2.columns]
    md.append(s2[cols].round(3).to_markdown(index=False))
    if not fits.empty:
        md.append("\nAjuste da Lei de Amdahl:\n")
        md.append(fits.round(3).to_markdown(index=False))
    log("E3 ok")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--csv", default="results/results.csv")
    ap.add_argument("--out", default="analysis/out")
    a = ap.parse_args()
    os.makedirs(a.out, exist_ok=True)
    df = load(a.csv)
    md = ["# Resultados (gerado por analysis/analyze.py)\n",
          f"Rodadas válidas: {len(df)} | gasto medido: US$ {df['cost_total_usd'].sum():.2f}\n"]
    analyze_e1(df, a.out, md, print)
    analyze_e2(df, a.out, md, print)
    analyze_e3(df, a.out, md, print)
    open(f"{a.out}/resultados.md", "w").write("\n".join(md) + "\n")
    print(f"Saídas em {a.out}/")


if __name__ == "__main__":
    main()
