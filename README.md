# Desempenho de um data lake na AWS: formato, compressão, particionamento e paralelismo

Trabalho final de Avaliação de Desempenho de Sistemas de Computação.
O código cria a infraestrutura, roda o experimento com repetições e controle de
custo, e gera as tabelas, a ANOVA e os gráficos do artigo. Você só executa os
comandos abaixo, na ordem.

**Custo estimado:** cerca de US$ 26 no total (Glue ≈ US$ 21, Athena ≈ US$ 5, S3 centavos).
**Travas de custo:** o runner para sozinho antes de passar de **US$ 45** de gasto
medido; o Athena recusa consultas que varreriam mais de 60 GB; as saídas do lake
são apagadas logo após cada medição (e expiram em 2 dias, por segurança); e você
recebe um e-mail se o gasto do mês passar de US$ 25, US$ 40 ou a previsão passar de US$ 50.

---

## 0. Preparação (uma vez, ~15 min)

1. **Conta AWS** com os créditos. Tudo roda na região `us-east-1`.
2. **No seu computador:** Python 3.10+ e [AWS CLI v2](https://docs.aws.amazon.com/cli/latest/userguide/getting-started-install.html).
   Docker Desktop só se quiser usar o Airflow (opcional).
   No Windows, rode os arquivos `.sh` pelo **WSL** ou **Git Bash**; os comandos `python` funcionam em qualquer terminal.
3. **Chave de acesso:** no console da AWS, abra **IAM → Users → Create user**, nome
   `tcc-runner`, **Attach policies directly → AdministratorAccess**. Depois, no usuário,
   **Security credentials → Create access key → Command Line Interface (CLI)** e copie as duas chaves.
4. Configure e teste:

```bash
aws configure                 # cole as chaves; region: us-east-1; output: json
aws sts get-caller-identity   # deve mostrar o número da sua conta
```

5. Prepare o projeto:

```bash
cd datalake-perf
python -m venv .venv
source .venv/bin/activate          # Windows (PowerShell): .venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

## 1. Infraestrutura (~3 min, grátis)

```bash
bash scripts/01_setup.sh seu-email@exemplo.com
```

Cria bucket S3, papel IAM, banco do Glue, job `datalake-perf-etl`, workgroup do
Athena e o alerta de orçamento. **Confirme o e-mail** "AWS Notification - Subscription Confirmation".

## 2. Dataset (~5–15 min, grátis)

```bash
bash scripts/02_download_data.sh
```

Copia 24 meses do NYC Yellow Taxi (jan/2023–dez/2024, ~1,3 GB em Parquet, ~80 milhões
de viagens) e a tabela de zonas do site da TLC para o S3. Termina com "24 objetos".
Se a sua internet for lenta, rode o mesmo script no **AWS CloudShell** (ícone `>_` no
console; *Actions → Upload file* para enviar o script).

## 3. Teste de fumaça (~15 min, < US$ 0,20)

```bash
python -m experiment.run run --exp smoke
python -m experiment.run status
```

Roda 4 combinações com 1 mês de dados, cobrindo CSV, JSON, Parquet, ORC e os três
tipos de partição. **Se aparecer `[ERRO]`, me mande a saída do terminal antes de seguir.**

## 4. Experimento completo (~12 h de máquina ligada, ~US$ 26)

Veja a estimativa e depois rode um experimento por vez (cada comando pode ser
interrompido e repetido: ele retoma de onde parou, sem pagar de novo):

```bash
python -m experiment.run estimate --exp e1 e2 e3
python -m experiment.run run --exp e1 --parallel 2    # ~5 h
python -m experiment.run run --exp e2 --parallel 2    # ~4,5 h
python -m experiment.run run --exp e3 --parallel 2    # ~2 h
python -m experiment.run status                       # progresso e gasto a qualquer momento
```

Deixe o computador sem suspender (macOS: prefixe com `caffeinate -i`; Windows:
*Energia → Nunca suspender*). Se uma rodada falhar, rode o mesmo comando de novo.

### Execução acelerada (a usada neste trabalho, ~2–3 h)

O job aceita até 6 execuções simultâneas (`MaxConcurrentRuns: 6`). Rodando os três
experimentos ao mesmo tempo, um por terminal, com 3 repetições:

```bash
python -m experiment.run run --exp e1 --parallel 2 --reps 3    # terminal 1
python -m experiment.run run --exp e2 --parallel 2 --reps 3    # terminal 2
python -m experiment.run run --exp e3 --parallel 2 --reps 3    # terminal 3
```

Rodar depois os mesmos comandos sem `--reps 3` completa a 4ª e a 5ª repetição.

### Windows

- Use o **cmd** para os comandos `python` e `aws`. Ative o ambiente com `.venv\Scripts\activate.bat`.
- Rode os scripts `.sh` no **AWS CloudShell**, que já tem a AWS configurada: *Actions → Upload file* com
  o zip do projeto, depois `unzip -o datalake-perf.zip && cd datalake-perf && export AWS_REGION=us-east-1`.
- No Windows, **Ctrl+C não interrompe o runner** enquanto ele espera o Glue. Para parar, feche a janela do
  terminal; para retomar, rode o mesmo comando em um terminal novo.
- Se trocar algum arquivo `.py` com um experimento rodando, reinicie aquele terminal: o código é carregado
  só quando o comando começa.

### Alternativa: pelo Airflow (orquestração da proposta)

```bash
bash scripts/03_airflow.sh        # mostra usuário e senha; UI em http://localhost:8080
```

Na UI, abra a DAG `datalake_perf`, clique em **Trigger DAG w/ config** e use
`{"experiments": ["smoke"]}` (depois `["e1"]`, `["e2"]`, `["e3"]`). O Airflow local
roda uma rodada por vez, então leva o dobro do tempo do CLI com `--parallel 2`.
Os dois caminhos gravam os mesmos registros, então dá para misturar: por exemplo,
rodar o smoke pelo Airflow (para o print da DAG no artigo) e o resto pelo CLI.
Para parar: `docker rm -f datalake-airflow`.

## 5. Resultados e análise (~1 min)

```bash
python -m experiment.run collect --out results/results.csv
python analysis/analyze.py
```

Em `analysis/out/` ficam os resumos com IC 95%, as ANOVAs (com % da variação
explicada por fator), o ajuste da Lei de Amdahl, os gráficos e `resultados.md`.
**Me envie `results/results.csv`** para eu escrever a seção de resultados e discussão.

## 6. Limpeza (no fim, obrigatório)

```bash
bash scripts/99_teardown.sh
```

Depois apague a chave de acesso em **IAM → Users → tcc-runner → Security credentials**.

---

## O que é medido

| Experimento | Fatores (níveis) | Fixos | Rodadas |
|---|---|---|---|
| **E1** formato × compressão | CSV/JSON (none, gzip); Parquet (none, snappy, gzip, zstd); ORC (none, snappy, zlib, zstd) | 12 meses, sem partição, 2 workers | 12 × 5 = 60 |
| **E2** particionamento × tamanho de arquivo | partição (nenhuma, mês, dia, zona) × arquivos (small = 50 mil linhas, medium = 500 mil, large = sem limite) | Parquet+Snappy, 12 meses, 2 workers | 12 × 5 = 60 |
| **E3** escalabilidade | workers G.1X (2, 5, 10) × volume (3, 12, 24 meses) | Parquet+Snappy, sem consultas | 9 × 5 = 45 |

Cada rodada registra: tempo de processamento medido dentro do job, tempo cobrado e
overhead de inicialização do Glue, bytes de entrada e saída, nº de arquivos, e, em E1
e E2, tempo de execução, fila, planejamento e bytes varridos de 5 consultas no Athena
(filtro por data, agregação por zona, top-N, JOIN com zonas, agregação larga), além do
custo em US$. A ordem das rodadas é aleatória (semente fixa) dentro de cada experimento.

## Mudanças em relação à proposta (para citar no artigo)

- **Volumes:** 3, 12 e 24 meses de dados reais (≈ 0,15 / 0,6 / 1,2 GB em Parquet de
  entrada; a saída em JSON sem compressão pode passar de 20 GB), em vez de 10/50/100 GB
  replicados, para caber em US$ 70 de crédito.
- **Entrada:** os arquivos brutos são o Parquet publicado pela TLC (não CSV).
- **Planejamento:** em vez de um fatorial único com 6 fatores, três experimentos
  fatoriais completos menores (E1, E2, E3), que respondem às hipóteses H1–H4 com
  muito menos rodadas.
- **Tamanho de arquivo:** controlado por linhas por arquivo; o tamanho real em MB é medido.
- **Orquestração:** Airflow local (Docker) em vez do MWAA, que cobra por hora mesmo ocioso;
  o mesmo código também roda por linha de comando.

## Estrutura

```
infra/template.yaml        CloudFormation (S3, IAM, Glue, Athena, orçamento)
glue/etl_job.py            job PySpark parametrizado (roda no Glue e localmente)
experiment/config.py       preços, volumes, planos, consultas, estimativa de custo
experiment/core.py         uma rodada: Glue → métricas → Athena → custo → limpeza
experiment/run.py          linha de comando (plan, estimate, run, status, collect)
dags/datalake_perf_dag.py  DAG do Airflow com tarefas mapeadas por rodada
analysis/analyze.py        IC 95%, ANOVA, Tukey, speedup, Amdahl, gráficos
scripts/                   setup, download, Airflow e remoção
tests/                     teste local do ETL (Spark), do runner (AWS simulada) e da análise
```

Preços usados (us-east-1): Glue US$ 0,44 por DPU-hora, cobrança por segundo com
mínimo de 1 minuto; Athena US$ 5 por TB varrido, mínimo de 10 MB por consulta.
Fontes: [AWS Glue pricing](https://aws.amazon.com/glue/pricing/),
[Amazon Athena pricing](https://aws.amazon.com/athena/pricing/),
[NYC TLC Trip Record Data](https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page).
