# lakehouse_stocks_cvm

Lakehouse de ações da B3 no Databricks: junta os dados abertos da CVM (balanços, resultados, composição do
capital, cadastro das companhias) com as cotações diárias do Yahoo Finance e calcula fundamentos e múltiplos
de valuation (P/L, P/VP, EV/EBIT, dividend yield) por empresa e por dia, desde 2010.

```
CVM, Yahoo ──► coletores (GitHub Actions) ──► landing ──► bronze ──► silver ──► gold ──► dashboard
                                              (Volumes)   (Lakeflow Spark Declarative Pipelines)
```

* **Plataforma:** Databricks Free Edition (serverless), Unity Catalog, Declarative Automation Bundles.
* **Ambientes:** `dev` (homologação) e `prod`, um catálogo cada; o código vai do `dev` ao `prod` com aprovação.
* **Automação:** coleta e atualização agendadas, CI (lint, testes, `bundle validate`) e CD no GitHub Actions.
* **Qualidade:** expectations no pipeline, verificações pós-atualização e 30 testes das regras.

## Estrutura

```
databricks.yml                bundle: alvos dev e prod e variáveis
resources/                    schemas, Volumes, pipeline e dashboard (criados no deploy)
src/lakehouse_stocks_cvm/     roda fora do Databricks: coletores, run-pipeline, check-lakehouse
src/pipelines/lakehouse_etl/  roda no Databricks: bronze/, silver/, gold/ e regras/ (funções puras)
src/dashboards/               layout do dashboard AI/BI
tests/                        pytest: coletores, verificações, regras da silver e da gold
.github/workflows/            testes.yml (CI), deploy.yml (CD), atualizacao.yml (dados)
```

## Primeiros passos

1. Instale o [uv](https://docs.astral.sh/uv/getting-started/installation/) e o
   [Databricks CLI](https://docs.databricks.com/dev-tools/cli/install), e rode `uv sync` (instala também o
   Databricks Connect, usado pelos testes com Spark).
2. Autentique o CLI no workspace: `databricks auth login --host <url do workspace>`.
3. Crie os catálogos uma única vez (veja [Organização no Unity Catalog](#organização-no-unity-catalog)).
4. No dia a dia, não é preciso rodar deploy: mudanças entram por pull request e o
   [CI/CD](#cicd) implanta. Os comandos à mão estão em [Comandos à mão](#comandos-à-mão).

## Organização no Unity Catalog

Os nomes seguem `catálogo.schema.objeto`:

| Nível | Separa | Valores |
|---|---|---|
| Catálogo | Ambiente | `dev`, `prod` |
| Schema | Camada | `landing`, `bronze`, `silver`, `gold` |
| Objeto | Fonte (landing/bronze), entidade (silver) ou assunto de negócio (gold) | `prod.landing.cvm`, `prod.bronze.cvm_dfp_bpa_con`, `prod.silver.cvm_demonstracoes`, `prod.gold.indicadores_empresa` |

Os schemas e Volumes são criados pelo bundle (`resources/`). Os catálogos `dev` e `prod` são
criados uma única vez, fora do bundle, para que um `bundle destroy` nunca apague um ambiente.
Na Free Edition isso precisa ser feito por SQL (a API/CLI exige um storage location):

```sql
CREATE CATALOG IF NOT EXISTS dev;
CREATE CATALOG IF NOT EXISTS prod;
```

### Ambientes

| | `dev` (homologação) | `prod` |
|---|---|---|
| Para quê | ver cada versão do código rodando com os dados reais antes de valer | o que se consome (dashboard, consultas) |
| Código chega | sozinho, a cada merge no `master` (workflow Deploy) | pelo mesmo workflow, depois da sua aprovação no GitHub |
| Dados | lê a landing do `prod` (só leitura); não coleta nada | coleta agendada (cotações nos dias úteis, CVM aos sábados) |
| Pipeline roda | logo após cada deploy, seguido do `check-lakehouse` | na atualização agendada |

* O código é promovido (dev → prod); os dados, não: cada ambiente tem suas tabelas bronze/silver/gold,
  calculadas pelo próprio pipeline a partir da mesma landing.
* A landing é uma só, a do `prod` (`landing_catalog` no `databricks.yml`). Um erro no código novo só afeta as
  tabelas do `dev`, nunca os arquivos crus nem as tabelas do `prod`. O schema `dev.landing` existe, mas não é usado.
* Cada ambiente tem seu pipeline (`lakehouse_etl_dev`, `lakehouse_etl_prod`) e seu dashboard.
* A Free Edition só deixa **um pipeline rodar por vez** no workspace. Se o do outro ambiente estiver rodando,
  o `run-pipeline` espera e tenta de novo a cada minuto (até 60 min), em vez de falhar.

O target `dev` não usa `mode: development`, porque esse modo prefixa os schemas com o usuário
(`dev_gabriel_camba_landing`). Os comportamentos de desenvolvimento (agendamentos pausados,
pipelines em modo development) são ligados por `presets` no `databricks.yml`.

## Coleta de dados (fora do Databricks)

A Free Edition bloqueia acesso à internet a partir do Databricks. Por isso a coleta roda
**fora** dele (no GitHub Actions, ou na máquina local): os scripts baixam os dados
e enviam os arquivos crus para o Volume de landing de cada fonte. Daí em diante o processamento é no Databricks.

```
CVM (dados.cvm.gov.br) ──► uv run ingest-cvm      ──► /Volumes/prod/landing/cvm/
Yahoo (yfinance)       ──► uv run ingest-yfinance ──► /Volumes/prod/landing/yfinance/
```

Os coletores gravam sempre na landing do `prod`, que os dois ambientes leem (veja [Ambientes](#ambientes)).

Os schemas e Volumes são criados pelo deploy do bundle; num workspace novo, faça o primeiro deploy do `prod` antes da primeira coleta.

| Comando | O que faz |
|---|---|
| `uv run ingest-cvm` | Cadastro de companhias + DFP, ITR, FCA e FRE do ano anterior e do atual |
| `uv run ingest-cvm --datasets dfp itr --years 2010-2026` | Carga histórica |
| `uv run ingest-yfinance daily` | Cotações diárias dos últimos 7 dias de todos os tickers do FCA |
| `uv run ingest-yfinance daily --start 2010-01-01` | Histórico diário completo |
| `uv run ingest-yfinance intraday --interval 15m` | Barras de 15 min do dia |

Opções comuns: `--tickers PETR4 VALE3`, `--workers 8`, `--force`, `-v`. Veja `--help`.

* A lista de tickers vem do FCA da CVM (`valor_mobiliario`): ações e units ativas na B3.
* Os ZIPs da CVM são extraídos e cada CSV vai para `<conjunto>/<tabela>/ano=<ano>/` no Volume `cvm`,
  com a versão (Last-Modified da CVM) no nome. Reexecutar não reenvia o que não mudou.
* Os CSVs da CVM usam `;` e codificação latin-1 e são enviados compactados (`.csv.gz`, ~30x menores),
  porque o gargalo é o upload da conexão local. O Spark lê `.csv.gz` direto. Cotações vão em JSON Lines.
* Os envios são paralelos (`--workers`, padrão 4). Referência: DFP+ITR+FCA+FRE de 2025–2026 em ~1,5 min.
* Autenticação: a mesma do Databricks CLI (perfil padrão), ou `DATABRICKS_HOST` + `DATABRICKS_TOKEN`.

## Pipeline (bronze → silver → gold)

O pipeline `lakehouse_etl` ([resources/lakehouse_etl.pipeline.yml](resources/lakehouse_etl.pipeline.yml),
código em [src/pipelines/lakehouse_etl/](src/pipelines/lakehouse_etl/)) é um Lakeflow Declarative
Pipeline serverless que processa os Volumes de landing.

Roda na atualização agendada (`prod`) e a cada deploy (`dev`); à mão, `uv run run-pipeline --target <dev|prod>`.
A bronze é incremental: só lê arquivos novos.

**Bronze** (`<catálogo>.bronze`): uma streaming table por tabela de origem, via Auto Loader.

| Origem no Volume | Tabela bronze |
|---|---|
| `cvm/<conjunto>/<tabela>/ano=*/…csv.gz` | `cvm_<conjunto>_<tabela>` (ex.: `cvm_dfp_bpa_con`, `cvm_fca_valor_mobiliario`) |
| `yfinance/prices_<intervalo>/date=*/…jsonl` | `yfinance_prices_<intervalo>` (ex.: `yfinance_prices_1d`) |

* Só as tabelas usadas pelo projeto viram bronze (lista `BRONZE_TABLES` em
  [bronze/cvm.py](src/pipelines/lakehouse_etl/bronze/cvm.py)): cadastro; DFP/ITR (balanços, DRE, fluxo de caixa,
  composição do capital); FCA (valores mobiliários, dados gerais); FRE (dividendos, posição acionária).
  As demais continuam na landing. Motivo: a Free Edition limita a 100 tabelas por schema e 500 na conta, e cada
  streaming table conta 2 (a tabela + a materialização interna). Para trazer outra, inclua-a na lista e faça o deploy.
* Tirar uma tabela da lista não a apaga: o pipeline só a deixa inativa. Apague com `DROP TABLE`.
* CVM: todas as colunas como STRING, como a CVM publica; a tipagem fica na silver.
* Nada é deduplicado na bronze: cada republicação da CVM e cada coleta do yfinance entram de novo.
  As colunas de controle (`_versao`, `_ano`, `_arquivo`, `_ingerido_em`; `collected_at` no yfinance)
  permitem à silver ficar só com a versão mais recente.

**Silver** (`<catálogo>.silver`): materialized views limpas, tipadas e sem duplicatas
([src/pipelines/lakehouse_etl/silver/](src/pipelines/lakehouse_etl/silver/)). Como na gold, os arquivos só leem
as tabelas; as regras ficam em [regras/silver.py](src/pipelines/lakehouse_etl/regras/silver.py), testadas em
[tests/test_regras_silver.py](tests/test_regras_silver.py).

| Tabela | Grão | Conteúdo |
|---|---|---|
| `cvm_demonstracoes` | empresa x documento x período x conta | BPA, BPP, DRE, DFC (DFP + ITR, consolidado e individual), valor em reais |
| `cvm_composicao_capital` | empresa x documento | quantidade de ações (ordinárias, preferenciais, tesouraria) |
| `cvm_companhias` | empresa (CNPJ) | cadastro, setor, atividade, segmento de listagem, tickers ativos na B3 |
| `cotacoes_diarias` | ticker x dia | OHLC, fechamento ajustado, volume, dividendos, desdobramentos |

* Versões: fica a republicação mais recente de cada ano da CVM e, nela, a versão mais recente de cada documento.
* Só o período do documento (`ORDEM_EXERC = 'ÚLTIMO'`); no ITR, DRE e DFC trazem o trimestre e o acumulado do
  ano, distinguidos pela coluna `meses` (3 = trimestre; 6, 9 ou 12 = acumulado).
* Linhas idênticas repetidas nos arquivos da CVM são removidas; valores com `ESCALA_MOEDA = MIL` são multiplicados por 1000.
* Cotações: fica a coleta mais recente de cada ticker x dia.

**Gold** (`<catálogo>.gold`): indicadores prontos para análise
([src/pipelines/lakehouse_etl/gold/](src/pipelines/lakehouse_etl/gold/)). Os arquivos da gold só leem as tabelas;
as regras ficam em funções puras em [regras/](src/pipelines/lakehouse_etl/regras/), importadas por eles e
testadas em [tests/test_regras_gold.py](tests/test_regras_gold.py). A pasta `regras/` fica fora do glob do pipeline.

| Tabela | Grão | Conteúdo |
|---|---|---|
| `indicadores_empresa` | empresa x trimestre | receita, lucro bruto, EBIT, lucro (trimestre e 12 meses), caixa, dívida, patrimônio, ações, margens, ROE, LPA, VPA |
| `indicadores_mercado` | ticker x dia | fechamento, volume, dividend yield 12m, valor de mercado, P/L, P/VP, EV/EBIT |

* Contas pelo código onde ele é padrão e pela descrição onde muda entre setores (lucro: 3.09 em bancos, 3.11 nas
  demais). Bancos e seguradoras (`financeira = true`) não têm margens, EBIT nem dívida.
* 4º trimestre = ano (DFP) − 9 meses (ITR). Últimos 12 meses = soma de 4 trimestres consecutivos.
* Sem olhar o futuro: em cada dia vale o último trimestre já divulgado (`data_disponivel` = fim do trimestre +
  45 dias no ITR, 90 no DFP).
* Ações: a composição do capital da CVM só existe a partir de 2020 e vem ora em unidades, ora em milhares,
  sem indicação; a escala é descoberta pelo lucro por ação (lucro ÷ LPA). Antes de 2020 a quantidade é
  estimada por lucro ÷ LPA (`acoes_estimadas = true`).
* Valor de mercado = ações ON × preço ON + ações PN × preço PN, com o preço "desajustado" pelos desdobramentos
  posteriores (o Yahoo ajusta o histórico; a CVM informa as ações da época).
* Desdobramento, grupamento ou bonificação entre o fim do trimestre e o dia: as ações do documento são
  multiplicadas pelo fator registrado no Yahoo (`ajuste_acoes`). Sem isso, o valor de mercado ficaria errado
  pelo fator do evento até o trimestre seguinte sair (ex.: FASA3, grupamento de 37:1 em 23/11/2026).
  Não se aplica quando o documento já mostra o evento (a mudança de ações em relação ao trimestre anterior
  bate com o fator); e, se o documento mostra um evento que ainda vai acontecer (MGLU3, 1:8 em 09/2017),
  as ações são divididas pelo fator até a data do evento. Cerca de 2,3% das linhas, em 218 tickers.
* Valores que ficam nulos de propósito, com uma coluna dizendo por quê:
  * `preco_defasado`: o ticker está há mais de 30 dias sem negócio (sem volume e sem variação de preço).
    O Yahoo repete o último preço de ações sem liquidez por anos; dividend yield e valor de mercado sobre ele
    não significam nada (ex.: MMAQ3, parada em R$ 3,00 de 2010 a 2024). Cerca de 10% das linhas, em 155 tickers.
  * `acoes_inconsistentes`: a quantidade de ações mudou mais de 10x de um trimestre para o seguinte sem
    evento registrado no Yahoo que explique (grupamento não registrado, conversão de dívida em ações). Até o trimestre seguinte sair, preço e quantidade de ações podem
    estar em bases diferentes; valor de mercado e múltiplos ficam nulos do fim do trimestre anterior à mudança até
    a divulgação do seguinte. Ex.: AZUL3 em 2026, com grupamentos de 75:1 e 150.000:1 que o Yahoo não registrou.
    Cerca de 2% das linhas. A regra consulta o trimestre seguinte, mas só para apagar valores; no trimestre
    mais recente, uma mudança nova só é pega quando o próximo for divulgado.
* Limitação conhecida: em poucos eventos o fator do Yahoo não bate com o preço (OIBR4 em 2012, CTSA3/4 em
  07/2020, BSLI3/4 em 01/2021) e o valor de mercado salta na data do evento.
* Limitação conhecida: algumas empresas publicavam o lucro por lote de mil ações; para elas, antes de 2020, o
  valor de mercado sai cerca de 1000x menor (≈0,4% das linhas, P/VP < 0,02).

## Dashboard

*Ações B3: fundamentos e valuation* é um dashboard AI/BI sobre a gold, com três páginas:

* **Mercado**: valor de mercado total da B3 ao longo do tempo, composição por setor, P/L, P/VP e
  dividend yield medianos, e as maiores empresas.
* **Empresa**: para um ticker, mostra cotação, valor de mercado, múltiplos diários, receita e lucro
  por trimestre, margens e ROE.
* **Triagem**: situação atual de todas as empresas, com filtros por setor, segmento de listagem e
  faixa de P/L.

O dashboard faz parte do bundle: o JSON fica em
[src/dashboards/acoes_b3.lvdash.json](src/dashboards/acoes_b3.lvdash.json) e o recurso em
[resources/acoes_b3.dashboard.yml](resources/acoes_b3.dashboard.yml). O `databricks bundle deploy` publica o
dashboard. As consultas usam só o nome da tabela, e o catálogo e o schema vêm do bundle, então o mesmo arquivo
serve para dev e prod. As consultas rodam no warehouse "Serverless Starter Warehouse" (variável `warehouse_id`).

Se você mudar o dashboard pela interface do Databricks, traga a mudança para o repositório antes do próximo
deploy, porque o deploy sobrescreve o dashboard com o arquivo:
`databricks bundle generate dashboard --resource acoes_b3 --force`.

Nos gráficos, os setores da CVM aparecem com as holdings ("Emp. Adm. Part. - Energia Elétrica") somadas ao
setor das controladas.

## Qualidade dos dados (expectations)

Cada tabela da silver e da gold declara regras de qualidade com os decoradores de expectations do
pipeline, logo acima da função que define a tabela. O pipeline confere toda linha a cada atualização
e registra quantas violaram cada regra. Há dois níveis:

* `@dp.expect_all_or_fail`: **invariantes**, que só quebram se o código tiver um bug. Exemplos:
  chaves preenchidas, CNPJ no formato certo, balanço divulgado depois do fim do trimestre.
  Uma violação **interrompe a atualização** e as tabelas ficam como estavam.
* `@dp.expect_all`: **alertas** de dados suspeitos, quase sempre erros das fontes. Exemplos:
  valor de mercado fora de R$ 1 mi a R$ 3 tri, dividend yield acima de 100%, máxima menor que a
  mínima. As linhas são mantidas e só contadas.

Nenhuma regra descarta linhas: um número estranho visível é melhor que um sumido sem explicação.

Para ver os resultados:
* no fim do `uv run run-pipeline`, que mostra cada regra com o total de violações. No GitHub Actions,
  as violadas também aparecem como avisos no resumo da execução;
* no Databricks, em *Jobs & Pipelines → lakehouse_etl_prod (ou _dev) → tabela → Data quality*.

Violações conhecidas em 10/12/2026 (todas de origem, nenhuma do código):

| Regra | Linhas | Causa |
|---|---|---|
| `valor_mercado_plausivel`, `p_vp_plausivel` | ~0,45% | LPA publicado por lote de mil ações antes de 2020 |
| `dividend_yield_plausivel` | 0,1% (11 tickers) | proventos acima do preço em 12 meses, por exemplo, CEBR3/5/6, SYNE3 e GSHP3; parecem dividendos extraordinários (venda de ativos), não verificados |
| `margem_liquida_plausivel`, `roe_plausivel` | ~2% | empresas com receita ou patrimônio quase zero (holdings, empresas em recuperação) |
| `meses_padrao` | 0,1% | exercícios com duração fora do padrão (empresas recém-abertas ou que mudaram o fim do exercício) |
| `total_igual_on_mais_pn`, `maxima_maior_que_minima` e outras | poucas dezenas | erros pontuais das fontes |

Uma regra que passe a ter muito mais violações de uma atualização para outra merece investigação.

## Atualização automática (GitHub Actions)

[.github/workflows/atualizacao.yml](.github/workflows/atualizacao.yml) coleta os dados e roda o pipeline:

| Quando (horário de Brasília) | O que faz |
|---|---|
| segunda a sexta, 19:30 | cotações dos últimos 7 dias + pipeline do `prod` |
| sábado, 07:00 | CVM (cadastro + DFP, ITR, FCA, FRE do ano anterior e do atual) + pipeline do `prod` |
| à mão (Actions > Run workflow) | escolhe as fontes e o ambiente do pipeline |

Configuração em *Settings > Secrets and variables > Actions*:

* secrets `DATABRICKS_HOST` e `DATABRICKS_TOKEN` (ou `DATABRICKS_CLIENT_ID` + `DATABRICKS_CLIENT_SECRET`,
  de um service principal);
* variável `LAKEHOUSE_TARGET` (ambiente do pipeline e das verificações; padrão `prod`).

O pipeline é disparado por `uv run run-pipeline [--target prod]`, que acha o pipeline pelo nome
(`lakehouse_etl_<alvo>`) e espera a atualização terminar; também serve para rodar à mão.

### CI/CD

```
branch -> PR --CI: Testes (lint, pytest, bundle validate)--> merge no master
  --CD: Deploy--> dev (deploy + pipeline + verificações) --sua aprovação--> prod (deploy)
```

* **CI** — [testes.yml](.github/workflows/testes.yml), a cada push e pull request, com dois jobs:
  `testes` (ruff e pytest, veja [Testes](#testes)) e `bundle` (`databricks bundle validate` nos alvos dev e prod).
  O `master` é protegido: só recebe mudanças com os dois jobs verdes.
* **CD** — [deploy.yml](.github/workflows/deploy.yml): quando o CI termina verde num push no `master` (um merge):
  1. `deploy-dev`: `databricks bundle deploy -t dev`, roda o pipeline do dev sobre os dados reais e o
     `check-lakehouse`;
  2. `deploy-prod`: espera a aprovação (environment `prod` no GitHub, com você como revisor obrigatório: na
     execução, *Review deployments > Approve*) e roda `databricks bundle deploy -t prod`. O código novo vale no
     `prod` a partir da próxima atualização.

  O workspace fica igual ao `master`, sem deploy pela máquina local.
  Sem `--auto-approve`: se o deploy quiser apagar ou recriar algo, falha sem mudar nada e o GitHub manda e-mail;
  aí revise o plano e faça o deploy à mão. Também dá para reimplantar à mão em *Actions > Deploy > Run workflow*.
* O CD implanta código e configuração; os dados continuam com o workflow de atualização acima, que usa o
  código implantado.
* Sem aprovação, o `prod` fica na versão anterior; uma aprovação recusada não desfaz o deploy no `dev`.

### Testes

```
uv run pytest
```

* Coletores e monitoramento ([test_ingestion.py](tests/test_ingestion.py),
  [test_verificacao.py](tests/test_verificacao.py)): funções puras, sem Spark nem rede.
* Regras da gold ([test_regras_gold.py](tests/test_regras_gold.py)): DataFrames pequenos montados à mão,
  um caso por regra (4º trimestre, 12 meses, escala das ações, desdobramentos antes e depois da divulgação,
  mudança de ações sem explicação, preço parado).
* Regras da silver ([test_regras_silver.py](tests/test_regras_silver.py)): tabelas da bronze montadas à mão como
  na origem (texto, republicações, reapresentações): última republicação e versão de cada documento, período
  do documento, escala em milhares (exceto o LPA), meses e nível das contas, coleta mais recente das cotações,
  registro ativo do cadastro, tickers ativos do FCA mais recente e `listada_b3`.
* Spark ([conftest.py](tests/conftest.py)): localmente, o Databricks Connect (serverless, perfil da CLI; cerca de
  1 minuto); no GitHub Actions, PySpark local com Java 17, sem credenciais.

### Monitoramento

| O que dá errado | Quem percebe | Como você fica sabendo |
|---|---|---|
| coleta, envio ou pipeline com erro | o passo do workflow falha | e-mail do GitHub |
| pipeline falha fora do GitHub (interface, `bundle run`) | `notifications` do pipeline ([resources/lakehouse_etl.pipeline.yml](resources/lakehouse_etl.pipeline.yml)) | e-mail do Databricks para quem fez o deploy |
| invariante de qualidade violada | expectation `..._or_fail` interrompe o pipeline | os dois e-mails acima |
| dados atrasados, coleta parcial, qualidade piorando, token vencendo | `uv run check-lakehouse`, último passo do workflow | e-mail do GitHub (o passo falha, mas os dados já foram atualizados) |
| alerta de qualidade (sem piora) | expectation de alerta | aviso amarelo no resumo da execução no GitHub |

`check-lakehouse` ([src/lakehouse_stocks_cvm/verificacao.py](src/lakehouse_stocks_cvm/verificacao.py)) falha quando:

* **atraso**: a cotação mais recente tem mais de 3 dias úteis, ou falta o último trimestre que já deveria
  estar na CVM (fim do trimestre + 45 dias no ITR ou 90 no DFP, + 15 de folga);
* **coleta parcial**: o penúltimo pregão tem menos de 90% dos tickers de um dia normal. O último pregão só gera
  aviso, porque na coleta das 19:30 o Yahoo ainda não tem todos os tickers do dia, e a coleta seguinte, que busca
  7 dias, completa;
* **piora na qualidade**: alguma regra passou a ser violada por mais que o dobro da fatia de linhas da
  atualização anterior (e +0,5 ponto percentual, com ao menos 50 linhas);
* **token**: o token do Databricks com comentário `github-actions...` vence em 15 dias ou menos. A mensagem
  traz o comando de renovação.

Para rodar à mão: `uv run check-lakehouse [--target prod]`. Precisa de um SQL warehouse (usa o primeiro do
workspace, ou o de `LAKEHOUSE_WAREHOUSE_ID`).

## Comandos à mão

Normalmente não são necessários (o GitHub Actions faz tudo); servem para testar, investigar ou recuperar.
Autenticação: a do Databricks CLI (perfil padrão).

| Comando | Para quê |
|---|---|
| `uv run pytest` | testes (com Spark, via Databricks Connect; cerca de 1 min) |
| `databricks bundle validate -t dev` | conferir a configuração do bundle |
| `databricks bundle deploy -t dev` | testar uma branch no `dev` antes do PR (o próximo merge sobrescreve) |
| `uv run run-pipeline --target dev` | rodar o pipeline e ver a qualidade (`--full-refresh` reprocessa tudo) |
| `uv run check-lakehouse --target prod` | verificações pós-atualização |
| `uv run ingest-cvm` / `uv run ingest-yfinance daily` | coletar à mão (vai para a landing do `prod`) |

Deploy no `prod` à mão (`databricks bundle deploy -t prod`) só em emergência: o caminho normal é o
workflow Deploy, com aprovação.
