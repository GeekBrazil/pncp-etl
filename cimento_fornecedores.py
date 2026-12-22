#!/usr/bin/env python3
"""Fornecedores de cimento de TODAS as cidades na Central de Prospecção.

Pedido do Allan (2026-12-21): "Resolva mas para todas as cidades" — a fila
de fornecedores por CNAE estava vazia para cimento porque a base `empresas`
é um recorte (imobiliária/alimentação) e a carga nacional `cnpj_nacional`
(28,2 mi) não está acessível nesta máquina (sem o banco local, sem
~/.config/central-prospeccao/cnpj_url; XC3550 não respondeu).

Fonte equivalente, a mesma do cnpj_nacional.py: dump público da Receita
Federal no espelho casadosdados, pasta mais recente. Em vez de carregar o
Brasil inteiro, filtra em streaming só os CNAEs de cimento:

  4674500  Comércio atacadista de cimento
  2320600  Fabricação de cimento

Critério: estabelecimento ATIVO (situação 02) com um dos CNAEs como
principal OU secundário, qualquer UF/cidade, qualquer natureza jurídica.
Telefone/e-mail só os que estão no cadastro da Receita — nada inventado.

Destino (o que a Central já espera, sem sistema paralelo):
  - `empresas`: todos os fornecedores ativos (com ou sem contato);
    origem marcada em raw_json (fonte/pasta/CNAE de cimento).
  - `fila_licitacoes` ("Nunca venceu licitação"): os que têm telefone e
    nunca foram fornecedores em contrato do PNCP — mesma regra da fila,
    com motivos marcando o fornecedor de cimento. Status existente
    (contatado/descartado) é preservado em recarga.
Quem já venceu contrato ou não tem telefone fica em `empresas` (busca
local enxerga), fora da fila — limite declarado, não escondido.

Resumível: cada arquivo do dump vira um .jsonl em ~/pncp-etl/cimento-carga/
e é pulado numa retomada. Zip baixado é apagado após processar (disco).
Ninguém é abordado; robô de e-mail não é tocado.

Uso:
    python3 cimento_fornecedores.py              # coleta + carga
    python3 cimento_fornecedores.py --so-coletar
    python3 cimento_fornecedores.py --so-carregar
    python3 cimento_fornecedores.py --pasta 2026-12-13
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
import csv
import io
import json
import os
import re
import shutil
import time
import zipfile
from datetime import date, datetime

import psycopg2
import psycopg2.extras
import requests

DATABASE_URL = open(os.path.expanduser(
    "~/.config/pncp/database_url")).read().strip()
MIRROR_BASE = "https://dados-abertos-rf-cnpj.casadosdados.com.br"
CNAES_CIMENTO = {"4674500": "Comércio atacadista de cimento",
                 "2320600": "Fabricação de cimento"}
SITUACAO_ATIVA = "02"
AQUI = os.path.dirname(os.path.abspath(__file__))
CARGA_DIR = os.path.join(AQUI, "cimento-carga")
TMP_DIR = os.path.expanduser("~/cnpj_nacional_tmp")
DISCO_MINIMO_GB = 4.0
UA = {"User-Agent": "prospeccao-rain/1.0 (uso interno Allan)"}


def log(msg):
    print(f"[{datetime.now():%H:%M:%S}] {msg}", flush=True)


def checar_disco():
    livre = shutil.disk_usage(os.path.expanduser("~")).free / (1024 ** 3)
    if livre < DISCO_MINIMO_GB:
        raise RuntimeError(
            f"Disco abaixo do piso ({livre:.1f}GB livres, mínimo "
            f"{DISCO_MINIMO_GB}GB) — parando antes de baixar mais.")


def pasta_mais_recente():
    r = requests.get(f"{MIRROR_BASE}/arquivos/", headers=UA, timeout=30)
    r.raise_for_status()
    pastas = sorted(set(re.findall(r'href="(\d{4}-\d{2}-\d{2})/"', r.text)))
    if not pastas:
        raise RuntimeError("não achei nenhuma pasta de dados no espelho")
    return pastas[-1]


def _baixar_simples(url, destino, tentativas=5, headers=None):
    delay = 5
    for t in range(tentativas):
        try:
            with requests.get(url, headers={**UA, **(headers or {})},
                              stream=True, timeout=(30, 300)) as r:
                r.raise_for_status()
                with open(destino, "wb") as f:
                    for chunk in r.iter_content(chunk_size=1 << 20):
                        f.write(chunk)
            return
        except requests.RequestException as e:
            log(f"  aviso: erro baixando {url} "
                f"(tentativa {t + 1}/{tentativas}): {e}")
            time.sleep(delay)
            delay = min(delay * 2, 60)
    raise RuntimeError(f"não consegui baixar {url}")


def baixar(url, destino):
    """Arquivo grande vai em 8 faixas paralelas (Range): o espelho limita
    por conexão — Estabelecimentos0.zip (2,35 GB) levaria ~15 min numa
    conexão só; em faixas, cerca de 1 min (medido 2026-12-21)."""
    try:
        cab = requests.head(url, headers=UA, timeout=30)
        tamanho = int(cab.headers.get("content-length") or 0)
        aceita_range = "bytes" in (cab.headers.get("accept-ranges") or "")
    except requests.RequestException:
        tamanho, aceita_range = 0, False
    if tamanho < 500 * 1024 * 1024 or not aceita_range:
        _baixar_simples(url, destino)
        return
    n = 8
    passo = (tamanho + n - 1) // n
    partes = []
    for i in range(n):
        ini, fim = i * passo, min(tamanho, (i + 1) * passo) - 1
        partes.append((f"{destino}.parte{i}", ini, fim))

    def baixar_parte(parte):
        caminho, ini, fim = parte
        esperado = fim - ini + 1
        for tentativa in range(5):
            _baixar_simples(url, caminho,
                            headers={"Range": f"bytes={ini}-{fim}"})
            obtido = os.path.getsize(caminho)
            if obtido == esperado:
                return
            if obtido == tamanho:
                # Servidor ignorou o Range e mandou o arquivo inteiro
                # (aconteceu com Empresas0.zip em 2026-12-21): recorta.
                with open(caminho, "r+b") as f:
                    f.seek(ini)
                    dados = f.read(esperado)
                    f.seek(0)
                    f.write(dados)
                    f.truncate(esperado)
                return
            log(f"  aviso: parte {caminho} veio {obtido} de {esperado} "
                f"bytes (tentativa {tentativa + 1}/5), repetindo")
        raise RuntimeError(f"parte incompleta de {url}: {caminho}")

    with ThreadPoolExecutor(max_workers=n) as pool:
        list(pool.map(baixar_parte, partes))
    with open(destino, "wb") as saida:
        for caminho, _, _ in partes:
            with open(caminho, "rb") as parte:
                shutil.copyfileobj(parte, saida, 1 << 20)
            os.remove(caminho)
    if os.path.getsize(destino) != tamanho:
        raise RuntimeError(f"download incompleto de {url}")


def baixar_e_ler(pasta, nome):
    """Baixa um zip do dump, devolve as linhas e apaga o zip."""
    checar_disco()
    os.makedirs(TMP_DIR, exist_ok=True)
    destino = os.path.join(TMP_DIR, nome)
    baixar(f"{MIRROR_BASE}/arquivos/{pasta}/{nome}", destino)
    try:
        with zipfile.ZipFile(destino) as z:
            with z.open(z.namelist()[0]) as raw:
                texto = io.TextIOWrapper(raw, encoding="latin-1", newline="")
                yield from csv.reader(texto, delimiter=";")
    finally:
        if os.path.exists(destino):
            os.remove(destino)


def _titulo_pt(nome):
    minusculas = {"da", "de", "do", "das", "dos", "e"}
    palavras = (nome or "").strip().lower().split()
    return " ".join(p if p in minusculas and i > 0 else p.capitalize()
                    for i, p in enumerate(palavras))


def _data(s):
    s = (s or "").strip()
    if len(s) != 8 or s == "00000000":
        return None
    try:
        return datetime.strptime(s, "%Y%m%d").date().isoformat()
    except ValueError:
        return None


def _telefone(ddd, numero):
    d = re.sub(r"[^0-9]", "", (ddd or "") + (numero or ""))
    if len(d) in (10, 11):
        return f"({d[:2]}) {d[2:]}"
    return None


def _email(s):
    e = (s or "").strip().lower()
    return e if re.match(r"^[^@\s]+@[^@\s]+\.[^@\s]+$", e) else None


def coletar(pasta):
    os.makedirs(CARGA_DIR, exist_ok=True)
    municipios = {}
    for cod, nome in baixar_e_ler(pasta, "Municipios.zip"):
        municipios[cod] = _titulo_pt(nome)
    descricoes = {}
    for cod, desc in baixar_e_ler(pasta, "Cnaes.zip"):
        descricoes[cod] = desc.strip().capitalize()
    log(f"apoio: {len(municipios)} municípios, {len(descricoes)} CNAEs; "
        "cimento: " + "; ".join(
            f"{c}={descricoes.get(c, CNAES_CIMENTO[c])}"
            for c in CNAES_CIMENTO))

    def coletar_estab(i):
        destino = os.path.join(CARGA_DIR, f"estab-{i}.jsonl")
        if os.path.exists(destino):
            n = sum(1 for _ in open(destino, encoding="utf-8"))
            log(f"Estabelecimentos{i}: já coletado ({n}), pulando")
            return n
        achados = []
        lidos = 0
        for row in baixar_e_ler(pasta, f"Estabelecimentos{i}.zip"):
            lidos += 1
            if len(row) < 28 or row[5] != SITUACAO_ATIVA:
                continue
            principal = row[11].strip()
            secundarios = [c.strip() for c in (row[12] or "").split(",")
                           if c.strip()]
            de_cimento = [c for c in [principal] + secundarios
                          if c in CNAES_CIMENTO]
            if not de_cimento:
                continue
            achados.append({
                "cnpj": f"{row[0]}{row[1]}{row[2]}",
                "cnpj_basico": row[0],
                "nome_fantasia": (row[4] or "").strip() or None,
                "situacao_cadastral": row[5],
                "data_situacao": _data(row[6]),
                "data_abertura": _data(row[10]),
                "cnae_principal": principal,
                "cnae_descricao": descricoes.get(principal),
                "cnae_secundarios": secundarios,
                "cnaes_cimento": de_cimento,
                "cnae_cimento_tipo": ("principal"
                                      if principal in CNAES_CIMENTO
                                      else "secundario"),
                "logradouro": ((row[13] or "").strip() + " " +
                               (row[14] or "").strip()).strip() or None,
                "numero": (row[15] or "").strip() or None,
                "complemento": (row[16] or "").strip() or None,
                "bairro": (row[17] or "").strip() or None,
                "cep": (row[18] or "").strip() or None,
                "uf": (row[19] or "").strip() or None,
                "municipio": municipios.get(row[20], row[20]),
                "telefone": (_telefone(row[21], row[22]) or
                             _telefone(row[23], row[24])),
                "email": _email(row[27]),
            })
        tmp = destino + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            for a in achados:
                f.write(json.dumps(a, ensure_ascii=False) + "\n")
        os.replace(tmp, destino)
        log(f"Estabelecimentos{i}: {lidos} lidos, "
            f"{len(achados)} fornecedores de cimento ativos")
        return len(achados)

    # Espelho limita por conexão (~0,7 MB/s); em paralelo vai dezenas de
    # MB/s (medido 2026-12-21). 6 arquivos por vez, um zip por arquivo.
    with ThreadPoolExecutor(max_workers=6) as pool:
        total = sum(pool.map(coletar_estab, range(10)))
    log(f"estabelecimentos de cimento ativos: {total}")

    basicos = set()
    for i in range(10):
        with open(os.path.join(CARGA_DIR, f"estab-{i}.jsonl"),
                  encoding="utf-8") as f:
            for linha in f:
                basicos.add(json.loads(linha)["cnpj_basico"])
    log(f"{len(basicos)} CNPJs básicos para enriquecer com Empresas*.zip")
    def coletar_empresas(i):
        destino = os.path.join(CARGA_DIR, f"empresas-{i}.jsonl")
        if os.path.exists(destino):
            log(f"Empresas{i}: já coletado, pulando")
            return
        achados = []
        for row in baixar_e_ler(pasta, f"Empresas{i}.zip"):
            if len(row) < 6 or row[0] not in basicos:
                continue
            capital = ((row[4] or "").strip()
                       .replace(".", "").replace(",", "."))
            achados.append({
                "cnpj_basico": row[0],
                "razao_social": (row[1] or "").strip() or None,
                "natureza_juridica": (row[2] or "").strip()[:4] or None,
                "capital_social": float(capital) if capital else None,
            })
        tmp = destino + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            for a in achados:
                f.write(json.dumps(a, ensure_ascii=False) + "\n")
        os.replace(tmp, destino)
        log(f"Empresas{i}: {len(achados)} razões sociais")

    with ThreadPoolExecutor(max_workers=6) as pool:
        list(pool.map(coletar_empresas, range(10)))
    with open(os.path.join(CARGA_DIR, "estado.json"), "w",
              encoding="utf-8") as f:
        json.dump({"pasta_receita": pasta,
                   "coletado_em": datetime.now().isoformat(timespec="seconds"),
                   "estabelecimentos_cimento": total}, f,
                  ensure_ascii=False, indent=1)
    log(f"coleta completa: {total} estabelecimentos ativos de cimento")
    return total


def carregar(pasta):
    estabelecimentos = []
    for i in range(10):
        with open(os.path.join(CARGA_DIR, f"estab-{i}.jsonl"),
                  encoding="utf-8") as f:
            estabelecimentos += [json.loads(l) for l in f if l.strip()]
    por_cnpj = {e["cnpj"]: e for e in estabelecimentos}
    estabelecimentos = list(por_cnpj.values())
    if len(estabelecimentos) < 100:
        raise RuntimeError(
            f"só {len(estabelecimentos)} fornecedores coletados — "
            "carga abortada por segurança (coleta incompleta?)")
    dados_empresa = {}
    for i in range(10):
        with open(os.path.join(CARGA_DIR, f"empresas-{i}.jsonl"),
                  encoding="utf-8") as f:
            for l in f:
                if l.strip():
                    d = json.loads(l)
                    dados_empresa[d["cnpj_basico"]] = d
    log(f"carregando {len(estabelecimentos)} fornecedores "
        f"({len(dados_empresa)} com razão social do Empresas*.zip)")

    origem = {"fonte": "Receita Federal (dump CNPJ aberto, espelho "
                       "casadosdados) via cimento_fornecedores.py",
              "pasta_receita": pasta,
              "carregado_em": str(date.today()),
              "criterio": "ativo, CNAE 4674500/2320600 principal ou "
                          "secundário, todas as cidades"}
    linhas = []
    for e in estabelecimentos:
        d = dados_empresa.get(e["cnpj_basico"], {})
        raw = dict(origem, cnaes_cimento=e["cnaes_cimento"],
                   cnae_cimento_tipo=e["cnae_cimento_tipo"])
        linhas.append((
            e["cnpj"], d.get("razao_social"), e["nome_fantasia"],
            e["situacao_cadastral"], e["data_situacao"],
            e["cnae_principal"], e["cnae_descricao"],
            e["cnae_secundarios"], e["uf"], e["municipio"],
            d.get("capital_social"), e["data_abertura"], e["telefone"],
            e["email"], e["logradouro"], e["numero"], e["complemento"],
            e["bairro"], e["cep"], d.get("natureza_juridica"),
            psycopg2.extras.Json(raw)))

    conn = psycopg2.connect(DATABASE_URL)
    try:
        cur = conn.cursor()
        cur.execute("SELECT count(*) FROM empresas")
        antes = cur.fetchone()[0]
        psycopg2.extras.execute_values(cur, """
            INSERT INTO empresas (cnpj, razao_social, nome_fantasia,
                   situacao_cadastral, data_situacao, cnae_principal,
                   cnae_descricao, cnae_secundarios, uf, municipio,
                   capital_social, data_abertura, telefone, email,
                   logradouro, numero, complemento, bairro, cep,
                   natureza_juridica, raw_json, atualizado_em)
            VALUES %s
            ON CONFLICT (cnpj) DO UPDATE SET
                razao_social=COALESCE(EXCLUDED.razao_social,
                                      empresas.razao_social),
                nome_fantasia=COALESCE(EXCLUDED.nome_fantasia,
                                       empresas.nome_fantasia),
                situacao_cadastral=EXCLUDED.situacao_cadastral,
                data_situacao=EXCLUDED.data_situacao,
                cnae_principal=EXCLUDED.cnae_principal,
                cnae_descricao=COALESCE(EXCLUDED.cnae_descricao,
                                        empresas.cnae_descricao),
                cnae_secundarios=EXCLUDED.cnae_secundarios,
                uf=EXCLUDED.uf, municipio=EXCLUDED.municipio,
                capital_social=COALESCE(EXCLUDED.capital_social,
                                        empresas.capital_social),
                data_abertura=COALESCE(EXCLUDED.data_abertura,
                                       empresas.data_abertura),
                telefone=EXCLUDED.telefone, email=EXCLUDED.email,
                logradouro=EXCLUDED.logradouro, numero=EXCLUDED.numero,
                complemento=EXCLUDED.complemento, bairro=EXCLUDED.bairro,
                cep=EXCLUDED.cep,
                natureza_juridica=COALESCE(EXCLUDED.natureza_juridica,
                                           empresas.natureza_juridica),
                raw_json=COALESCE(empresas.raw_json, '{}'::jsonb)
                         || EXCLUDED.raw_json,
                atualizado_em=NOW()
        """, linhas,
            template="(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,"
                     "%s,%s,%s,%s,%s,%s,%s,NOW())", page_size=1000)

        # Fila "Nunca venceu licitação": mesma regra de fila_licitacoes.py
        # (ativa + telefone + nunca fornecedora no PNCP), motivos marcando
        # o cimento. Status de quem já estava na fila é preservado.
        cur.execute("""
            INSERT INTO fila_licitacoes (cnpj, nome, cidade, uf, telefone,
                   email, cnae, data_abertura, capital_social, score,
                   motivos, atualizado_em)
            SELECT e.cnpj,
                   COALESCE(NULLIF(e.nome_fantasia,''), e.razao_social,
                            'Empresa ' || e.cnpj),
                   e.municipio, e.uf, e.telefone, e.email,
                   COALESCE(e.cnae_descricao, e.cnae_principal)
                     || ' (CNAE ' || e.cnae_principal || ')'
                     || CASE WHEN e.cnae_principal NOT IN ('4674500','2320600')
                             THEN ' · cimento no CNAE secundário '
                                  || array_to_string(
                                       ARRAY(SELECT c FROM
                                             unnest(e.cnae_secundarios) c
                                             WHERE c IN ('4674500','2320600')),
                                       ', ')
                             ELSE '' END,
                   e.data_abertura, e.capital_social,
                   (CASE WHEN regexp_replace(COALESCE(e.telefone,''),
                                  '[^0-9]','','g') ~ '^[0-9]{2}9[0-9]{8}$'
                         THEN 20
                         WHEN length(regexp_replace(
                                  COALESCE(e.telefone,''),'[^0-9]','','g')) >= 10
                         THEN 10 ELSE 0 END
                  + CASE WHEN e.email IS NOT NULL THEN 10 ELSE 0 END
                  + CASE WHEN e.data_abertura <= CURRENT_DATE - INTERVAL '5 years'
                         THEN 15
                         WHEN e.data_abertura <= CURRENT_DATE - INTERVAL '2 years'
                         THEN 8 ELSE 0 END
                  + CASE WHEN e.capital_social >= 100000 THEN 15
                         WHEN e.capital_social >= 10000 THEN 8 ELSE 0 END),
                   'fornecedor de cimento (CNAE '
                     || CASE WHEN e.cnae_principal IN ('4674500','2320600')
                             THEN e.cnae_principal || ' principal'
                             ELSE 'secundário' END
                     || ') · nunca venceu contrato no PNCP · origem: '
                     || 'Receita Federal ' || %s,
                   NOW()
            FROM empresas e
            WHERE e.cnpj = ANY(%s)
              AND e.situacao_cadastral IN ('02','ATIVA')
              AND e.telefone IS NOT NULL
              AND NOT EXISTS (SELECT 1 FROM contratos ct
                              WHERE ct.cnpj_fornecedor = e.cnpj)
            ON CONFLICT (cnpj) DO UPDATE SET
                nome=EXCLUDED.nome, cidade=EXCLUDED.cidade, uf=EXCLUDED.uf,
                telefone=EXCLUDED.telefone, email=EXCLUDED.email,
                cnae=EXCLUDED.cnae, data_abertura=EXCLUDED.data_abertura,
                capital_social=EXCLUDED.capital_social,
                score=EXCLUDED.score, motivos=EXCLUDED.motivos,
                atualizado_em=NOW()
        """, (pasta, [e["cnpj"] for e in estabelecimentos]))
        na_fila = cur.rowcount
        conn.commit()
        cur.execute("SELECT count(*) FROM empresas")
        depois = cur.fetchone()[0]
        log(f"empresas: {antes} -> {depois} "
            f"(+{depois - antes} novas); fila_licitacoes: {na_fila} "
            "fornecedores de cimento inseridos/atualizados")
    finally:
        conn.close()


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--pasta", default=None,
                    help="pasta do dump (padrão: mais recente do espelho)")
    ap.add_argument("--so-coletar", action="store_true")
    ap.add_argument("--so-carregar", action="store_true")
    args = ap.parse_args()
    pasta = args.pasta
    if not pasta:
        estado = os.path.join(CARGA_DIR, "estado.json")
        if args.so_carregar and os.path.exists(estado):
            pasta = json.load(open(estado, encoding="utf-8"))["pasta_receita"]
        else:
            pasta = pasta_mais_recente()
    log(f"dump da Receita, pasta {pasta}; CNAEs "
        f"{', '.join(CNAES_CIMENTO)} (principal ou secundário), "
        "só ativos, todas as cidades")
    if not args.so_carregar:
        coletar(pasta)
    if not args.so_coletar:
        carregar(pasta)
    log("fim")


if __name__ == "__main__":
    main()
