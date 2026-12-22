#!/usr/bin/env python3
"""Donos de negócio que nunca venceram licitação (PNCP).

Proxy honesto: o PNCP registra quem VENCEU (contratos). Quem participou
e perdeu nem sempre aparece. Então a fila é: empresa ativa na Receita,
com telefone, que nunca aparece como fornecedora em contrato do PNCP —
candidata a entrar no mundo das licitações.

Fornecedores de cimento (CNAE 4674500/2320600, principal ou secundário,
carregados de todas as cidades por cimento_fornecedores.py em 2026-12-21)
mantêm a marcação em cnae/motivos a cada reconstrução diária da fila —
sem isto, o timer apagaria a origem no dia seguinte.
"""
import os

import psycopg2
import psycopg2.extras

DATABASE_URL = os.environ.get("DATABASE_URL") or open(
    os.path.expanduser("~/.config/pncp/database_url")).read().strip()
CIDADES_TXT = "/home/allan/pncp-etl/cidades_portais.txt"

DDL = """
CREATE TABLE IF NOT EXISTS fila_licitacoes (
  cnpj TEXT PRIMARY KEY,
  nome TEXT, cidade TEXT, uf TEXT,
  telefone TEXT, email TEXT, cnae TEXT,
  data_abertura DATE, capital_social NUMERIC,
  score INT, motivos TEXT,
  status TEXT DEFAULT 'pendente',
  atualizado_em TIMESTAMPTZ DEFAULT NOW()
)
"""

SQL = """
WITH cidades AS (SELECT unnest(%s::text[]) AS nome),
candidatas AS (
  SELECT e.cnpj,
         COALESCE(NULLIF(e.nome_fantasia,''), e.razao_social,
                   'Empresa ' || e.cnpj) AS nome,
         e.municipio AS cidade, e.uf, e.telefone, e.email,
         COALESCE(e.cnae_descricao, e.cnae_principal)
           || ' (CNAE ' || e.cnae_principal || ')'
           || CASE WHEN e.cnae_principal NOT IN ('4674500','2320600')
                    AND e.cnae_secundarios && ARRAY['4674500','2320600']
                   THEN ' · cimento no CNAE secundário '
                        || array_to_string(
                             ARRAY(SELECT c FROM
                                   unnest(e.cnae_secundarios) c
                                   WHERE c IN ('4674500','2320600')), ', ')
                   ELSE '' END AS cnae,
         e.cnae_principal, e.cnae_secundarios,
         e.data_abertura, e.capital_social,
         (EXISTS (SELECT 1 FROM cidades c
                  WHERE lower(c.nome) = lower(e.municipio))) AS cidade_coletada,
         regexp_replace(COALESCE(e.telefone,''), '[^0-9]', '', 'g') AS tel
  FROM empresas e
  WHERE e.situacao_cadastral IN ('02','ATIVA')
    AND e.telefone IS NOT NULL
    AND NOT EXISTS (SELECT 1 FROM contratos ct
                    WHERE ct.cnpj_fornecedor = e.cnpj)
)
SELECT cnpj, nome, cidade, uf, telefone, email, cnae, data_abertura,
       capital_social,
  (CASE WHEN cidade_coletada THEN 30 ELSE 0 END
 + CASE WHEN tel ~ '^[0-9]{2}9[0-9]{8}$' THEN 20
        WHEN length(tel) >= 10 THEN 10 ELSE 0 END
 + CASE WHEN email IS NOT NULL THEN 10 ELSE 0 END
 + CASE WHEN data_abertura <= CURRENT_DATE - INTERVAL '5 years' THEN 15
        WHEN data_abertura <= CURRENT_DATE - INTERVAL '2 years' THEN 8
        ELSE 0 END
 + CASE WHEN capital_social >= 100000 THEN 15
        WHEN capital_social >= 10000 THEN 8 ELSE 0 END) AS score,
  CASE WHEN cnae_principal IN ('4674500','2320600')
         OR cnae_secundarios && ARRAY['4674500','2320600']
       THEN 'fornecedor de cimento (CNAE '
            || CASE WHEN cnae_principal IN ('4674500','2320600')
                    THEN cnae_principal || ' principal'
                    ELSE 'secundário' END
            || ') · nunca venceu contrato no PNCP · origem: '
            || 'Receita Federal (cimento_fornecedores.py)'
       ELSE 'nunca venceu contrato no PNCP' END AS motivos
FROM candidatas
"""


def main():
    cidades = []
    try:
        for linha in open(CIDADES_TXT, encoding="utf-8"):
            linha = linha.strip()
            if linha and not linha.startswith("#"):
                cidades.append(linha.split("|")[1])
    except OSError:
        pass
    conn = psycopg2.connect(DATABASE_URL)
    cur = conn.cursor()
    cur.execute(DDL)
    cur.execute(SQL, (cidades,))
    linhas = cur.fetchall()
    psycopg2.extras.execute_values(cur, """
        INSERT INTO fila_licitacoes
          (cnpj, nome, cidade, uf, telefone, email, cnae, data_abertura,
           capital_social, score, motivos, atualizado_em)
        VALUES %s
        ON CONFLICT (cnpj) DO UPDATE SET
          nome=EXCLUDED.nome, cidade=EXCLUDED.cidade, uf=EXCLUDED.uf,
          telefone=EXCLUDED.telefone, email=EXCLUDED.email,
          cnae=EXCLUDED.cnae, data_abertura=EXCLUDED.data_abertura,
          capital_social=EXCLUDED.capital_social, score=EXCLUDED.score,
          motivos=EXCLUDED.motivos, atualizado_em=NOW()
    """, linhas,
        template="(%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,NOW())", page_size=1000)
    conn.commit()
    cur.execute("SELECT count(*), count(*) FILTER (WHERE score>=60) "
                "FROM fila_licitacoes WHERE status='pendente'")
    print("fila licitações (nunca venceu PNCP):", cur.fetchone())
    cur.execute("""SELECT cidade, uf, count(*) FROM fila_licitacoes
                   WHERE status='pendente' GROUP BY 1,2 ORDER BY 3 DESC LIMIT 8""")
    print("por cidade:", cur.fetchall())
    conn.close()


if __name__ == "__main__":
    main()
