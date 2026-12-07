"""Views analíticas consolidadas da Camada Gold (DuckDB).

Cria e mantém a view unificada `vw_eventos_acessiveis`, consolidando:
  - fato_votacao + fato_votacao_proposicao + fato_ato_legislativo
  - fato_pauta_legislativa (pautas futuras de Câmara e Senado)
  - fato_alerta (agregado por evento com maior severidade)
  - fato_ato_enriquecimento (linguagem simples, palavras-chave e glossário)
  - fato_ato_tema (tópicos oficiais e categorias do motor de alertas)
  - dim_localidade + fato_mencao_geografica (regionalização e UFs mencionadas)
"""

from __future__ import annotations

import argparse
import json
import logging
import time
from pathlib import Path
from typing import Any

import duckdb
import yaml
from pydantic import BaseModel, Field

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("transform.gold_views")


class ResumoViewsGold(BaseModel):
    """Resumo estruturado da atualização das views Gold."""

    gold_db_path: str
    total_eventos: int = Field(..., ge=0)
    eventos_votacao: int = Field(..., ge=0)
    eventos_ato: int = Field(..., ge=0)
    eventos_pauta: int = Field(default=0, ge=0)
    eventos_com_alerta: int = Field(..., ge=0)
    eventos_com_enriquecimento: int = Field(..., ge=0)
    tempo_criacao_ms: float = Field(..., ge=0.0)


SQL_TABELAS_BASE = """
CREATE TABLE IF NOT EXISTS dim_localidade (
    codigo_ibge VARCHAR PRIMARY KEY,
    nome VARCHAR NOT NULL,
    sigla_uf VARCHAR,
    nivel_geografico VARCHAR,
    latitude DOUBLE,
    longitude DOUBLE,
    area_km2 DOUBLE,
    caminho_geojson VARCHAR,
    atualizado_em TIMESTAMP
);

CREATE TABLE IF NOT EXISTS fato_ato_legislativo (
    ato_id VARCHAR PRIMARY KEY,
    id_origem VARCHAR,
    codigo_ibge VARCHAR,
    esfera VARCHAR,
    fonte VARCHAR,
    casa_legislativa VARCHAR,
    tipo_ato VARCHAR,
    numero VARCHAR,
    ano INTEGER,
    data_publicacao DATE,
    ementa VARCHAR,
    situacao VARCHAR,
    url_origem VARCHAR,
    atualizado_em TIMESTAMP
);

CREATE TABLE IF NOT EXISTS fato_votacao (
    votacao_id VARCHAR PRIMARY KEY,
    ato_id VARCHAR,
    codigo_ibge VARCHAR,
    esfera VARCHAR,
    fonte VARCHAR,
    orgao VARCHAR,
    data_votacao DATE,
    data_hora_registro VARCHAR,
    descricao VARCHAR,
    aprovacao INTEGER,
    resultado VARCHAR,
    votos_sim INTEGER,
    votos_nao INTEGER,
    votos_outros INTEGER,
    url_origem VARCHAR,
    atualizado_em TIMESTAMP
);

CREATE TABLE IF NOT EXISTS fato_votacao_proposicao (
    votacao_id VARCHAR NOT NULL,
    ato_id VARCHAR NOT NULL,
    descricao_efeito VARCHAR,
    PRIMARY KEY (votacao_id, ato_id)
);

CREATE TABLE IF NOT EXISTS fato_ato_tema (
    ato_id VARCHAR NOT NULL,
    tema_codigo VARCHAR,
    tema_nome VARCHAR NOT NULL,
    tema_slug VARCHAR NOT NULL,
    origem VARCHAR NOT NULL,
    relevancia INTEGER,
    PRIMARY KEY (ato_id, tema_slug, origem)
);

CREATE TABLE IF NOT EXISTS fato_alerta (
    alerta_id VARCHAR PRIMARY KEY,
    ato_id VARCHAR,
    votacao_id VARCHAR,
    codigo_ibge VARCHAR,
    palavra_chave VARCHAR,
    categoria VARCHAR,
    severidade VARCHAR,
    trecho VARCHAR,
    criado_em TIMESTAMP,
    enviado BOOLEAN DEFAULT FALSE
);

CREATE TABLE IF NOT EXISTS fato_mencao_geografica (
    entidade_tipo VARCHAR,
    entidade_id VARCHAR,
    codigo_ibge VARCHAR,
    origem_vinculo VARCHAR,
    PRIMARY KEY (entidade_tipo, entidade_id, codigo_ibge)
);

CREATE TABLE IF NOT EXISTS fato_ato_enriquecimento (
    ato_id VARCHAR PRIMARY KEY,
    hash_ementa VARCHAR NOT NULL,
    titulo_amigavel VARCHAR,
    resumo_cidadao VARCHAR,
    palavras_chave VARCHAR[],
    notas_glossario JSON,
    modelo_llm VARCHAR,
    gerado_em TIMESTAMP
);

CREATE TABLE IF NOT EXISTS fato_pauta_legislativa (
    pauta_id VARCHAR PRIMARY KEY,
    fonte VARCHAR,
    esfera VARCHAR,
    casa_legislativa VARCHAR,
    codigo_ibge VARCHAR,
    orgao VARCHAR,
    ato_id VARCHAR,
    rotulo_proposicao VARCHAR,
    titulo_item VARCHAR,
    ementa_item VARCHAR,
    data_prevista DATE,
    hora_prevista VARCHAR,
    situacao VARCHAR,
    url_origem VARCHAR,
    atualizado_em TIMESTAMP
);
"""

_UF_CASE_EXPR = """
CASE
    WHEN {col} = 'BR' THEN 'BR'
    WHEN LEFT({col}, 2) = '11' THEN 'RO'
    WHEN LEFT({col}, 2) = '12' THEN 'AC'
    WHEN LEFT({col}, 2) = '13' THEN 'AM'
    WHEN LEFT({col}, 2) = '14' THEN 'RR'
    WHEN LEFT({col}, 2) = '15' THEN 'PA'
    WHEN LEFT({col}, 2) = '16' THEN 'AP'
    WHEN LEFT({col}, 2) = '17' THEN 'TO'
    WHEN LEFT({col}, 2) = '21' THEN 'MA'
    WHEN LEFT({col}, 2) = '22' THEN 'PI'
    WHEN LEFT({col}, 2) = '23' THEN 'CE'
    WHEN LEFT({col}, 2) = '24' THEN 'RN'
    WHEN LEFT({col}, 2) = '25' THEN 'PB'
    WHEN LEFT({col}, 2) = '26' THEN 'PE'
    WHEN LEFT({col}, 2) = '27' THEN 'AL'
    WHEN LEFT({col}, 2) = '28' THEN 'SE'
    WHEN LEFT({col}, 2) = '29' THEN 'BA'
    WHEN LEFT({col}, 2) = '31' THEN 'MG'
    WHEN LEFT({col}, 2) = '32' THEN 'ES'
    WHEN LEFT({col}, 2) = '33' THEN 'RJ'
    WHEN LEFT({col}, 2) = '35' THEN 'SP'
    WHEN LEFT({col}, 2) = '41' THEN 'PR'
    WHEN LEFT({col}, 2) = '42' THEN 'SC'
    WHEN LEFT({col}, 2) = '43' THEN 'RS'
    WHEN LEFT({col}, 2) = '50' THEN 'MS'
    WHEN LEFT({col}, 2) = '51' THEN 'MT'
    WHEN LEFT({col}, 2) = '52' THEN 'GO'
    WHEN LEFT({col}, 2) = '53' THEN 'DF'
    ELSE NULL
END
"""

SQL_VW_EVENTOS_ACESSIVEIS = f"""
CREATE OR REPLACE VIEW vw_eventos_acessiveis AS
WITH vp_principal AS (
    SELECT
        votacao_id,
        ato_id,
        descricao_efeito
    FROM (
        SELECT
            vp.votacao_id,
            vp.ato_id,
            vp.descricao_efeito,
            ROW_NUMBER() OVER (
                PARTITION BY vp.votacao_id
                ORDER BY
                    CASE WHEN e.ato_id IS NOT NULL THEN 0 ELSE 1 END,
                    CASE WHEN COALESCE(TRIM(a.ementa), '') <> '' THEN 0 ELSE 1 END,
                    vp.ato_id ASC
            ) AS rn
        FROM fato_votacao_proposicao vp
        LEFT JOIN fato_ato_legislativo a ON a.ato_id = vp.ato_id
        LEFT JOIN fato_ato_enriquecimento e ON e.ato_id = vp.ato_id
    )
    WHERE rn = 1
),
temas_por_ato AS (
    SELECT
        ato_id,
        LIST(DISTINCT tema_nome ORDER BY tema_nome) AS topicos,
        LIST(DISTINCT tema_slug ORDER BY tema_slug) AS topicos_slugs
    FROM fato_ato_tema
    GROUP BY ato_id
),
alertas_votacao AS (
    SELECT
        votacao_id,
        COUNT(*)::INTEGER AS total_alertas,
        MAX(
            CASE severidade
                WHEN 'CRITICA' THEN 4
                WHEN 'ALTA' THEN 3
                WHEN 'MEDIA' THEN 2
                WHEN 'BAIXA' THEN 1
                ELSE 0
            END
        )::INTEGER AS peso_severidade,
        ARG_MAX(
            severidade,
            CASE severidade
                WHEN 'CRITICA' THEN 4
                WHEN 'ALTA' THEN 3
                WHEN 'MEDIA' THEN 2
                WHEN 'BAIXA' THEN 1
                ELSE 0
            END
        ) AS severidade,
        ARG_MAX(
            trecho,
            CASE severidade
                WHEN 'CRITICA' THEN 4
                WHEN 'ALTA' THEN 3
                WHEN 'MEDIA' THEN 2
                WHEN 'BAIXA' THEN 1
                ELSE 0
            END
        ) AS trecho_alerta,
        LIST(DISTINCT categoria ORDER BY categoria) AS categorias_alerta,
        LIST(DISTINCT palavra_chave ORDER BY palavra_chave) AS palavras_alerta
    FROM fato_alerta
    WHERE votacao_id IS NOT NULL
    GROUP BY votacao_id
),
alertas_ato AS (
    SELECT
        ato_id,
        COUNT(*)::INTEGER AS total_alertas,
        MAX(
            CASE severidade
                WHEN 'CRITICA' THEN 4
                WHEN 'ALTA' THEN 3
                WHEN 'MEDIA' THEN 2
                WHEN 'BAIXA' THEN 1
                ELSE 0
            END
        )::INTEGER AS peso_severidade,
        ARG_MAX(
            severidade,
            CASE severidade
                WHEN 'CRITICA' THEN 4
                WHEN 'ALTA' THEN 3
                WHEN 'MEDIA' THEN 2
                WHEN 'BAIXA' THEN 1
                ELSE 0
            END
        ) AS severidade,
        ARG_MAX(
            trecho,
            CASE severidade
                WHEN 'CRITICA' THEN 4
                WHEN 'ALTA' THEN 3
                WHEN 'MEDIA' THEN 2
                WHEN 'BAIXA' THEN 1
                ELSE 0
            END
        ) AS trecho_alerta,
        LIST(DISTINCT categoria ORDER BY categoria) AS categorias_alerta,
        LIST(DISTINCT palavra_chave ORDER BY palavra_chave) AS palavras_alerta
    FROM fato_alerta
    WHERE votacao_id IS NULL AND ato_id IS NOT NULL
    GROUP BY ato_id
),
geo_por_entidade AS (
    SELECT
        m.entidade_tipo,
        m.entidade_id,
        LIST(DISTINCT m.codigo_ibge ORDER BY m.codigo_ibge) AS codigos_ibge_relacionados,
        LIST(
            DISTINCT COALESCE(l.sigla_uf, {_UF_CASE_EXPR.format(col='m.codigo_ibge')})
            ORDER BY COALESCE(l.sigla_uf, {_UF_CASE_EXPR.format(col='m.codigo_ibge')})
        ) FILTER (
            WHERE COALESCE(l.sigla_uf, {_UF_CASE_EXPR.format(col='m.codigo_ibge')}) IS NOT NULL
        ) AS ufs_relacionadas,
        BOOL_OR(m.origem_vinculo = 'MENCAO_TEXTUAL') AS possui_mencao_regional
    FROM fato_mencao_geografica m
    LEFT JOIN dim_localidade l ON l.codigo_ibge = m.codigo_ibge
    GROUP BY m.entidade_tipo, m.entidade_id
),
atos_com_votacao AS (
    SELECT DISTINCT ato_id
    FROM (
        SELECT ato_id FROM fato_votacao_proposicao WHERE ato_id IS NOT NULL
        UNION ALL
        SELECT ato_id FROM fato_votacao WHERE ato_id IS NOT NULL
    )
),
eventos_base AS (
    -- 1. Eventos de votação enriquecidos com proposição principal, alertas e linguagem simples
    SELECT
        'VOT:' || v.votacao_id AS evento_id,
        'VOTACAO' AS tipo_evento,
        COALESCE(vp.ato_id, v.ato_id) AS ato_id,
        v.votacao_id AS votacao_id,
        v.fonte AS fonte,
        COALESCE(v.esfera, a.esfera, 'FEDERAL') AS esfera,
        COALESCE(a.casa_legislativa, v.fonte) AS casa_legislativa,
        v.orgao AS orgao,
        CASE
            WHEN a.tipo_ato IS NOT NULL AND a.numero IS NOT NULL AND a.ano IS NOT NULL
                THEN a.tipo_ato || ' ' || a.numero || '/' || CAST(a.ano AS VARCHAR)
            WHEN a.tipo_ato IS NOT NULL AND a.numero IS NOT NULL
                THEN a.tipo_ato || ' ' || a.numero
            WHEN a.tipo_ato IS NOT NULL
                THEN a.tipo_ato
            ELSE v.votacao_id
        END AS rotulo_oficial,
        a.tipo_ato AS tipo_ato,
        a.numero AS numero,
        a.ano AS ano,
        COALESCE(v.data_votacao, a.data_publicacao) AS data_evento,
        COALESCE(
            NULLIF(TRIM(e.titulo_amigavel), ''),
            CASE
                WHEN COALESCE(TRIM(a.ementa), '') <> '' THEN
                    CASE
                        WHEN a.tipo_ato IS NOT NULL AND a.numero IS NOT NULL AND a.ano IS NOT NULL
                            THEN a.tipo_ato || ' ' || a.numero || '/' || CAST(a.ano AS VARCHAR) || ' — ' || LEFT(TRIM(a.ementa), 90)
                        ELSE LEFT(TRIM(a.ementa), 110)
                    END
                ELSE LEFT(COALESCE(NULLIF(TRIM(v.descricao), ''), v.votacao_id), 110)
            END
        ) AS titulo_amigavel,
        COALESCE(
            NULLIF(TRIM(e.resumo_cidadao), ''),
            NULLIF(TRIM(a.ementa), ''),
            NULLIF(TRIM(v.descricao), ''),
            'Votação registrada sem descrição detalhada.'
        ) AS resumo_cidadao,
        NULLIF(TRIM(a.ementa), '') AS ementa_oficial,
        NULLIF(TRIM(v.descricao), '') AS descricao_votacao,
        vp.descricao_efeito AS descricao_efeito,
        v.resultado AS resultado_votacao,
        v.votos_sim AS votos_sim,
        v.votos_nao AS votos_nao,
        v.votos_outros AS votos_outros,
        (COALESCE(v.votos_sim, 0) + COALESCE(v.votos_nao, 0) + COALESCE(v.votos_outros, 0))::INTEGER AS total_votos,
        al.severidade AS severidade,
        COALESCE(al.peso_severidade, 0)::INTEGER AS peso_severidade,
        COALESCE(al.total_alertas, 0)::INTEGER AS total_alertas,
        COALESCE(al.categorias_alerta, []::VARCHAR[]) AS categorias_alerta,
        COALESCE(al.palavras_alerta, []::VARCHAR[]) AS palavras_alerta,
        al.trecho_alerta AS trecho_alerta,
        COALESCE(t.topicos, []::VARCHAR[]) AS topicos,
        COALESCE(t.topicos_slugs, []::VARCHAR[]) AS topicos_slugs,
        COALESCE(e.palavras_chave, al.palavras_alerta, []::VARCHAR[]) AS palavras_chave,
        COALESCE(e.notas_glossario, CAST('[]' AS JSON)) AS notas_glossario,
        e.modelo_llm AS modelo_llm,
        COALESCE(v.codigo_ibge, a.codigo_ibge, 'BR') AS codigo_ibge,
        COALESCE(loc.nome, COALESCE(v.codigo_ibge, a.codigo_ibge, 'BR')) AS localidade_nome,
        COALESCE(loc.sigla_uf, {_UF_CASE_EXPR.format(col="COALESCE(v.codigo_ibge, a.codigo_ibge, 'BR')")}) AS sigla_uf,
        COALESCE(
            geo.codigos_ibge_relacionados,
            [COALESCE(v.codigo_ibge, a.codigo_ibge, 'BR')]
        ) AS codigos_ibge_relacionados,
        COALESCE(
            geo.ufs_relacionadas,
            CASE
                WHEN COALESCE(loc.sigla_uf, {_UF_CASE_EXPR.format(col="COALESCE(v.codigo_ibge, a.codigo_ibge, 'BR')")}) IS NOT NULL
                    THEN [COALESCE(loc.sigla_uf, {_UF_CASE_EXPR.format(col="COALESCE(v.codigo_ibge, a.codigo_ibge, 'BR')")})]
                ELSE []::VARCHAR[]
            END
        ) AS ufs_relacionadas,
        CASE
            WHEN COALESCE(v.esfera, a.esfera, 'FEDERAL') IN ('ESTADUAL', 'MUNICIPAL') THEN 2
            WHEN COALESCE(geo.possui_mencao_regional, FALSE) THEN 1
            ELSE 0
        END::INTEGER AS relevancia_regional,
        (
            COALESCE(v.votos_sim, 0)
            + COALESCE(v.votos_nao, 0)
            + COALESCE(v.votos_outros, 0)
            + (COALESCE(al.total_alertas, 0) * 25)
            + CASE WHEN v.votos_sim IS NOT NULL THEN 50 ELSE 0 END
        )::INTEGER AS repercussao_score,
        COALESCE(v.url_origem, a.url_origem) AS url_origem
    FROM fato_votacao v
    LEFT JOIN vp_principal vp ON vp.votacao_id = v.votacao_id
    LEFT JOIN fato_ato_legislativo a ON a.ato_id = COALESCE(vp.ato_id, v.ato_id)
    LEFT JOIN fato_ato_enriquecimento e ON e.ato_id = COALESCE(vp.ato_id, v.ato_id)
    LEFT JOIN temas_por_ato t ON t.ato_id = COALESCE(vp.ato_id, v.ato_id)
    LEFT JOIN alertas_votacao al ON al.votacao_id = v.votacao_id
    LEFT JOIN dim_localidade loc ON loc.codigo_ibge = COALESCE(v.codigo_ibge, a.codigo_ibge, 'BR')
    LEFT JOIN geo_por_entidade geo
        ON geo.entidade_tipo = 'VOTACAO' AND geo.entidade_id = v.votacao_id

    UNION ALL

    -- 2. Eventos de atos legislativos (com alerta direto ou ainda sem votação associada)
    SELECT
        'ATO:' || a.ato_id AS evento_id,
        'ATO' AS tipo_evento,
        a.ato_id AS ato_id,
        CAST(NULL AS VARCHAR) AS votacao_id,
        a.fonte AS fonte,
        COALESCE(a.esfera, 'FEDERAL') AS esfera,
        COALESCE(a.casa_legislativa, a.fonte) AS casa_legislativa,
        CAST(NULL AS VARCHAR) AS orgao,
        CASE
            WHEN a.tipo_ato IS NOT NULL AND a.numero IS NOT NULL AND a.ano IS NOT NULL
                THEN a.tipo_ato || ' ' || a.numero || '/' || CAST(a.ano AS VARCHAR)
            WHEN a.tipo_ato IS NOT NULL AND a.numero IS NOT NULL
                THEN a.tipo_ato || ' ' || a.numero
            WHEN a.tipo_ato IS NOT NULL
                THEN a.tipo_ato
            ELSE a.ato_id
        END AS rotulo_oficial,
        a.tipo_ato AS tipo_ato,
        a.numero AS numero,
        a.ano AS ano,
        a.data_publicacao AS data_evento,
        COALESCE(
            NULLIF(TRIM(e.titulo_amigavel), ''),
            CASE
                WHEN COALESCE(TRIM(a.ementa), '') <> '' THEN
                    CASE
                        WHEN a.tipo_ato IS NOT NULL AND a.numero IS NOT NULL AND a.ano IS NOT NULL
                            THEN a.tipo_ato || ' ' || a.numero || '/' || CAST(a.ano AS VARCHAR) || ' — ' || LEFT(TRIM(a.ementa), 90)
                        ELSE LEFT(TRIM(a.ementa), 110)
                    END
                ELSE a.ato_id
            END
        ) AS titulo_amigavel,
        COALESCE(
            NULLIF(TRIM(e.resumo_cidadao), ''),
            NULLIF(TRIM(a.ementa), ''),
            'Proposição registrada sem ementa detalhada.'
        ) AS resumo_cidadao,
        NULLIF(TRIM(a.ementa), '') AS ementa_oficial,
        CAST(NULL AS VARCHAR) AS descricao_votacao,
        CAST(NULL AS VARCHAR) AS descricao_efeito,
        a.situacao AS resultado_votacao,
        CAST(NULL AS INTEGER) AS votos_sim,
        CAST(NULL AS INTEGER) AS votos_nao,
        CAST(NULL AS INTEGER) AS votos_outros,
        0::INTEGER AS total_votos,
        al.severidade AS severidade,
        COALESCE(al.peso_severidade, 0)::INTEGER AS peso_severidade,
        COALESCE(al.total_alertas, 0)::INTEGER AS total_alertas,
        COALESCE(al.categorias_alerta, []::VARCHAR[]) AS categorias_alerta,
        COALESCE(al.palavras_alerta, []::VARCHAR[]) AS palavras_alerta,
        al.trecho_alerta AS trecho_alerta,
        COALESCE(t.topicos, []::VARCHAR[]) AS topicos,
        COALESCE(t.topicos_slugs, []::VARCHAR[]) AS topicos_slugs,
        COALESCE(e.palavras_chave, al.palavras_alerta, []::VARCHAR[]) AS palavras_chave,
        COALESCE(e.notas_glossario, CAST('[]' AS JSON)) AS notas_glossario,
        e.modelo_llm AS modelo_llm,
        COALESCE(a.codigo_ibge, 'BR') AS codigo_ibge,
        COALESCE(loc.nome, COALESCE(a.codigo_ibge, 'BR')) AS localidade_nome,
        COALESCE(loc.sigla_uf, {_UF_CASE_EXPR.format(col="COALESCE(a.codigo_ibge, 'BR')")}) AS sigla_uf,
        COALESCE(
            geo.codigos_ibge_relacionados,
            [COALESCE(a.codigo_ibge, 'BR')]
        ) AS codigos_ibge_relacionados,
        COALESCE(
            geo.ufs_relacionadas,
            CASE
                WHEN COALESCE(loc.sigla_uf, {_UF_CASE_EXPR.format(col="COALESCE(a.codigo_ibge, 'BR')")}) IS NOT NULL
                    THEN [COALESCE(loc.sigla_uf, {_UF_CASE_EXPR.format(col="COALESCE(a.codigo_ibge, 'BR')")})]
                ELSE []::VARCHAR[]
            END
        ) AS ufs_relacionadas,
        CASE
            WHEN COALESCE(a.esfera, 'FEDERAL') IN ('ESTADUAL', 'MUNICIPAL') THEN 2
            WHEN COALESCE(geo.possui_mencao_regional, FALSE) THEN 1
            ELSE 0
        END::INTEGER AS relevancia_regional,
        (COALESCE(al.total_alertas, 0) * 25)::INTEGER AS repercussao_score,
        a.url_origem AS url_origem
    FROM fato_ato_legislativo a
    LEFT JOIN fato_ato_enriquecimento e ON e.ato_id = a.ato_id
    LEFT JOIN temas_por_ato t ON t.ato_id = a.ato_id
    LEFT JOIN alertas_ato al ON al.ato_id = a.ato_id
    LEFT JOIN atos_com_votacao av ON av.ato_id = a.ato_id
    LEFT JOIN dim_localidade loc ON loc.codigo_ibge = COALESCE(a.codigo_ibge, 'BR')
    LEFT JOIN geo_por_entidade geo
        ON geo.entidade_tipo = 'ATO' AND geo.entidade_id = a.ato_id
    WHERE al.ato_id IS NOT NULL OR av.ato_id IS NULL

    UNION ALL

    -- 3. Eventos de pautas futuras (Câmara e Senado) com enriquecimento opcional via ato_id
    SELECT
        'PAUTA:' || p.pauta_id AS evento_id,
        'PAUTA' AS tipo_evento,
        p.ato_id AS ato_id,
        CAST(NULL AS VARCHAR) AS votacao_id,
        COALESCE(p.fonte, a.fonte) AS fonte,
        COALESCE(p.esfera, a.esfera, 'FEDERAL') AS esfera,
        COALESCE(
            NULLIF(TRIM(p.casa_legislativa), ''),
            NULLIF(TRIM(a.casa_legislativa), ''),
            CASE
                WHEN UPPER(COALESCE(p.fonte, a.fonte, '')) = 'CAMARA' THEN 'Câmara dos Deputados'
                WHEN UPPER(COALESCE(p.fonte, a.fonte, '')) = 'SENADO' THEN 'Senado Federal'
                ELSE COALESCE(p.fonte, a.fonte)
            END
        ) AS casa_legislativa,
        p.orgao AS orgao,
        COALESCE(
            NULLIF(TRIM(p.rotulo_proposicao), ''),
            CASE
                WHEN a.tipo_ato IS NOT NULL AND a.numero IS NOT NULL AND a.ano IS NOT NULL
                    THEN a.tipo_ato || ' ' || a.numero || '/' || CAST(a.ano AS VARCHAR)
                WHEN a.tipo_ato IS NOT NULL AND a.numero IS NOT NULL
                    THEN a.tipo_ato || ' ' || a.numero
                WHEN a.tipo_ato IS NOT NULL
                    THEN a.tipo_ato
                ELSE p.pauta_id
            END
        ) AS rotulo_oficial,
        a.tipo_ato AS tipo_ato,
        a.numero AS numero,
        a.ano AS ano,
        COALESCE(CAST(p.data_prevista AS DATE), CAST(a.data_publicacao AS DATE)) AS data_evento,
        COALESCE(
            NULLIF(TRIM(e.titulo_amigavel), ''),
            NULLIF(TRIM(p.titulo_item), ''),
            CASE
                WHEN COALESCE(TRIM(COALESCE(p.ementa_item, a.ementa)), '') <> '' THEN
                    CASE
                        WHEN NULLIF(TRIM(p.rotulo_proposicao), '') IS NOT NULL
                            THEN TRIM(p.rotulo_proposicao) || ' — ' || LEFT(TRIM(COALESCE(p.ementa_item, a.ementa)), 90)
                        ELSE LEFT(TRIM(COALESCE(p.ementa_item, a.ementa)), 110)
                    END
                ELSE COALESCE(NULLIF(TRIM(p.rotulo_proposicao), ''), p.pauta_id)
            END
        ) AS titulo_amigavel,
        COALESCE(
            NULLIF(TRIM(e.resumo_cidadao), ''),
            NULLIF(TRIM(p.ementa_item), ''),
            NULLIF(TRIM(a.ementa), ''),
            NULLIF(TRIM(p.titulo_item), ''),
            'Item previsto em pauta legislativa.'
        ) AS resumo_cidadao,
        COALESCE(NULLIF(TRIM(a.ementa), ''), NULLIF(TRIM(p.ementa_item), '')) AS ementa_oficial,
        CAST(NULL AS VARCHAR) AS descricao_votacao,
        CAST(NULL AS VARCHAR) AS descricao_efeito,
        COALESCE(NULLIF(TRIM(p.situacao), ''), 'Prevista') AS resultado_votacao,
        CAST(NULL AS INTEGER) AS votos_sim,
        CAST(NULL AS INTEGER) AS votos_nao,
        CAST(NULL AS INTEGER) AS votos_outros,
        0::INTEGER AS total_votos,
        al.severidade AS severidade,
        COALESCE(al.peso_severidade, 0)::INTEGER AS peso_severidade,
        COALESCE(al.total_alertas, 0)::INTEGER AS total_alertas,
        COALESCE(al.categorias_alerta, []::VARCHAR[]) AS categorias_alerta,
        COALESCE(al.palavras_alerta, []::VARCHAR[]) AS palavras_alerta,
        al.trecho_alerta AS trecho_alerta,
        COALESCE(t.topicos, []::VARCHAR[]) AS topicos,
        COALESCE(t.topicos_slugs, []::VARCHAR[]) AS topicos_slugs,
        COALESCE(e.palavras_chave, al.palavras_alerta, []::VARCHAR[]) AS palavras_chave,
        COALESCE(e.notas_glossario, CAST('[]' AS JSON)) AS notas_glossario,
        e.modelo_llm AS modelo_llm,
        COALESCE(p.codigo_ibge, a.codigo_ibge, 'BR') AS codigo_ibge,
        COALESCE(loc.nome, COALESCE(p.codigo_ibge, a.codigo_ibge, 'BR')) AS localidade_nome,
        COALESCE(loc.sigla_uf, {_UF_CASE_EXPR.format(col="COALESCE(p.codigo_ibge, a.codigo_ibge, 'BR')")}) AS sigla_uf,
        COALESCE(
            geo.codigos_ibge_relacionados,
            [COALESCE(p.codigo_ibge, a.codigo_ibge, 'BR')]
        ) AS codigos_ibge_relacionados,
        COALESCE(
            geo.ufs_relacionadas,
            CASE
                WHEN COALESCE(loc.sigla_uf, {_UF_CASE_EXPR.format(col="COALESCE(p.codigo_ibge, a.codigo_ibge, 'BR')")}) IS NOT NULL
                    THEN [COALESCE(loc.sigla_uf, {_UF_CASE_EXPR.format(col="COALESCE(p.codigo_ibge, a.codigo_ibge, 'BR')")})]
                ELSE []::VARCHAR[]
            END
        ) AS ufs_relacionadas,
        CASE
            WHEN COALESCE(p.esfera, a.esfera, 'FEDERAL') IN ('ESTADUAL', 'MUNICIPAL') THEN 2
            WHEN COALESCE(geo.possui_mencao_regional, FALSE) THEN 1
            ELSE 0
        END::INTEGER AS relevancia_regional,
        (COALESCE(al.total_alertas, 0) * 25)::INTEGER AS repercussao_score,
        COALESCE(p.url_origem, a.url_origem) AS url_origem
    FROM fato_pauta_legislativa p
    LEFT JOIN fato_ato_legislativo a ON a.ato_id = p.ato_id
    LEFT JOIN fato_ato_enriquecimento e ON e.ato_id = p.ato_id
    LEFT JOIN temas_por_ato t ON t.ato_id = p.ato_id
    LEFT JOIN alertas_ato al ON al.ato_id = p.ato_id
    LEFT JOIN dim_localidade loc ON loc.codigo_ibge = COALESCE(p.codigo_ibge, a.codigo_ibge, 'BR')
    LEFT JOIN geo_por_entidade geo
        ON geo.entidade_tipo = 'ATO' AND geo.entidade_id = p.ato_id
    WHERE LOWER(TRIM(COALESCE(p.situacao, ''))) NOT LIKE 'cancelad%'
)
SELECT
    *,
    CASE
        WHEN tipo_evento = 'VOTACAO' THEN 'VOTADO'
        WHEN tipo_evento = 'PAUTA' THEN 'PAUTADO'
        ELSE 'EM_TRAMITACAO'
    END AS estagio_evento,
    NULLIF(
        trim(
            regexp_replace(
                LOWER(strip_accents(COALESCE(casa_legislativa, ''))),
                '[^a-z0-9]+',
                '-',
                'g'
            ),
            '-'
        ),
        ''
    ) AS casa_slug,
    strip_accents(
        LOWER(
            CONCAT_WS(
                ' ',
                rotulo_oficial,
                titulo_amigavel,
                resumo_cidadao,
                ementa_oficial,
                descricao_votacao,
                array_to_string(topicos, ' '),
                array_to_string(palavras_chave, ' '),
                array_to_string(palavras_alerta, ' ')
            )
        )
    ) AS texto_busca_norm
FROM eventos_base;
"""


def _carregar_duckdb_path(settings_path: Path | str) -> Path:
    path = Path(settings_path)
    if not path.exists():
        return Path("data/gold/monitor.duckdb")
    cfg = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
    paths_cfg = cfg.get("paths") or {}
    return Path(paths_cfg.get("duckdb_path", "data/gold/monitor.duckdb"))


def criar_view_eventos_acessiveis(con: duckdb.DuckDBPyConnection) -> None:
    """Garante tabelas base e cria/atualiza `vw_eventos_acessiveis` no DuckDB."""
    con.execute(SQL_TABELAS_BASE)
    con.execute(SQL_VW_EVENTOS_ACESSIVEIS)


def atualizar_views_gold(
    gold_db_path: Path | str | None = None,
    settings_path: Path | str = Path("config/settings.yaml"),
) -> ResumoViewsGold:
    """Atualiza as views analíticas da camada Gold e retorna métricas de sanidade."""
    db_path = Path(gold_db_path) if gold_db_path else _carregar_duckdb_path(settings_path)
    db_path.parent.mkdir(parents=True, exist_ok=True)

    t0 = time.perf_counter()
    with duckdb.connect(str(db_path)) as con:
        criar_view_eventos_acessiveis(con)
        stats = con.execute(
            """
            SELECT
                COUNT(*)::INTEGER AS total_eventos,
                COUNT(*) FILTER (WHERE tipo_evento = 'VOTACAO')::INTEGER AS eventos_votacao,
                COUNT(*) FILTER (WHERE tipo_evento = 'ATO')::INTEGER AS eventos_ato,
                COUNT(*) FILTER (WHERE tipo_evento = 'PAUTA')::INTEGER AS eventos_pauta,
                COUNT(*) FILTER (WHERE total_alertas > 0)::INTEGER AS eventos_com_alerta,
                COUNT(*) FILTER (WHERE notas_glossario IS NOT NULL AND CAST(notas_glossario AS VARCHAR) <> '[]')::INTEGER AS eventos_com_enriquecimento
            FROM vw_eventos_acessiveis
            """
        ).fetchone()
    elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 2)

    resumo = ResumoViewsGold(
        gold_db_path=str(db_path),
        total_eventos=int(stats[0]),
        eventos_votacao=int(stats[1]),
        eventos_ato=int(stats[2]),
        eventos_pauta=int(stats[3]),
        eventos_com_alerta=int(stats[4]),
        eventos_com_enriquecimento=int(stats[5]),
        tempo_criacao_ms=elapsed_ms,
    )
    logger.info("View vw_eventos_acessiveis atualizada | %s", resumo.model_dump())
    return resumo


def benchmark_consultas_view(gold_db_path: Path | str) -> list[dict[str, Any]]:
    """Mede latência das consultas típicas que a API FastAPI executará (read_only=True)."""
    consultas: list[tuple[str, str, list[Any]]] = [
        (
            "feed_paginado_padrao",
            """
            SELECT evento_id, tipo_evento, titulo_amigavel, severidade, data_evento, topicos
            FROM vw_eventos_acessiveis
            ORDER BY peso_severidade DESC, data_evento DESC NULLS LAST
            LIMIT ? OFFSET ?
            """,
            [20, 0],
        ),
        (
            "filtro_combinado_topico_uf_busca",
            """
            SELECT evento_id, rotulo_oficial, titulo_amigavel, severidade, sigla_uf, ufs_relacionadas
            FROM vw_eventos_acessiveis
            WHERE list_contains(topicos_slugs, ?)
              AND severidade IN (?, ?)
              AND texto_busca_norm LIKE ?
            ORDER BY data_evento DESC NULLS LAST, repercussao_score DESC
            LIMIT ? OFFSET ?
            """,
            ["saude", "CRITICA", "ALTA", "%sus%", 20, 0],
        ),
        (
            "contagem_topicos_facetas",
            """
            SELECT
                slug,
                COUNT(*)::INTEGER AS total
            FROM (
                SELECT UNNEST(topicos_slugs) AS slug
                FROM vw_eventos_acessiveis
            )
            GROUP BY slug
            ORDER BY total DESC
            LIMIT 10
            """,
            [],
        ),
    ]

    resultados: list[dict[str, Any]] = []
    with duckdb.connect(str(gold_db_path), read_only=True) as con:
        for nome, sql, params in consultas:
            t0 = time.perf_counter()
            rows = con.execute(sql, params).fetchall()
            duracao_ms = round((time.perf_counter() - t0) * 1000.0, 2)
            resultados.append(
                {
                    "consulta": nome,
                    "linhas": len(rows),
                    "tempo_ms": duracao_ms,
                }
            )
    return resultados


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Atualiza views analíticas Gold no DuckDB")
    parser.add_argument("--settings", type=str, default="config/settings.yaml")
    parser.add_argument("--gold", type=str, default=None, help="Override do caminho do DuckDB")
    parser.add_argument(
        "--benchmark",
        action="store_true",
        help="Executa benchmark de latência (ms) em modo read_only=True após criar a view",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = _parse_args()
    resumo = atualizar_views_gold(gold_db_path=args.gold, settings_path=args.settings)
    saida: dict[str, Any] = {"resumo": resumo.model_dump()}
    if args.benchmark:
        saida["benchmark"] = benchmark_consultas_view(resumo.gold_db_path)
    print(json.dumps(saida, ensure_ascii=False, indent=2))