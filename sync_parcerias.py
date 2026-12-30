#!/usr/bin/env python3
"""Sincronização pública do módulo Gestão de Parcerias (Transferegov.br) para Google Sheets.

Contrato base: OpenAPI 3.1.0, v1.0
Base URL: https://api-publica.transferegov.gestao.gov.br/parcerias
"""

from __future__ import annotations

import hashlib
import json
import logging
import math
import os
import random
import re
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
from typing import Any, Callable, Iterable
from urllib.parse import quote

import gspread
import pandas as pd
import requests
from google.oauth2.service_account import Credentials
from gspread.exceptions import APIError

try:
    from zoneinfo import ZoneInfo

    FUSO_BR = ZoneInfo("America/Sao_Paulo")
except Exception:
    FUSO_BR = timezone(timedelta(hours=-3))

COLUNA_ATUALIZACAO = "ultima_atualizacao_efetiva"
URL_DETALHAMENTO_PARCERIA = (
    "https://parcerias.transferegov.sistema.gov.br/"
    "ep-atos-prep-web/atos-prep/proposta/detalhamento/"
)
_NUM_RE = re.compile(
    r"^(?:R\$\s*)?-?(?:\d+|\d{1,3}(?:\.\d{3})+)(?:,\d+)?$|^-?\d+(?:\.\d+)?$"
)

# =============================================================================
# CONFIGURAÇÃO SELETIVA DOS 20 ENDPOINTS SUPORTADOS
# =============================================================================
# Ajuste True/False conforme o escopo desejado da planilha.
ENDPOINTS_ATIVOS: dict[str, bool] = {
    # 1. Controle de carga (compara com a aba _controle antes de baixar dados)
    "data-atualizacao": True,
    # 2. Emendas parlamentares por CNPJ (ATENÇÃO: rota usa underline "_")
    "beneficiario_emenda_parlamentar": True,
    # 3. Indicações de beneficiário (depende de beneficiario_emenda_parlamentar)
    "indicacao-beneficiario-emenda-parlamentar": True,
    # 4. Propostas por cnpj_ente_recebedor (e cd_ibge_recebedor se FILTRAR_POR_IBGE=true)
    "proposta": True,
    # 5. Programas (alimentado por proposta e beneficiario_emenda_parlamentar)
    "programa": True,
    # 6. Metas da proposta (depende de proposta; extrai etapas_proposta)
    "meta-proposta": True,
    # 7. Itens da proposta (depende de id_etapa_proposta vindo de meta-proposta)
    "item-proposta": True,
    # 8. Cronograma de desembolso (depende de proposta)
    "cronograma-desembolso": True,
    # 9. Análises da proposta (depende de proposta; extrai tipos_analise)
    "analise-proposta": True,
    # 10. Resultados/indicadores da proposta (depende de proposta)
    "proposta-resultado-indicador": True,
    # 11. Distribuição de recurso (depende de proposta e opcionalmente beneficiario)
    "distribuicao-recurso-proposta": True,
    # 12. Parcerias (depende de proposta; extrai publicacoes_parceria)
    "parceria": True,
    # 13. Empenhos da parceria (depende de parceria)
    "empenho-parceria": True,
    # 14. Documentos hábeis (depende de parceria)
    "documento-habil": True,
    # 15. Ordens de pagamento (depende de id_documento_habil vindo de documento-habil)
    "ordem-pagamento": True,
    # 16. Contas da parceria (depende de parceria; extrai classificacoes_ingresso)
    "parceria-conta": True,
    # 17. Extrato bancário (depende de id_parceria_conta vindo de parceria-conta)
    "extrato-bancario": True,
    # 18. Ordens de pagamento de parceria - OPP (depende de id_conta_gf de parceria-conta)
    "opp": True,
    # 19. Histórico de parceria (depende de parceria; lotes separados por vírgula)
    "historico-parceria": True,
    # 20. Histórico de proposta (depende de id_historico_parceria; lotes por vírgula)
    "historico-proposta": True,
}

# Se True, busca pais desativados apenas em memória para obter IDs de filhos ativos
# (sem gravar a aba do pai no Sheets). Se False, desativa os filhos com aviso no log.
BUSCAR_PAIS_EM_MEMORIA_SE_DESATIVADO: bool = True

# Se True, complementa /distribuicao-recurso-proposta consultando também por
# id_beneficiario_emenda_parlamentar e deduplicando pela PK.
CONSULTAR_DISTRIBUICAO_POR_BENEFICIARIO: bool = True

# Endpoints cuja falha fatal (quando habilitados) gera exit code != 0.
ENDPOINTS_OBRIGATORIOS: set[str] = {
    "data-atualizacao",
    "beneficiario_emenda_parlamentar",
    "proposta",
    "parceria",
}

# Controle de geração das abas filhas normalizadas a partir de arrays embutidos.
EXTRAIR_ABAS_FILHAS: dict[str, bool] = {
    "beneficiario_indicacao": True,
    "interveniente_proposta": True,
    "categoria_despesa_proposta": True,
    "programa_ufs": True,
    "programa_atende_a": True,
    "programa_categorias": True,
    "programa_resultados": True,
    "programa_indicadores": True,
    "etapa_proposta": True,
    "tipo_analise_proposta": True,
    "publicacao_parceria": True,
    "classificacao_ingresso": True,
}

# =============================================================================
# CONSTANTES DA API E DO GOOGLE SHEETS
# =============================================================================
BASE_URL = "https://api-publica.transferegov.gestao.gov.br/parcerias"
TAMANHO_PAGINA = 200
MAX_IDS_POR_LOTE = 50
MAX_CHARS_PARAM_LOTE = 1800  # margem segura para limite de tamanho de URL

REQUEST_TIMEOUT = (15, 60)  # (connect, read) em segundos
MAX_HTTP_RETRIES = 5
HTTP_RETRY_STATUS = frozenset({429, 500, 502, 503, 504})
HTTP_BACKOFF_BASE = 1.5
HTTP_MAX_RETRY_AFTER = 60.0

MAX_SHEETS_RETRIES = 5
SHEETS_RETRY_STATUS = frozenset({429, 500, 503})
SHEETS_WRITE_DELAY_SECONDS = 1.1
SHEETS_CHUNK_ROWS = 5000
MAX_CELL_CHARS = 49_000  # limite do Google Sheets é 50.000 caracteres/célula

GOOGLE_SHEETS_SCOPES = ["https://www.googleapis.com/auth/spreadsheets"]
ABA_CONTROLE = "_controle"

# Aba consolidada (1 linha por proposta, LEFT JOIN com parceria e agregações 1:N)
GERAR_ABA_CONSOLIDADO: bool = True
ABA_CONSOLIDADO = "consolidado"

COLUNAS_PRIORITARIAS_CONSOLIDADO: tuple[str, ...] = (
    # Ordem prioritária de consulta rápida
    "ultima_atualizacao_efetiva",
    "nm_parlamentar_proposta",
    "tx_conta",
    "nm_banco",
    "nr_emenda_proposta",
    "vl_saldo_conta_investimento_total",
    "dt_referencia_saldo_investimento_max",
    "id_proposta",
    "nm_programa",
    "ds_objeto",
    "cd_parceria",
    "in_situacao_parceria",
    # Identificação (programa -> proposta -> parceria)
    "id_programa",
    "cd_programa",
    "ano_programa",
    "tp_instrumento",
    "sg_ente_repassador",
    "situacao_proposta",
    "cnpj_ente_recebedor",
    "nm_ente_recebedor",
    "dt_proposta",
    "vl_total_planejamento_gastos",
    "nr_vlr_total",
    "qtd_parcerias",
    "id_parceria",
    "nu_externo",
    "cd_processo_sei",
    "dh_assinatura",
    "in_situacao_autorizacao_execucao",
    # Contas e saldos
    "qtd_contas",
    "nm_agencia",
    "tx_numero",
    "tp_conta",
    "vl_saldo_conta_corrente_total",
    "dt_referencia_saldo_conta_corrente_max",
    # Extrato e ingressos
    "qtd_lancamentos_extrato",
    "dt_movimento_extrato_max",
    "vl_extrato_credito",
    "vl_extrato_debito",
    "vl_extrato_por_transacao",
    "vl_classificado_total",
    "vl_nao_classificado_total",
    "vl_captado_aprovado_total",
    "vl_aguardando_analise_total",
    # Emendas parlamentares (proposta + programa filtrado por CNPJ)
    "in_tipo_emenda_parlamentar_proposta",
    "in_tipo_gnd",
    "in_tipo_distribuicao",
    "vl_emenda_proposta_total",
    "vl_emenda_prog_gnd3_total",
    "vl_emenda_prog_gnd4_total",
    "vl_emenda_prog_total",
    "nm_solicitante_emenda",
    "tp_solicitante_emenda",
    # Categorias e classificação de despesa
    "categoria_despesa_proposta",
    "subcategoria_despesa_proposta",
    "categoria_despesa_programa",
    "subcategoria_despesa_programa",
    "in_categoria_despesa",
    "nm_classificacao_despesa_1",
    "nm_classificacao_despesa_2",
    "nm_classificacao_despesa_path",
    "qtd_itens_proposta",
    "vl_total_itens_proposta",
    # Execução financeira (empenho / DH / OP / OPP)
    "qtd_empenhos",
    "nr_empenho",
    "numero_nota_empenho_gerada",
    "in_situacao_siafi",
    "autor_emenda",
    "vl_empenho_total",
    "vl_operacao_empenho_total",
    "qtd_documentos_habeis",
    "nr_documento_habil",
    "vl_documento_habil_total",
    "qtd_ordens_pagamento",
    "nr_ordem_pagamento",
    "nr_ordem_bancaria",
    "vl_ordem_pagamento_total",
    "dt_emissao_ordem_bancaria_max",
    "qtd_opps",
    # Publicação, cronograma, análise e indicadores
    "dt_publicacao_max",
    "ds_numero_dou",
    "ds_url_documento_publicado",
    "vl_cronograma_total",
    "vl_cronograma_por_origem",
    "dh_ultima_analise",
    "in_fase_ultima_analise",
    "in_resultado_ultima_analise",
    "tp_ultima_analise",
    "qtd_resultados_indicadores",
)

# Mapeamento endpoint -> nome da aba principal
ABAS_PRINCIPAIS: dict[str, str] = {
    "beneficiario_emenda_parlamentar": "beneficiario_emenda_parlamentar",
    "indicacao-beneficiario-emenda-parlamentar": "indicacao_beneficiario",
    "proposta": "proposta",
    "programa": "programa",
    "meta-proposta": "meta_proposta",
    "item-proposta": "item_proposta",
    "cronograma-desembolso": "cronograma_desembolso",
    "analise-proposta": "analise_proposta",
    "proposta-resultado-indicador": "proposta_resultado_indicador",
    "distribuicao-recurso-proposta": "distribuicao_recurso_proposta",
    "parceria": "parceria",
    "empenho-parceria": "empenho_parceria",
    "documento-habil": "documento_habil",
    "ordem-pagamento": "ordem_pagamento",
    "parceria-conta": "parceria_conta",
    "extrato-bancario": "extrato_bancario",
    "opp": "opp",
    "historico-parceria": "historico_parceria",
    "historico-proposta": "historico_proposta",
}

# Chaves primárias oficiais de cada endpoint de listagem
PKS_ENDPOINTS: dict[str, str] = {
    "beneficiario_emenda_parlamentar": "id_beneficiario_emenda_parlamentar_programa",
    "indicacao-beneficiario-emenda-parlamentar": "id_indicacao_beneficiario_emenda_parlamentar",
    "proposta": "id_proposta",
    "programa": "id_programa",
    "meta-proposta": "id_meta_proposta",
    "item-proposta": "id_item_proposta",
    "cronograma-desembolso": "id_proposta_cronograma_item",
    "analise-proposta": "id_analise_proposta",
    "proposta-resultado-indicador": "id_proposta_resultado_indicador",
    "distribuicao-recurso-proposta": "id_distribuicao_recurso_proposta",
    "parceria": "id_parceria",
    "empenho-parceria": "id_empenho_parceria",
    "documento-habil": "id_documento_habil",
    "ordem-pagamento": "id_op",
    "parceria-conta": "id_parceria_conta",
    "extrato-bancario": "id_extrato_bancario",
    "opp": "id_opp",
    "historico-parceria": "id_historico_parceria",
    "historico-proposta": "id_historico_proposta",
}

# Dependências obrigatórias na cascata (filho -> pais necessários)
DEPENDENCIAS_OBRIGATORIAS: dict[str, tuple[str, ...]] = {
    "indicacao-beneficiario-emenda-parlamentar": ("beneficiario_emenda_parlamentar",),
    "meta-proposta": ("proposta",),
    "item-proposta": ("meta-proposta",),
    "cronograma-desembolso": ("proposta",),
    "analise-proposta": ("proposta",),
    "proposta-resultado-indicador": ("proposta",),
    "distribuicao-recurso-proposta": ("proposta",),
    "parceria": ("proposta",),
    "empenho-parceria": ("parceria",),
    "documento-habil": ("parceria",),
    "ordem-pagamento": ("documento-habil",),
    "parceria-conta": ("parceria",),
    "extrato-bancario": ("parceria-conta",),
    "opp": ("parceria-conta",),
    "historico-parceria": ("parceria",),
    "historico-proposta": ("historico-parceria",),
}

# Fontes múltiplas/opcionais: programa precisa de pelo menos uma das fontes.
DEPENDENCIAS_ALTERNATIVAS: dict[str, tuple[str, ...]] = {
    "programa": ("proposta", "beneficiario_emenda_parlamentar"),
}

# Abas filhas pertencentes a cada endpoint pai (para proteção em caso de falha do pai)
FILHAS_POR_ENDPOINT: dict[str, tuple[str, ...]] = {
    "beneficiario_emenda_parlamentar": ("beneficiario_indicacao",),
    "proposta": ("interveniente_proposta", "categoria_despesa_proposta"),
    "programa": (
        "programa_ufs",
        "programa_atende_a",
        "programa_categorias",
        "programa_resultados",
        "programa_indicadores",
    ),
    "meta-proposta": ("etapa_proposta",),
    "analise-proposta": ("tipo_analise_proposta",),
    "parceria": ("publicacao_parceria",),
    "parceria-conta": ("classificacao_ingresso",),
}

# Regras para forçar colunas de códigos/identificadores como texto (sem perda de zeros)
PREFIXOS_COLUNA_TEXTO: tuple[str, ...] = (
    "id_",
    "cd_",
    "cnpj_",
    "nr_cnpj_",
    "nr_cpf_cnpj_",
    "nu_",
)

NOMES_COLUNA_TEXTO: frozenset[str] = frozenset(
    {
        "id",
        "cnpj",
        "nr_empenho",
        "numero_empenho",
        "tx_conta",
        "tx_conta_corrente",
        "tx_conta_investimento",
        "tx_numero",
        "tx_agencia",
        "tx_banco",
        "nr_ordem_bancaria",
        "cd_processo_sei",
        "nr_vlr_total",
        "prazo_limite_captacao_recursos",
        "nr_cpf_cnpj_beneficiario_mascarado",
    }
)

# Nota: os typos literais abaixo são preservados exatamente como vêm da API:
# - /programa: expiracao_prog_beneficiario_espotaneo
# - /programa: vincula_resultados_esperados_indicadores_progama
# - /parceria-conta (classificacoes_ingresso): tx_descricao_classificao_ingresso_tipo

logger = logging.getLogger("sync_parcerias")


# =============================================================================
# EXCEÇÕES E CONFIGURAÇÃO
# =============================================================================
class ApiClientError(RuntimeError):
    """Erro não recuperável ou persistente ao consultar a API do Transferegov."""

    def __init__(self, message: str, status_code: int | None = None) -> None:
        super().__init__(message)
        self.status_code = status_code


@dataclass(frozen=True)
class Config:
    google_credentials_json: str
    spreadsheet_id: str
    cnpj_ente_recebedor: str  # um ou mais CNPJs (14 dígitos) separados por vírgula
    cd_ibge_recebedor: int | None
    filtrar_por_ibge: bool
    forcar_atualizacao: bool

    @property
    def cnpjs_ente_recebedor(self) -> tuple[str, ...]:
        return normalizar_lista_cnpjs(self.cnpj_ente_recebedor)


def parse_bool_env(valor: str | None, default: bool = False) -> bool:
    if valor is None or valor.strip() == "":
        return default
    normalizado = valor.strip().lower()
    if normalizado in {"true", "1", "yes", "y", "sim", "s"}:
        return True
    if normalizado in {"false", "0", "no", "n", "nao", "não"}:
        return False
    raise ValueError(f"Valor booleano inválido em variável de ambiente: {valor!r}")


def normalizar_cnpj(valor: str) -> str:
    """Remove caracteres não numéricos e valida exatamente 14 dígitos (^[0-9]{14}$)."""
    if not isinstance(valor, str):
        raise ValueError("CNPJ deve ser uma string.")
    cnpj = re.sub(r"\D", "", valor)
    if not re.fullmatch(r"[0-9]{14}", cnpj):
        raise ValueError(
            f"CNPJ_ENTE_RECEBEDOR inválido após normalização: esperado 14 dígitos, obtido {len(cnpj)}."
        )
    return cnpj


def normalizar_lista_cnpjs(valor: str) -> tuple[str, ...]:
    """Aceita um ou mais CNPJs separados por vírgula, ponto e vírgula ou quebra de linha."""
    if not isinstance(valor, str):
        raise ValueError("CNPJ_ENTE_RECEBEDOR deve ser uma string.")
    partes = [p.strip() for p in re.split(r"[,;\n]+", valor) if p.strip()]
    if not partes:
        raise ValueError("CNPJ_ENTE_RECEBEDOR não contém nenhum CNPJ válido.")
    vistos: dict[str, None] = {}
    for parte in partes:
        vistos[normalizar_cnpj(parte)] = None
    return tuple(vistos.keys())


def carregar_config() -> Config:
    creds = os.environ.get("GOOGLE_CREDENTIALS_JSON", "").strip()
    if not creds:
        raise ValueError("Variável de ambiente obrigatória ausente: GOOGLE_CREDENTIALS_JSON")

    spreadsheet_id = os.environ.get("SPREADSHEET_ID", "").strip()
    if not spreadsheet_id:
        raise ValueError("Variável de ambiente obrigatória ausente: SPREADSHEET_ID")

    cnpj_raw = os.environ.get("CNPJ_ENTE_RECEBEDOR", "").strip()
    if not cnpj_raw:
        raise ValueError("Variável de ambiente obrigatória ausente: CNPJ_ENTE_RECEBEDOR")
    cnpj = ",".join(normalizar_lista_cnpjs(cnpj_raw))

    cd_ibge_raw = os.environ.get("CD_IBGE_RECEBEDOR", "").strip()
    cd_ibge: int | None = None
    if cd_ibge_raw:
        if not re.fullmatch(r"\d+", cd_ibge_raw):
            raise ValueError("CD_IBGE_RECEBEDOR deve conter apenas dígitos inteiros.")
        cd_ibge = int(cd_ibge_raw)

    filtrar_por_ibge = parse_bool_env(os.environ.get("FILTRAR_POR_IBGE"), default=False)
    if filtrar_por_ibge and cd_ibge is None:
        raise ValueError(
            "FILTRAR_POR_IBGE=true exige que CD_IBGE_RECEBEDOR esteja definido."
        )

    forcar_atualizacao = parse_bool_env(os.environ.get("FORCAR_ATUALIZACAO"), default=False)

    return Config(
        google_credentials_json=creds,
        spreadsheet_id=spreadsheet_id,
        cnpj_ente_recebedor=cnpj,
        cd_ibge_recebedor=cd_ibge,
        filtrar_por_ibge=filtrar_por_ibge,
        forcar_atualizacao=forcar_atualizacao,
    )


def agora_utc_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def mascarar_cnpj(cnpj: str) -> str:
    if len(cnpj) != 14:
        return "***"
    return f"**.***.***/****-{cnpj[-2:]}"


# =============================================================================
# UTILITÁRIOS DE LOTE, DEDUPLICAÇÃO E NORMALIZAÇÃO
# =============================================================================
def gerar_lotes_ids(
    ids: Iterable[Any],
    max_itens: int = MAX_IDS_POR_LOTE,
    max_chars: int = MAX_CHARS_PARAM_LOTE,
) -> list[str]:
    """Agrupa IDs únicos em strings separadas por vírgula respeitando limites de lote e URL."""
    unicos = sorted(
        {
            _id_como_texto(item)
            for item in ids
            if item is not None and str(item).strip() != ""
        },
        key=lambda x: (len(x), x),
    )
    if not unicos:
        return []

    lotes: list[str] = []
    lote_atual: list[str] = []
    tamanho_atual = 0

    for item in unicos:
        adicional = len(item) if not lote_atual else len(item) + 1  # +1 para vírgula
        excede_itens = len(lote_atual) >= max_itens
        excede_chars = bool(lote_atual) and (tamanho_atual + adicional > max_chars)

        if excede_itens or excede_chars:
            lotes.append(",".join(lote_atual))
            lote_atual = [item]
            tamanho_atual = len(item)
        else:
            lote_atual.append(item)
            tamanho_atual += adicional

    if lote_atual:
        lotes.append(",".join(lote_atual))

    return lotes


def _id_como_texto(valor: Any) -> str:
    if isinstance(valor, float) and valor.is_integer():
        return str(int(valor))
    return str(valor).strip()


def coletar_ids_unicos(registros: Iterable[dict[str, Any]], *campos: str) -> list[str]:
    """Extrai IDs únicos não nulos tentando os campos na ordem informada."""
    encontrados: set[str] = set()
    for reg in registros:
        if not isinstance(reg, dict):
            continue
        for campo in campos:
            val = reg.get(campo)
            if val is not None and str(val).strip() != "":
                encontrados.add(_id_como_texto(val))
                break
    return sorted(encontrados)


def deduplicar_por_pk(registros: list[dict[str, Any]], pk: str) -> list[dict[str, Any]]:
    """Deduplica registros pela chave primária mantendo a última ocorrência."""
    if not registros:
        return []

    por_pk: dict[str, dict[str, Any]] = {}
    sem_pk: list[dict[str, Any]] = []

    for reg in registros:
        valor_pk = reg.get(pk)
        if valor_pk is None or str(valor_pk).strip() == "":
            sem_pk.append(reg)
            continue
        por_pk[_id_como_texto(valor_pk)] = reg

    if sem_pk:
        logger.warning(
            "Encontrados %d registro(s) sem chave primária '%s' preenchida (mantidos sem deduplicar).",
            len(sem_pk),
            pk,
        )

    return list(por_pk.values()) + sem_pk


def achatar_dicionario(obj: dict[str, Any], prefixo: str) -> dict[str, Any]:
    """Achata um dicionário aninhado usando prefixo_<chave>."""
    resultado: dict[str, Any] = {}
    for chave, valor in obj.items():
        nova_chave = f"{prefixo}_{chave}" if prefixo else str(chave)
        if isinstance(valor, dict):
            resultado.update(achatar_dicionario(valor, nova_chave))
        elif isinstance(valor, list):
            resultado[nova_chave] = json.dumps(valor, ensure_ascii=False)
        else:
            resultado[nova_chave] = valor
    return resultado


def separar_array_aninhado(
    registros_pai: list[dict[str, Any]],
    campo_array: str,
    campos_fk: tuple[str, ...],
    extrair_filhos: bool = True,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Remove um array embutido dos registros pai e opcionalmente gera registros filhos."""
    pais_limpos: list[dict[str, Any]] = []
    filhos: list[dict[str, Any]] = []

    for reg in registros_pai:
        copia_pai = dict(reg)
        itens = copia_pai.pop(campo_array, None)
        pais_limpos.append(copia_pai)

        if not extrair_filhos or not isinstance(itens, list):
            continue

        fks = {fk: reg.get(fk) for fk in campos_fk if fk in reg}
        for item in itens:
            if item is None:
                continue
            if isinstance(item, dict):
                linha_filha = dict(fks)
                for chave, valor in item.items():
                    if isinstance(valor, dict):
                        linha_filha.update(achatar_dicionario(valor, chave))
                    elif isinstance(valor, list):
                        linha_filha[chave] = json.dumps(valor, ensure_ascii=False)
                    else:
                        linha_filha[chave] = valor
                filhos.append(linha_filha)
            else:
                # Suporta arrays de escalares (ex.: ["RS", "SC"])
                linha_filha = dict(fks)
                linha_filha["valor"] = item
                filhos.append(linha_filha)

    return pais_limpos, filhos


def normalizar_objetos_embutidos(
    registros: list[dict[str, Any]],
    campos_dict: tuple[str, ...] = (),
) -> list[dict[str, Any]]:
    """Achata objetos dict embutidos (ex.: classificacao_despesa em /item-proposta)."""
    saida: list[dict[str, Any]] = []
    for reg in registros:
        linha: dict[str, Any] = {}
        for chave, valor in reg.items():
            if chave in campos_dict:
                if isinstance(valor, dict):
                    linha.update(achatar_dicionario(valor, chave))
                # Quando null/ausente, remove a chave crua para manter colunas limpas
            elif isinstance(valor, dict):
                linha.update(achatar_dicionario(valor, chave))
            else:
                linha[chave] = valor
        saida.append(linha)
    return saida


def eh_coluna_texto(coluna: str) -> bool:
    col = coluna.strip().lower()
    if col in NOMES_COLUNA_TEXTO:
        return True
    return col.startswith(PREFIXOS_COLUNA_TEXTO)


def _truncar_texto(texto: str, coluna: str, avisos: list[str]) -> str:
    if len(texto) > MAX_CELL_CHARS:
        avisos.append(f"{coluna} ({len(texto)} -> {MAX_CELL_CHARS} chars)")
        return texto[:MAX_CELL_CHARS]
    return texto


def sanitizar_valor_celula(valor: Any, coluna: str, avisos_truncamento: list[str]) -> Any:
    """Converte um valor para tipo seguro aceito pelo gspread com value_input_option='RAW'."""
    if isinstance(valor, (list, dict)):
        texto = json.dumps(valor, ensure_ascii=False)
        return _truncar_texto(texto, coluna, avisos_truncamento)

    if valor is None:
        return ""

    if isinstance(valor, bool):
        return valor

    try:
        if pd.isna(valor):
            return ""
    except (TypeError, ValueError):
        pass

    if isinstance(valor, float) and (math.isnan(valor) or math.isinf(valor)):
        return ""

    if eh_coluna_texto(coluna):
        if isinstance(valor, int):
            texto = str(valor)
        elif isinstance(valor, float):
            texto = str(int(valor)) if valor.is_integer() else str(valor)
        else:
            texto = str(valor)
        return _truncar_texto(texto, coluna, avisos_truncamento)

    if isinstance(valor, (int, float)):
        return valor

    if isinstance(valor, Decimal):
        if not valor.is_finite():
            return ""
        return float(valor)

    return _truncar_texto(str(valor), coluna, avisos_truncamento)


def construir_matriz_sheets(
    registros: list[dict[str, Any]],
    pk: str | None = None,
    colunas_prioritarias: tuple[str, ...] = (),
    colunas_fallback: list[str] | None = None,
) -> tuple[list[list[Any]], list[str]]:
    """Transforma registros em matriz tabular [cabeçalho, ...linhas] segura para gspread."""
    if not registros:
        cabecalhos = colunas_fallback or ([pk] if pk else [])
        return ([cabecalhos] if cabecalhos else []), []

    df = pd.DataFrame(registros, dtype=object)

    # Ordena colunas: PK primeiro, depois FKs/prioritárias, depois demais na ordem observada
    ordem_preferencial = []
    if pk and pk in df.columns:
        ordem_preferencial.append(pk)
    for col in colunas_prioritarias:
        if col in df.columns and col not in ordem_preferencial:
            ordem_preferencial.append(col)
    restantes = [col for col in df.columns if col not in ordem_preferencial]
    colunas = ordem_preferencial + restantes
    df = df[colunas]

    avisos_truncamento: list[str] = []
    matriz: list[list[Any]] = [list(colunas)]

    for linha_dict in df.to_dict(orient="records"):
        matriz.append(
            [
                sanitizar_valor_celula(linha_dict.get(col), col, avisos_truncamento)
                for col in colunas
            ]
        )

    return matriz, avisos_truncamento


def deve_atualizar_dados(
    data_api: str | None,
    data_salva: str | None,
    forcar_atualizacao: bool,
    status_anterior: str | None = None,
) -> bool:
    """Decide se é necessário reprocessar os endpoints com base em /data-atualizacao."""
    if forcar_atualizacao:
        return True
    if not data_api or str(data_api).strip() == "":
        return True
    if not data_salva or str(data_salva).strip() == "":
        return True
    if str(data_api).strip() != str(data_salva).strip():
        return True
    if status_anterior is not None and status_anterior.strip() not in ("", "SUCESSO"):
        return True
    return False


# =============================================================================
# RESOLUÇÃO DE DEPENDÊNCIAS DE ENDPOINTS_ATIVOS
# =============================================================================
def resolver_plano_execucao(
    endpoints_ativos: dict[str, bool],
    buscar_pais_em_memoria: bool = BUSCAR_PAIS_EM_MEMORIA_SE_DESATIVADO,
) -> tuple[set[str], set[str], dict[str, str]]:
    """Retorna (gravar_no_sheets, somente_memoria, ignorados_motivo)."""
    gravar = {ep for ep, ativo in endpoints_ativos.items() if ativo and ep != "data-atualizacao"}
    somente_memoria: set[str] = set()
    ignorados: dict[str, str] = {}

    if buscar_pais_em_memoria:
        mudou = True
        while mudou:
            mudou = False
            candidatos = gravar | somente_memoria
            for ep in list(candidatos):
                for pai in DEPENDENCIAS_OBRIGATORIAS.get(ep, ()):
                    if pai not in gravar and pai not in somente_memoria:
                        somente_memoria.add(pai)
                        logger.warning(
                            "Endpoint pai '%s' está desativado em ENDPOINTS_ATIVOS, mas será "
                            "consultado apenas em memória para alimentar '%s' (não será gravado).",
                            pai,
                            ep,
                        )
                        mudou = True
                alternativas = DEPENDENCIAS_ALTERNATIVAS.get(ep)
                if alternativas and not any(p in candidatos for p in alternativas):
                    pai_fallback = alternativas[0]
                    somente_memoria.add(pai_fallback)
                    logger.warning(
                        "Nenhuma fonte de '%s' está ativa; '%s' será consultado apenas em memória.",
                        ep,
                        pai_fallback,
                    )
                    mudou = True
    else:
        mudou = True
        while mudou:
            mudou = False
            for ep in list(gravar):
                faltando = [p for p in DEPENDENCIAS_OBRIGATORIAS.get(ep, ()) if p not in gravar]
                alternativas = DEPENDENCIAS_ALTERNATIVAS.get(ep)
                sem_alternativa = bool(alternativas) and not any(p in gravar for p in alternativas)
                if faltando or sem_alternativa:
                    gravar.remove(ep)
                    motivo = (
                        f"Pai(s) desativado(s): {', '.join(faltando)}"
                        if faltando
                        else f"Nenhuma fonte ativa entre: {', '.join(alternativas or ())}"
                    )
                    ignorados[ep] = motivo
                    logger.warning("Endpoint '%s' ignorado (%s).", ep, motivo)
                    mudou = True

    return gravar, somente_memoria, ignorados


# =============================================================================
# CLIENTE HTTP DA API PÚBLICA DO TRANSFEREGOV
# =============================================================================
class TransferegovClient:
    def __init__(
        self,
        base_url: str = BASE_URL,
        session: requests.Session | None = None,
        tamanho_pagina: int = TAMANHO_PAGINA,
        max_retries: int = MAX_HTTP_RETRIES,
        timeout: tuple[int, int] = REQUEST_TIMEOUT,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.session = session or requests.Session()
        self.session.headers.update({"Accept": "application/json"})
        self.tamanho_pagina = max(1, min(200, int(tamanho_pagina)))
        self.max_retries = max_retries
        self.timeout = timeout
        self.sleep_fn = sleep_fn

    def _calcular_espera(self, tentativa: int, retry_after_header: str | None = None) -> float:
        if retry_after_header:
            try:
                espera = float(retry_after_header.strip())
                return max(0.0, min(espera, HTTP_MAX_RETRY_AFTER))
            except ValueError:
                pass
        base = HTTP_BACKOFF_BASE * (2 ** tentativa)
        jitter = random.uniform(0.0, 0.5)
        return min(base + jitter, HTTP_MAX_RETRY_AFTER)

    def _requisitar_json(self, endpoint: str, params: dict[str, Any] | None = None) -> dict[str, Any]:
        url = f"{self.base_url}/{endpoint.lstrip('/')}"
        ultimo_erro: Exception | None = None

        for tentativa in range(self.max_retries):
            try:
                resp = self.session.get(url, params=params, timeout=self.timeout)
            except (requests.exceptions.Timeout, requests.exceptions.ConnectionError) as exc:
                ultimo_erro = exc
                if tentativa == self.max_retries - 1:
                    break
                espera = self._calcular_espera(tentativa)
                logger.warning(
                    "Falha de rede/timeout em /%s (tentativa %d/%d). Aguardando %.1fs: %s",
                    endpoint,
                    tentativa + 1,
                    self.max_retries,
                    espera,
                    type(exc).__name__,
                )
                self.sleep_fn(espera)
                continue

            if resp.status_code == 200:
                try:
                    payload = resp.json()
                except ValueError as exc:
                    raise ApiClientError(
                        f"Resposta JSON inválida em /{endpoint}.", status_code=200
                    ) from exc
                if not isinstance(payload, dict):
                    raise ApiClientError(
                        f"Formato inesperado em /{endpoint}: esperado objeto JSON.",
                        status_code=200,
                    )
                return payload

            if resp.status_code == 422:
                try:
                    corpo = resp.json()
                    detail = corpo.get("detail", corpo)
                except ValueError:
                    detail = resp.text[:1000]
                detail_str = str(detail)[:1000]
                logger.error(
                    "HTTP 422 (validação) em /%s com params=%s | detail=%s",
                    endpoint,
                    list((params or {}).keys()),
                    detail_str,
                )
                raise ApiClientError(
                    f"HTTP 422 em /{endpoint}: {detail_str}",
                    status_code=422,
                )

            if resp.status_code in HTTP_RETRY_STATUS:
                ultimo_erro = ApiClientError(
                    f"HTTP {resp.status_code} em /{endpoint}", status_code=resp.status_code
                )
                if tentativa == self.max_retries - 1:
                    break
                espera = self._calcular_espera(tentativa, resp.headers.get("Retry-After"))
                logger.warning(
                    "HTTP %d em /%s (tentativa %d/%d). Backoff de %.1fs.",
                    resp.status_code,
                    endpoint,
                    tentativa + 1,
                    self.max_retries,
                    espera,
                )
                self.sleep_fn(espera)
                continue

            texto_erro = (resp.text or "")[:500]
            raise ApiClientError(
                f"HTTP {resp.status_code} não recuperável em /{endpoint}: {texto_erro}",
                status_code=resp.status_code,
            )

        raise ApiClientError(
            f"Falha após {self.max_retries} tentativas em /{endpoint}: {ultimo_erro}"
        ) from ultimo_erro

    def obter_data_atualizacao(self) -> str | None:
        payload = self._requisitar_json("data-atualizacao")
        valor = payload.get("data_ultima_atualizacao")
        if valor is None:
            return None
        texto = str(valor).strip()
        return texto if texto else None

    def listar_paginado(
        self,
        endpoint: str,
        filtros: dict[str, Any] | None = None,
    ) -> tuple[list[dict[str, Any]], int]:
        """Percorre todas as páginas de um endpoint até page_number >= total_pages."""
        registros: list[dict[str, Any]] = []
        pagina = 1
        paginas_lidas = 0

        while True:
            params: dict[str, Any] = {
                "pagina": pagina,
                "tamanho_da_pagina": self.tamanho_pagina,
            }
            if filtros:
                params.update(filtros)

            payload = self._requisitar_json(endpoint, params=params)
            paginas_lidas += 1

            if "data" not in payload:
                logger.warning(
                    "Chave 'data' ausente em /%s (chaves recebidas: %s).",
                    endpoint,
                    list(payload.keys()),
                )

            data = payload.get("data")
            if data is None:
                data = []
            if not isinstance(data, list):
                raise ApiClientError(
                    f"Campo 'data' não é uma lista em /{endpoint} (página {pagina})."
                )

            if pagina == 1 and not data:
                logger.warning(
                    "/%s retornou 0 registros | filtros=%s | total_items=%s | total_pages=%s",
                    endpoint,
                    filtros,
                    payload.get("total_items"),
                    payload.get("total_pages"),
                )

            try:
                total_pages = int(payload.get("total_pages") or 0)
            except (TypeError, ValueError):
                total_pages = 0

            try:
                page_number = int(payload.get("page_number") or pagina)
            except (TypeError, ValueError):
                page_number = pagina

            registros.extend(item for item in data if isinstance(item, dict))

            if not data or total_pages == 0 or page_number >= total_pages:
                break

            if page_number < pagina:
                logger.warning(
                    "Proteção anti-loop em /%s: page_number (%d) < página solicitada (%d). Encerrando.",
                    endpoint,
                    page_number,
                    pagina,
                )
                break

            pagina = page_number + 1

        return registros, paginas_lidas

    def coletar_por_valores(
        self,
        endpoint: str,
        nome_param: str,
        valores: Iterable[str],
    ) -> tuple[list[dict[str, Any]], int]:
        """Consulta um endpoint uma vez por valor de filtro e concatena os resultados."""
        lista_valores = list(valores)
        if not lista_valores:
            return [], 0

        todos: list[dict[str, Any]] = []
        total_paginas = 0
        for val in lista_valores:
            regs, pags = self.listar_paginado(endpoint, filtros={nome_param: val})
            todos.extend(regs)
            total_paginas += pags
        return todos, total_paginas

    def coletar_em_lotes(
        self,
        endpoint: str,
        nome_param: str,
        ids: Iterable[str],
        max_itens: int = MAX_IDS_POR_LOTE,
        max_chars: int = MAX_CHARS_PARAM_LOTE,
    ) -> tuple[list[dict[str, Any]], int]:
        """Consulta um endpoint que aceita múltiplos IDs separados por vírgula."""
        lotes = gerar_lotes_ids(ids, max_itens=max_itens, max_chars=max_chars)
        if not lotes:
            return [], 0

        todos: list[dict[str, Any]] = []
        total_paginas = 0
        for idx, lote in enumerate(lotes, start=1):
            regs, pags = self.listar_paginado(endpoint, filtros={nome_param: lote})
            logger.info(
                "  /%s lote %d/%d (%d IDs): %d registro(s), %d página(s).",
                endpoint,
                idx,
                len(lotes),
                len(lote.split(",")),
                len(regs),
                pags,
            )
            todos.extend(regs)
            total_paginas += pags
        return todos, total_paginas


# =============================================================================
# CLIENTE GOOGLE SHEETS COM RETRY E ATUALIZAÇÃO SEGURA
# =============================================================================
def _norm_hash(valor: Any, coluna: str) -> str:
    if valor is None:
        return ""
    if isinstance(valor, bool):
        return "true" if valor else "false"
    texto = str(valor).strip().lstrip("'")
    if not texto:
        return ""
    if eh_coluna_texto(coluna):
        return texto
    tl = texto.lower()
    if tl in {"true", "verdadeiro"}:
        return "true"
    if tl in {"false", "falso"}:
        return "false"
    if isinstance(valor, (int, float, Decimal)) or _NUM_RE.fullmatch(texto):
        dec = _para_decimal_seguro(valor)
        if dec is not None:
            if dec == 0:
                return "0"
            norm = format(dec.normalize(), "f")
            return norm.rstrip("0").rstrip(".") if "." in norm else norm
    return texto


def _hash_linha(registro: dict[str, str], ignorar: set[str]) -> str:
    payload = {k: v for k, v in registro.items() if k not in ignorar}
    raw = json.dumps(payload, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(raw.encode("utf-8")).hexdigest()


def adicionar_coluna_ultima_atualizacao(
    headers_novos: list[str],
    linhas_novas: list[list[Any]],
    valores_anteriores: list[list[Any]],
    colunas_chave: tuple[str, ...],
    nome_coluna: str = COLUNA_ATUALIZACAO,
    agora: str | None = None,
) -> tuple[list[str], list[list[Any]], bool]:
    if agora is None:
        agora = datetime.now(FUSO_BR).strftime("%Y-%m-%d %H:%M")

    headers_base = [str(h).strip() for h in headers_novos if str(h).strip() != nome_coluna]
    idxs_uteis = [i for i, h in enumerate(headers_novos) if str(h).strip() != nome_coluna]
    ignorar = {nome_coluna}

    estado_anterior: dict[tuple[str, ...], tuple[str, str]] = {}
    cabecalho_ant_igual = False
    if valores_anteriores:
        h_ant = [str(h).strip() for h in valores_anteriores[0]]
        cabecalho_ant_igual = h_ant == [nome_coluna] + headers_base
        idx_data_ant = h_ant.index(nome_coluna) if nome_coluna in h_ant else -1
        for row in valores_anteriores[1:]:
            reg_ant = {
                h_ant[i]: _norm_hash(row[i] if i < len(row) else "", h_ant[i])
                for i in range(len(h_ant))
            }
            chave = tuple(reg_ant.get(c, "") for c in colunas_chave)
            if any(chave):
                data_ant = (
                    str(row[idx_data_ant]).strip()
                    if 0 <= idx_data_ant < len(row)
                    else ""
                )
                estado_anterior[chave] = (_hash_linha(reg_ant, ignorar), data_ant)

    headers_finais = [nome_coluna] + headers_base
    linhas_finais: list[list[Any]] = []
    houve_mudanca = not cabecalho_ant_igual
    chaves_novas: set[tuple[str, ...]] = set()

    for linha in linhas_novas:
        linha_base = [linha[i] if i < len(linha) else "" for i in idxs_uteis]
        reg_novo = {
            headers_base[i]: _norm_hash(linha_base[i], headers_base[i])
            for i in range(len(headers_base))
        }
        chave = tuple(reg_novo.get(c, "") for c in colunas_chave)
        chaves_novas.add(chave)

        hash_novo = _hash_linha(reg_novo, ignorar)
        anterior = estado_anterior.get(chave)
        if anterior and anterior[0] == hash_novo and anterior[1]:
            data_linha = anterior[1]
        else:
            data_linha = agora
            houve_mudanca = True
        linhas_finais.append([data_linha] + linha_base)

    if set(estado_anterior.keys()) != chaves_novas:
        houve_mudanca = True

    return headers_finais, linhas_finais, houve_mudanca


def _extrair_status_api_error(exc: APIError) -> int | None:
    response = getattr(exc, "response", None)
    status = getattr(response, "status_code", None)
    if isinstance(status, int):
        return status
    code = getattr(exc, "code", None)
    if isinstance(code, int):
        return code
    return None


class SheetsWriter:
    def __init__(
        self,
        spreadsheet: gspread.Spreadsheet,
        write_delay: float = SHEETS_WRITE_DELAY_SECONDS,
        max_retries: int = MAX_SHEETS_RETRIES,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        self.spreadsheet = spreadsheet
        self.write_delay = write_delay
        self.max_retries = max_retries
        self.sleep_fn = sleep_fn
        self._abas: dict[str, gspread.Worksheet] = {}
        self._carregar_cache_abas()

    def _com_retry(self, descricao: str, func: Callable[[], Any]) -> Any:
        ultimo_erro: Exception | None = None
        for tentativa in range(self.max_retries):
            try:
                return func()
            except APIError as exc:
                ultimo_erro = exc
                status = _extrair_status_api_error(exc)
                if status not in SHEETS_RETRY_STATUS or tentativa == self.max_retries - 1:
                    raise
                espera = min(2.0 * (2 ** tentativa) + random.uniform(0.0, 0.5), 60.0)
                logger.warning(
                    "Google Sheets APIError HTTP %s em '%s' (tentativa %d/%d). Backoff de %.1fs.",
                    status,
                    descricao,
                    tentativa + 1,
                    self.max_retries,
                    espera,
                )
                self.sleep_fn(espera)
        raise RuntimeError(f"Falha no Google Sheets em '{descricao}': {ultimo_erro}")

    def _carregar_cache_abas(self) -> None:
        worksheets = self._com_retry("listar_abas", self.spreadsheet.worksheets)
        self._abas = {ws.title: ws for ws in worksheets}

    def _obter_ou_criar_aba(self, nome: str, linhas: int, colunas: int) -> gspread.Worksheet:
        linhas_min = max(linhas, 2)
        colunas_min = max(colunas, 1)

        if nome not in self._abas:
            ws = self._com_retry(
                f"criar_aba:{nome}",
                lambda: self.spreadsheet.add_worksheet(
                    title=nome, rows=linhas_min, cols=colunas_min
                ),
            )
            self._abas[nome] = ws
            return ws

        ws = self._abas[nome]
        if linhas_min > ws.row_count or colunas_min > ws.col_count:
            novo_r = max(ws.row_count, linhas_min)
            novo_c = max(ws.col_count, colunas_min)
            self._com_retry(
                f"redimensionar_aba:{nome}",
                lambda: ws.resize(rows=novo_r, cols=novo_c),
            )
        return ws

    def ler_controle(self) -> dict[str, str]:
        if ABA_CONTROLE not in self._abas:
            return {}
        ws = self._abas[ABA_CONTROLE]
        linhas = self._com_retry("ler_controle", ws.get_all_values)
        dados: dict[str, str] = {}
        for linha in linhas[1:]:
            if not linha:
                continue
            chave = str(linha[0]).strip()
            if chave == "" or chave == "aba":
                break
            dados[chave] = str(linha[1]).strip() if len(linha) > 1 else ""
        return dados

    def atualizar_ultima_verificacao(self, timestamp_iso: str) -> None:
        """Atualiza apenas o campo ultima_verificacao_em na aba _controle."""
        if ABA_CONTROLE not in self._abas:
            self.escrever_controle(
                metadados={"ultima_verificacao_em": timestamp_iso},
                resumo_abas=[],
            )
            return

        ws = self._abas[ABA_CONTROLE]
        linhas = self._com_retry("ler_controle_para_verificacao", ws.get_all_values)
        row_idx: int | None = None
        for idx, linha in enumerate(linhas, start=1):
            if linha and str(linha[0]).strip() == "ultima_verificacao_em":
                row_idx = idx
                break

        if row_idx is not None:
            self._com_retry(
                "atualizar_ultima_verificacao",
                lambda: ws.update(
                    values=[[timestamp_iso]],
                    range_name=f"B{row_idx}",
                    value_input_option="RAW",
                ),
            )
        else:
            nova_linha = len(linhas) + 1
            ws_target = self._obter_ou_criar_aba(ABA_CONTROLE, nova_linha, 2)
            self._com_retry(
                "inserir_ultima_verificacao",
                lambda: ws_target.update(
                    values=[["ultima_verificacao_em", timestamp_iso]],
                    range_name=f"A{nova_linha}",
                    value_input_option="RAW",
                ),
            )

    def aplicar_links_contas(
        self,
        ws: gspread.Worksheet,
        headers: list[str],
        linhas: list[list[Any]],
        coluna_conta: str = "tx_conta",
        coluna_id: str = "id_parceria",
        chunk_size: int = 500,
    ) -> None:
        headers_lower = {str(h).strip().lower(): i for i, h in enumerate(headers)}
        idx_conta = headers_lower.get(coluna_conta.strip().lower())
        idx_id = headers_lower.get(coluna_id.strip().lower())
        if idx_conta is None or idx_id is None:
            return

        # ws.clear() apaga apenas valores, nao links; limpa a coluna inteira antes
        reqs: list[dict[str, Any]] = [
            {
                "repeatCell": {
                    "range": {
                        "sheetId": ws.id,
                        "startRowIndex": 1,
                        "startColumnIndex": idx_conta,
                        "endColumnIndex": idx_conta + 1,
                    },
                    "cell": {},
                    "fields": "userEnteredFormat.textFormat.link",
                }
            }
        ]
        for inicio in range(0, len(linhas), chunk_size):
            bloco = linhas[inicio : inicio + chunk_size]
            rows_payload = []
            for linha in bloco:
                conta = (
                    ""
                    if idx_conta >= len(linha) or linha[idx_conta] is None
                    else str(linha[idx_conta]).strip()
                )
                raw_id = (
                    ""
                    if idx_id >= len(linha) or linha[idx_id] is None
                    else str(linha[idx_id]).strip().lstrip("'")
                )
                ids = [
                    p.strip()
                    for p in raw_id.split("|")
                    if p.strip() and p.strip().lower() not in {"none", "nan", "null"}
                ]
                if conta and len(ids) == 1:
                    id_unico = (
                        ids[0][:-2]
                        if ids[0].endswith(".0") and ids[0][:-2].isdigit()
                        else ids[0]
                    )
                    url = f"{URL_DETALHAMENTO_PARCERIA}{quote(id_unico, safe='-_')}"
                    rows_payload.append(
                        {"values": [{"userEnteredFormat": {"textFormat": {"link": {"uri": url}}}}]}
                    )
                else:
                    rows_payload.append({"values": [{}]})
            reqs.append(
                {
                    "updateCells": {
                        "range": {
                            "sheetId": ws.id,
                            "startRowIndex": 1 + inicio,
                            "endRowIndex": 1 + inicio + len(bloco),
                            "startColumnIndex": idx_conta,
                            "endColumnIndex": idx_conta + 1,
                        },
                        "rows": rows_payload,
                        "fields": "userEnteredFormat.textFormat.link",
                    }
                }
            )
        self._com_retry(
            f"aplicar_links:{ws.title}",
            lambda: self.spreadsheet.batch_update({"requests": reqs}),
        )

    def escrever_tabela(
        self,
        nome_aba: str,
        registros: list[dict[str, Any]],
        pk: str | None = None,
        colunas_prioritarias: tuple[str, ...] = (),
        colunas_chave_atualizacao: tuple[str, ...] | None = None,
        coluna_link_conta: str | None = None,
        coluna_id_link: str = "id_parceria",
    ) -> int:
        """Escreve uma aba com cabeçalho simples na linha 1 e dados a partir da linha 2."""
        cabecalho_existente: list[str] | None = None
        if not registros and nome_aba in self._abas:
            ws_existente = self._abas[nome_aba]
            primeira_linha = self._com_retry(
                f"ler_cabecalho:{nome_aba}", lambda: ws_existente.row_values(1)
            )
            if primeira_linha:
                cabecalho_existente = primeira_linha

        matriz, avisos = construir_matriz_sheets(
            registros=registros,
            pk=pk,
            colunas_prioritarias=colunas_prioritarias,
            colunas_fallback=cabecalho_existente,
        )

        if avisos:
            logger.warning(
                "Aba '%s': %d célula(s) truncada(s) em %d caracteres (%s).",
                nome_aba,
                len(avisos),
                MAX_CELL_CHARS,
                ", ".join(avisos[:5]),
            )

        if not matriz:
            logger.info("Aba '%s': 0 registros e sem cabeçalho prévio; aba não alterada.", nome_aba)
            return 0

        if colunas_chave_atualizacao and len(matriz) > 1:
            valores_ant: list[list[Any]] = []
            if nome_aba in self._abas:
                valores_ant = self._com_retry(
                    f"ler_aba:{nome_aba}", self._abas[nome_aba].get_all_values
                )
            headers_finais, linhas_finais, houve_mudanca = adicionar_coluna_ultima_atualizacao(
                headers_novos=matriz[0],
                linhas_novas=matriz[1:],
                valores_anteriores=valores_ant,
                colunas_chave=colunas_chave_atualizacao,
            )
            matriz = [headers_finais] + linhas_finais
            if not houve_mudanca:
                logger.info("Aba '%s' sem alterações de conteúdo; preservada.", nome_aba)
                return len(linhas_finais)

        total_linhas = len(matriz)
        total_colunas = max(len(r) for r in matriz)
        ws = self._obter_ou_criar_aba(nome_aba, total_linhas, total_colunas)

        self._com_retry(f"limpar_aba:{nome_aba}", ws.clear)

        for inicio in range(0, total_linhas, SHEETS_CHUNK_ROWS):
            bloco = matriz[inicio : inicio + SHEETS_CHUNK_ROWS]
            faixa = f"A{inicio + 1}"
            self._com_retry(
                f"escrever_aba:{nome_aba}:{faixa}",
                lambda b=bloco, r=faixa: ws.update(
                    values=b,
                    range_name=r,
                    value_input_option="RAW",
                ),
            )
            if inicio + SHEETS_CHUNK_ROWS < total_linhas:
                self.sleep_fn(self.write_delay)

        if coluna_link_conta and len(matriz) > 1:
            self.aplicar_links_contas(
                ws=ws,
                headers=matriz[0],
                linhas=matriz[1:],
                coluna_conta=coluna_link_conta,
                coluna_id=coluna_id_link,
            )

        self.sleep_fn(self.write_delay)
        return max(0, total_linhas - 1)

    def escrever_controle(
        self,
        metadados: dict[str, str],
        resumo_abas: list[list[Any]],
    ) -> None:
        matriz: list[list[Any]] = [["campo", "valor"]]
        for chave, valor in metadados.items():
            avisos: list[str] = []
            matriz.append([chave, sanitizar_valor_celula(valor, "controle_texto", avisos)])

        if resumo_abas:
            matriz.append(["", ""])
            matriz.append(["aba", "status", "linhas", "paginas", "detalhe"])
            for item in resumo_abas:
                avisos = []
                matriz.append(
                    [
                        sanitizar_valor_celula(v, "controle_texto", avisos)
                        for v in item
                    ]
                )

        total_linhas = len(matriz)
        total_colunas = max(len(r) for r in matriz)
        ws = self._obter_ou_criar_aba(ABA_CONTROLE, total_linhas, total_colunas)
        self._com_retry("limpar_controle", ws.clear)
        self._com_retry(
            "escrever_controle",
            lambda: ws.update(values=matriz, range_name="A1", value_input_option="RAW"),
        )


def conectar_sheets(config: Config) -> SheetsWriter:
    try:
        cred_info = json.loads(config.google_credentials_json)
    except json.JSONDecodeError as exc:
        raise ValueError(
            "GOOGLE_CREDENTIALS_JSON não contém um JSON válido."
        ) from exc

    if not isinstance(cred_info, dict) or "client_email" not in cred_info:
        raise ValueError(
            "GOOGLE_CREDENTIALS_JSON não parece ser uma chave válida de Service Account."
        )

    credentials = Credentials.from_service_account_info(
        cred_info, scopes=GOOGLE_SHEETS_SCOPES
    )
    gc = gspread.authorize(credentials)
    spreadsheet = gc.open_by_key(config.spreadsheet_id)
    return SheetsWriter(spreadsheet)


# =============================================================================
# CONSOLIDAÇÃO EM MEMÓRIA (1 LINHA POR PROPOSTA)
# =============================================================================
def _chave_join(valor: Any) -> str:
    if valor is None or isinstance(valor, bool):
        return ""
    try:
        if pd.isna(valor):
            return ""
    except (TypeError, ValueError):
        pass
    return _id_como_texto(valor)


def _normalizar_cnpj_join(valor: Any) -> str:
    texto = _chave_join(valor)
    if not texto:
        return ""
    digitos = re.sub(r"\D", "", texto)
    if not digitos:
        return ""
    return digitos.zfill(14) if len(digitos) <= 14 else digitos


def _texto_limpo(valor: Any) -> str:
    if valor is None or isinstance(valor, bool):
        return ""
    try:
        if pd.isna(valor):
            return ""
    except (TypeError, ValueError):
        pass
    if isinstance(valor, float) and valor.is_integer():
        return str(int(valor))
    if isinstance(valor, (list, dict)):
        return json.dumps(valor, ensure_ascii=False)
    return str(valor).strip()


def _juntar_unicos(
    registros: Iterable[dict[str, Any]],
    *campos: str,
    separador: str = " | ",
) -> str:
    vistos: dict[str, None] = {}
    for reg in registros:
        for campo in campos:
            texto = _texto_limpo(reg.get(campo))
            if texto:
                vistos[texto] = None
                break
    return separador.join(vistos.keys())


def _juntar_valores_unicos(valores: Iterable[str], separador: str = " | ") -> str:
    vistos: dict[str, None] = {}
    for v in valores:
        texto = _texto_limpo(v)
        if texto:
            vistos[texto] = None
    return separador.join(vistos.keys())


def _para_decimal_seguro(valor: Any) -> Decimal | None:
    if valor is None or isinstance(valor, bool):
        return None
    try:
        if pd.isna(valor):
            return None
    except (TypeError, ValueError):
        pass
    if isinstance(valor, Decimal):
        return valor if valor.is_finite() else None
    if isinstance(valor, int):
        return Decimal(valor)
    if isinstance(valor, float):
        if math.isnan(valor) or math.isinf(valor):
            return None
        return Decimal(str(valor))
    texto = str(valor).strip()
    if not texto:
        return None
    texto = texto.replace("R$", "").replace(" ", "")
    if "," in texto and "." in texto:
        if texto.rfind(",") > texto.rfind("."):
            texto = texto.replace(".", "").replace(",", ".")
        else:
            texto = texto.replace(",", "")
    elif "," in texto:
        texto = texto.replace(",", ".")
    try:
        dec = Decimal(texto)
    except InvalidOperation:
        return None
    return dec if dec.is_finite() else None


def _somar_campo(registros: Iterable[dict[str, Any]], campo: str) -> float | str:
    total = Decimal("0")
    encontrou = False
    for reg in registros:
        num = _para_decimal_seguro(reg.get(campo))
        if num is not None:
            total += num
            encontrou = True
    return round(float(total), 2) if encontrou else ""


def _chave_ordenacao_data(texto: str) -> tuple[int, str]:
    bruto = texto.strip()
    if not bruto:
        return (0, "")
    try:
        dt = datetime.fromisoformat(bruto.replace("Z", "+00:00"))
        return (1, dt.replace(tzinfo=None).isoformat())
    except ValueError:
        pass
    for fmt in ("%d/%m/%Y %H:%M:%S", "%d/%m/%Y %H:%M", "%d/%m/%Y"):
        try:
            dt = datetime.strptime(bruto, fmt)
            return (1, dt.isoformat())
        except ValueError:
            continue
    return (0, bruto)


def _max_data(registros: Iterable[dict[str, Any]], campo: str) -> str:
    melhor_texto = ""
    melhor_chave = (-1, "")
    for reg in registros:
        texto = _texto_limpo(reg.get(campo))
        if not texto:
            continue
        chave = _chave_ordenacao_data(texto)
        if chave > melhor_chave:
            melhor_chave = chave
            melhor_texto = texto
    return melhor_texto


def _indexar_por_chave(
    registros: Iterable[dict[str, Any]],
    *campos_chave: str,
) -> dict[str, list[dict[str, Any]]]:
    indice: dict[str, list[dict[str, Any]]] = {}
    for reg in registros:
        chave = ""
        for campo in campos_chave:
            chave = _chave_join(reg.get(campo))
            if chave:
                break
        if chave:
            indice.setdefault(chave, []).append(reg)
    return indice


def _coletar_por_chaves(
    indice: dict[str, list[dict[str, Any]]],
    chaves: Iterable[str],
) -> list[dict[str, Any]]:
    saida: list[dict[str, Any]] = []
    vistas: set[str] = set()
    for ch in chaves:
        if not ch or ch in vistas:
            continue
        vistas.add(ch)
        saida.extend(indice.get(ch, ()))
    return saida


def _resumir_extrato(extratos: list[dict[str, Any]]) -> tuple[float | str, float | str, str]:
    credito = Decimal("0")
    debito = Decimal("0")
    tem_credito = False
    tem_debito = False
    por_tipo: dict[str, Decimal] = {}

    for reg in extratos:
        valor = _para_decimal_seguro(reg.get("vl_lancamento_extrato_bancario"))
        if valor is None:
            continue
        tipo_raw = _texto_limpo(reg.get("in_transacao"))
        rotulo = tipo_raw if tipo_raw else "(sem tipo)"
        por_tipo[rotulo] = por_tipo.get(rotulo, Decimal("0")) + valor

        tipo_norm = tipo_raw.lower()
        if tipo_norm in {"c", "cr", "credito", "crédito"} or "credit" in tipo_norm or "crédit" in tipo_norm:
            credito += valor
            tem_credito = True
        elif tipo_norm in {"d", "db", "debito", "débito"} or "debit" in tipo_norm or "débit" in tipo_norm:
            debito += valor
            tem_debito = True

    resumo_tipos = " | ".join(f"{k}: {por_tipo[k]:.2f}" for k in sorted(por_tipo.keys()))
    return (
        round(float(credito), 2) if tem_credito else "",
        round(float(debito), 2) if tem_debito else "",
        resumo_tipos,
    )


def _resumir_cronograma(cronogramas: list[dict[str, Any]]) -> tuple[float | str, str]:
    total = Decimal("0")
    encontrou = False
    por_origem: dict[str, Decimal] = {}

    for reg in cronogramas:
        valor = _para_decimal_seguro(reg.get("vl_cronograma_desembolso"))
        if valor is None:
            continue
        total += valor
        encontrou = True
        origem = _texto_limpo(reg.get("origem_recurso")) or "(sem origem)"
        por_origem[origem] = por_origem.get(origem, Decimal("0")) + valor

    resumo = " | ".join(f"{k}: {por_origem[k]:.2f}" for k in sorted(por_origem.keys()))
    return (round(float(total), 2) if encontrou else "", resumo)


def construir_consolidado(dados: dict[str, list[dict[str, Any]]]) -> list[dict[str, Any]]:
    """Consolida os dados já coletados em memória (1 linha por proposta, sem novas chamadas à API)."""
    propostas = dados.get("proposta", [])
    if not propostas:
        return []

    programas_por_id = _indexar_por_chave(dados.get("programa", []), "id_programa")
    parcerias_por_proposta = _indexar_por_chave(dados.get("parceria", []), "id_proposta")
    contas_por_parceria = _indexar_por_chave(dados.get("parceria_conta", []), "id_parceria")
    extratos_por_conta = _indexar_por_chave(dados.get("extrato_bancario", []), "id_parceria_conta")
    class_por_conta = _indexar_por_chave(dados.get("classificacao_ingresso", []), "id_parceria_conta")
    opps_por_conta_gf = _indexar_por_chave(dados.get("opp", []), "id_conta_gf")
    empenhos_por_parceria = _indexar_por_chave(dados.get("empenho_parceria", []), "id_parceria")
    dh_por_parceria = _indexar_por_chave(dados.get("documento_habil", []), "id_parceria")
    op_por_dh = _indexar_por_chave(dados.get("ordem_pagamento", []), "id_documento_habil")
    pub_por_parceria = _indexar_por_chave(dados.get("publicacao_parceria", []), "id_parceria")
    dist_por_proposta = _indexar_por_chave(dados.get("distribuicao_recurso_proposta", []), "id_proposta")
    cat_prop_por_proposta = _indexar_por_chave(dados.get("categoria_despesa_proposta", []), "id_proposta")
    cat_prog_por_programa = _indexar_por_chave(dados.get("programa_categorias", []), "id_programa")
    crono_por_proposta = _indexar_por_chave(dados.get("cronograma_desembolso", []), "id_proposta")
    analises_por_proposta = _indexar_por_chave(dados.get("analise_proposta", []), "id_proposta")
    tipos_por_analise = _indexar_por_chave(dados.get("tipo_analise_proposta", []), "id_analise_proposta")
    ind_prop_por_proposta = _indexar_por_chave(dados.get("proposta_resultado_indicador", []), "id_proposta")

    # Emendas no nível de programa: filtra por (id_programa, nr_cnpj_beneficiario_emenda)
    emendas_prog_por_chave: dict[tuple[str, str], list[dict[str, Any]]] = {}
    for ben in dados.get("beneficiario_emenda_parlamentar", []):
        id_prog = _chave_join(ben.get("id_programa"))
        cnpj_ben = _normalizar_cnpj_join(ben.get("nr_cnpj_beneficiario_emenda"))
        if id_prog and cnpj_ben:
            emendas_prog_por_chave.setdefault((id_prog, cnpj_ben), []).append(ben)

    indicacoes_por_ben: dict[str, list[dict[str, Any]]] = {}
    for fonte in ("indicacao_beneficiario", "beneficiario_indicacao"):
        for ind in dados.get(fonte, []):
            chaves_ind = {
                _chave_join(ind.get("id_beneficiario_emenda_parlamentar")),
                _chave_join(ind.get("id_beneficiario_emenda_parlamentar_programa")),
            }
            for ch in chaves_ind:
                if ch:
                    indicacoes_por_ben.setdefault(ch, []).append(ind)

    # Cadeia meta_proposta -> etapa_proposta -> item_proposta
    meta_para_proposta: dict[str, str] = {}
    for meta in dados.get("meta_proposta", []):
        id_m = _chave_join(meta.get("id_meta_proposta"))
        id_p = _chave_join(meta.get("id_proposta"))
        if id_m and id_p:
            meta_para_proposta[id_m] = id_p

    etapa_para_proposta: dict[str, str] = {}
    for etapa in dados.get("etapa_proposta", []):
        id_e = _chave_join(etapa.get("id_etapa_proposta"))
        id_p = _chave_join(etapa.get("id_proposta")) or meta_para_proposta.get(
            _chave_join(etapa.get("id_meta_proposta")), ""
        )
        if id_e and id_p:
            etapa_para_proposta[id_e] = id_p

    itens_por_proposta: dict[str, list[dict[str, Any]]] = {}
    for item in dados.get("item_proposta", []):
        id_p = _chave_join(item.get("id_proposta")) or etapa_para_proposta.get(
            _chave_join(item.get("id_etapa_proposta")), ""
        )
        if id_p:
            itens_por_proposta.setdefault(id_p, []).append(item)

    linhas: list[dict[str, Any]] = []
    for prop in propostas:
        id_proposta = _chave_join(prop.get("id_proposta"))
        id_programa = _chave_join(prop.get("id_programa"))
        cnpj_prop = _normalizar_cnpj_join(prop.get("cnpj_ente_recebedor"))

        progs = programas_por_id.get(id_programa, [])
        parcerias = parcerias_por_proposta.get(id_proposta, [])
        ids_parceria = [_chave_join(p.get("id_parceria")) for p in parcerias]

        contas = _coletar_por_chaves(contas_por_parceria, ids_parceria)
        ids_conta = [_chave_join(c.get("id_parceria_conta")) for c in contas]
        ids_conta_gf = [_chave_join(c.get("id_conta_gf")) for c in contas]
        extratos = _coletar_por_chaves(extratos_por_conta, ids_conta)
        classificacoes = _coletar_por_chaves(class_por_conta, ids_conta)
        opps = _coletar_por_chaves(opps_por_conta_gf, ids_conta_gf)

        empenhos = _coletar_por_chaves(empenhos_por_parceria, ids_parceria)
        dhs = _coletar_por_chaves(dh_por_parceria, ids_parceria)
        ids_dh = [_chave_join(d.get("id_documento_habil")) for d in dhs]
        ops = _coletar_por_chaves(op_por_dh, ids_dh)
        publicacoes = _coletar_por_chaves(pub_por_parceria, ids_parceria)

        dists = dist_por_proposta.get(id_proposta, [])
        emendas_prog = (
            emendas_prog_por_chave.get((id_programa, cnpj_prop), [])
            if (id_programa and cnpj_prop)
            else []
        )
        chaves_ben: list[str] = []
        for ben in emendas_prog:
            chaves_ben.append(_chave_join(ben.get("id_beneficiario_emenda_parlamentar")))
            chaves_ben.append(_chave_join(ben.get("id_beneficiario_emenda_parlamentar_programa")))
        indicacoes = _coletar_por_chaves(indicacoes_por_ben, chaves_ben)

        cats_prop = cat_prop_por_proposta.get(id_proposta, [])
        cats_prog = cat_prog_por_programa.get(id_programa, [])
        itens = itens_por_proposta.get(id_proposta, [])
        cronos = crono_por_proposta.get(id_proposta, [])
        analises = analises_por_proposta.get(id_proposta, [])
        indicadores = ind_prop_por_proposta.get(id_proposta, [])

        dh_ultima = fase_ultima = resultado_ultima = tp_ultima = ""
        if analises:
            ultima = max(
                analises,
                key=lambda a: _chave_ordenacao_data(_texto_limpo(a.get("dh_analise_proposta"))),
            )
            dh_ultima = _texto_limpo(ultima.get("dh_analise_proposta"))
            fase_ultima = _texto_limpo(ultima.get("in_fase_analise"))
            resultado_ultima = _texto_limpo(ultima.get("in_resultado_analise"))
            id_ultima = _chave_join(ultima.get("id_analise_proposta"))
            tp_ultima = _juntar_unicos(tipos_por_analise.get(id_ultima, []), "tp_analise")

        vl_cred, vl_deb, vl_ext_tipos = _resumir_extrato(extratos)
        vl_crono_total, vl_crono_origem = _resumir_cronograma(cronos)
        vl_plan = _para_decimal_seguro(prop.get("vl_total_planejamento_gastos"))

        linhas.append(
            {
                "id_proposta": id_proposta,
                "id_programa": id_programa,
                "cd_programa": _juntar_unicos(progs, "cd_programa"),
                "nm_programa": _juntar_unicos(progs, "nm_programa"),
                "ano_programa": _juntar_unicos(progs, "ano_programa"),
                "tp_instrumento": _juntar_unicos(progs, "tp_instrumento"),
                "sg_ente_repassador": _juntar_unicos(progs, "sg_ente_repassador"),
                "situacao_proposta": _texto_limpo(prop.get("situacao_proposta")),
                "cnpj_ente_recebedor": _texto_limpo(prop.get("cnpj_ente_recebedor")),
                "nm_ente_recebedor": _texto_limpo(prop.get("nm_ente_recebedor")),
                "ds_objeto": _texto_limpo(prop.get("ds_objeto")),
                "dt_proposta": _texto_limpo(prop.get("dt_proposta")),
                "vl_total_planejamento_gastos": round(float(vl_plan), 2) if vl_plan is not None else "",
                "nr_vlr_total": _texto_limpo(prop.get("nr_vlr_total")),
                "qtd_parcerias": len(parcerias),
                "id_parceria": _juntar_valores_unicos(ids_parceria),
                "cd_parceria": _juntar_unicos(parcerias, "cd_parceria"),
                "nu_externo": _juntar_unicos(parcerias, "nu_externo"),
                "in_situacao_parceria": _juntar_unicos(parcerias, "in_situacao_parceria"),
                "cd_processo_sei": _juntar_unicos(parcerias, "cd_processo_sei"),
                "dh_assinatura": _juntar_unicos(parcerias, "dh_assinatura"),
                "in_situacao_autorizacao_execucao": _juntar_unicos(parcerias, "in_situacao_autorizacao_execucao"),
                "qtd_contas": len(contas),
                "nm_banco": _juntar_unicos(contas, "nm_banco"),
                "nm_agencia": _juntar_unicos(contas, "nm_agencia"),
                "tx_numero": _juntar_unicos(contas, "tx_numero"),
                "tx_conta": _juntar_unicos(contas, "tx_conta"),
                "tp_conta": _juntar_unicos(contas, "tp_conta"),
                "vl_saldo_conta_corrente_total": _somar_campo(contas, "vl_saldo_conta_corrente"),
                "dt_referencia_saldo_conta_corrente_max": _max_data(contas, "dt_referencia_saldo_conta_corrente"),
                "vl_saldo_conta_investimento_total": _somar_campo(contas, "vl_saldo_conta_investimento"),
                "dt_referencia_saldo_investimento_max": _max_data(contas, "dt_referencia_saldo_conta_investimento"),
                "qtd_lancamentos_extrato": len(extratos),
                "dt_movimento_extrato_max": _max_data(extratos, "dt_movimento_lancamento_extrato_bancario"),
                "vl_extrato_credito": vl_cred,
                "vl_extrato_debito": vl_deb,
                "vl_extrato_por_transacao": vl_ext_tipos,
                "vl_classificado_total": _somar_campo(classificacoes, "vl_classificado"),
                "vl_nao_classificado_total": _somar_campo(classificacoes, "vl_nao_classificado"),
                "vl_captado_aprovado_total": _somar_campo(classificacoes, "vl_captado_aprovado"),
                "vl_aguardando_analise_total": _somar_campo(classificacoes, "vl_aguardando_analise"),
                "nr_emenda_proposta": _juntar_unicos(dists, "nr_emenda_proposta"),
                "nm_parlamentar_proposta": _juntar_unicos(dists, "nm_parlamentar_proposta"),
                "in_tipo_emenda_parlamentar_proposta": _juntar_unicos(dists, "in_tipo_emenda_parlamentar_proposta"),
                "in_tipo_gnd": _juntar_unicos(dists, "in_tipo_gnd"),
                "in_tipo_distribuicao": _juntar_unicos(dists, "in_tipo_distribuicao"),
                "vl_emenda_proposta_total": _somar_campo(dists, "valor_emenda"),
                "vl_emenda_prog_gnd3_total": _somar_campo(emendas_prog, "vl_gnd3"),
                "vl_emenda_prog_gnd4_total": _somar_campo(emendas_prog, "vl_gnd4"),
                "vl_emenda_prog_total": _somar_campo(emendas_prog, "vl_total_emenda"),
                "nm_solicitante_emenda": _juntar_unicos(indicacoes, "nm_solicitante"),
                "tp_solicitante_emenda": _juntar_unicos(indicacoes, "tp_solicitante"),
                "categoria_despesa_proposta": _juntar_unicos(cats_prop, "categoria_despesa_proposta"),
                "subcategoria_despesa_proposta": _juntar_unicos(cats_prop, "subcategoria_despesa_proposta"),
                "categoria_despesa_programa": _juntar_unicos(cats_prog, "categoria_despesa_programa"),
                "subcategoria_despesa_programa": _juntar_unicos(cats_prog, "subcategoria_despesa_programa"),
                "in_categoria_despesa": _juntar_unicos(itens, "in_categoria_despesa"),
                "nm_classificacao_despesa_1": _juntar_unicos(
                    itens, "classificacao_despesa_nm_classificacao_despesa_1", "nm_classificacao_despesa_1"
                ),
                "nm_classificacao_despesa_2": _juntar_unicos(
                    itens, "classificacao_despesa_nm_classificacao_despesa_2", "nm_classificacao_despesa_2"
                ),
                "nm_classificacao_despesa_path": _juntar_unicos(
                    itens, "classificacao_despesa_nm_classificacao_despesa_path", "nm_classificacao_despesa_path"
                ),
                "qtd_itens_proposta": len(itens),
                "vl_total_itens_proposta": _somar_campo(itens, "vl_total_item"),
                "qtd_empenhos": len(empenhos),
                "nr_empenho": _juntar_unicos(empenhos, "nr_empenho"),
                "numero_nota_empenho_gerada": _juntar_unicos(empenhos, "numero_nota_empenho_gerada"),
                "in_situacao_siafi": _juntar_unicos(empenhos, "in_situacao_siafi"),
                "autor_emenda": _juntar_unicos(empenhos, "autor_emenda"),
                "vl_empenho_total": _somar_campo(empenhos, "valor_empenho"),
                "vl_operacao_empenho_total": _somar_campo(empenhos, "valor_operacao_empenho"),
                "qtd_documentos_habeis": len(dhs),
                "nr_documento_habil": _juntar_unicos(dhs, "nr_documento_habil"),
                "vl_documento_habil_total": _somar_campo(dhs, "vl_documento_habil"),
                "qtd_ordens_pagamento": len(ops),
                "nr_ordem_pagamento": _juntar_unicos(ops, "nr_ordem_pagamento"),
                "nr_ordem_bancaria": _juntar_unicos(ops, "nr_ordem_bancaria"),
                "vl_ordem_pagamento_total": _somar_campo(ops, "vl_ordem_pagamento"),
                "dt_emissao_ordem_bancaria_max": _max_data(ops, "dt_emissao_ordem_bancaria"),
                "qtd_opps": len(opps),
                "dt_publicacao_max": _max_data(publicacoes, "dt_publicacao"),
                "ds_numero_dou": _juntar_unicos(publicacoes, "ds_numero_dou"),
                "ds_url_documento_publicado": _juntar_unicos(publicacoes, "ds_url_documento_publicado"),
                "vl_cronograma_total": vl_crono_total,
                "vl_cronograma_por_origem": vl_crono_origem,
                "dh_ultima_analise": dh_ultima,
                "in_fase_ultima_analise": fase_ultima,
                "in_resultado_ultima_analise": resultado_ultima,
                "tp_ultima_analise": tp_ultima,
                "qtd_resultados_indicadores": len(indicadores),
            }
        )

    return linhas


# =============================================================================
# ORQUESTRAÇÃO DA COLETA EM CASCATA E ESCRITA SEGURA
# =============================================================================
def _registrar_status(
    resumo_abas: dict[str, dict[str, Any]],
    aba: str,
    status: str,
    linhas: int = 0,
    paginas: int = 0,
    detalhe: str = "",
) -> None:
    resumo_abas[aba] = {
        "status": status,
        "linhas": linhas,
        "paginas": paginas,
        "detalhe": detalhe[:500],
    }


def _registrar_falha_endpoint(
    ep: str,
    exc: Exception,
    falhas_endpoints: dict[str, str],
    resumo_abas: dict[str, dict[str, Any]],
    gravar: set[str],
) -> None:
    msg = str(exc)[:500]
    falhas_endpoints[ep] = msg
    logger.error("Falha em /%s (aba existente preservada): %s", ep, msg)
    if ep in gravar and ep in ABAS_PRINCIPAIS:
        _registrar_status(resumo_abas, ABAS_PRINCIPAIS[ep], "FALHA", detalhe=msg)
    for aba_filha in FILHAS_POR_ENDPOINT.get(ep, ()):
        if ep in gravar and EXTRAIR_ABAS_FILHAS.get(aba_filha, False):
            _registrar_status(
                resumo_abas,
                aba_filha,
                "FALHA_PAI",
                detalhe=f"Pai /{ep} falhou; aba preservada.",
            )


def _marcar_dependencia_falhou(
    ep: str,
    motivo: str,
    falhas_endpoints: dict[str, str],
    resumo_abas: dict[str, dict[str, Any]],
    gravar: set[str],
) -> None:
    falhas_endpoints[ep] = motivo
    logger.warning("Endpoint /%s não executado (%s); aba existente preservada.", ep, motivo)
    if ep in gravar and ep in ABAS_PRINCIPAIS:
        _registrar_status(resumo_abas, ABAS_PRINCIPAIS[ep], "FALHA_PAI", detalhe=motivo)
    for aba_filha in FILHAS_POR_ENDPOINT.get(ep, ()):
        if ep in gravar and EXTRAIR_ABAS_FILHAS.get(aba_filha, False):
            _registrar_status(resumo_abas, aba_filha, "FALHA_PAI", detalhe=motivo)


def _executar_etapa_escrita(
    writer: SheetsWriter,
    nome_aba: str,
    registros: list[dict[str, Any]],
    pk: str | None,
    paginas: int,
    resumo_abas: dict[str, dict[str, Any]],
    falhas_escrita: dict[str, str],
    colunas_prioritarias: tuple[str, ...] = (),
    colunas_chave_atualizacao: tuple[str, ...] | None = None,
    coluna_link_conta: str | None = None,
    coluna_id_link: str = "id_parceria",
) -> None:
    try:
        linhas_gravadas = writer.escrever_tabela(
            nome_aba=nome_aba,
            registros=registros,
            pk=pk,
            colunas_prioritarias=colunas_prioritarias,
            colunas_chave_atualizacao=colunas_chave_atualizacao,
            coluna_link_conta=coluna_link_conta,
            coluna_id_link=coluna_id_link,
        )
        _registrar_status(resumo_abas, nome_aba, "OK", linhas=linhas_gravadas, paginas=paginas)
        logger.info("Aba '%s' atualizada: %d linha(s).", nome_aba, linhas_gravadas)
    except Exception as exc:  # noqa: BLE001
        msg = str(exc)[:500]
        falhas_escrita[nome_aba] = msg
        logger.error("Erro ao gravar aba '%s': %s", nome_aba, msg)
        _registrar_status(resumo_abas, nome_aba, "FALHA_ESCRITA", paginas=paginas, detalhe=msg)


def executar_sincronizacao(
    config: Config,
    client: TransferegovClient | None = None,
    writer: SheetsWriter | None = None,
    endpoints_ativos: dict[str, bool] | None = None,
) -> int:
    """Executa o pipeline completo e retorna o exit code (0 = OK, 1 = falha obrigatória)."""
    inicio_total = time.monotonic()
    api = client or TransferegovClient()
    sheets = writer or conectar_sheets(config)
    ativos = dict(ENDPOINTS_ATIVOS if endpoints_ativos is None else endpoints_ativos)

    logger.info(
        "Iniciando sincronização | CNPJs=%s | FILTRAR_POR_IBGE=%s | FORCAR_ATUALIZACAO=%s",
        ", ".join(mascarar_cnpj(c) for c in config.cnpjs_ente_recebedor),
        config.filtrar_por_ibge,
        config.forcar_atualizacao,
    )

    controle_anterior = sheets.ler_controle()
    agora_verificacao = agora_utc_iso()
    data_api: str | None = None

    # 1. GET /data-atualizacao
    if ativos.get("data-atualizacao", True):
        try:
            data_api = api.obter_data_atualizacao()
            logger.info(
                "/data-atualizacao -> API=%r | _controle=%r",
                data_api,
                controle_anterior.get("data_ultima_atualizacao_api"),
            )
        except Exception as exc:  # noqa: BLE001
            logger.error("Falha fatal em /data-atualizacao: %s", exc)
            sheets.escrever_controle(
                metadados={
                    "data_ultima_atualizacao_api": controle_anterior.get(
                        "data_ultima_atualizacao_api", ""
                    ),
                    "ultima_verificacao_em": agora_verificacao,
                    "ultima_sincronizacao_em": controle_anterior.get(
                        "ultima_sincronizacao_em", ""
                    ),
                    "cnpj_filtrado": config.cnpj_ente_recebedor,
                    "status_geral": "FALHA",
                    "duracao_segundos": f"{time.monotonic() - inicio_total:.2f}",
                    "resumo_erros": f"data-atualizacao: {str(exc)[:400]}",
                },
                resumo_abas=[],
            )
            return 1

        if not deve_atualizar_dados(
            data_api=data_api,
            data_salva=controle_anterior.get("data_ultima_atualizacao_api"),
            forcar_atualizacao=config.forcar_atualizacao,
            status_anterior=controle_anterior.get("status_geral"),
        ):
            logger.info(
                "Sem nova carga na API (%s). Atualizando apenas ultima_verificacao_em em %s.",
                data_api,
                ABA_CONTROLE,
            )
            sheets.atualizar_ultima_verificacao(agora_verificacao)
            return 0
    else:
        logger.warning(
            "Endpoint 'data-atualizacao' está desativado em ENDPOINTS_ATIVOS; "
            "sincronização seguirá sem curto-circuito."
        )

    gravar, somente_memoria, ignorados = resolver_plano_execucao(ativos)
    executar = gravar | somente_memoria

    resumo_abas: dict[str, dict[str, Any]] = {}
    falhas_endpoints: dict[str, str] = {}
    falhas_escrita: dict[str, str] = {}

    for ep_ignorado, motivo in ignorados.items():
        if ep_ignorado in ABAS_PRINCIPAIS:
            _registrar_status(resumo_abas, ABAS_PRINCIPAIS[ep_ignorado], "IGNORADO", detalhe=motivo)

    # Conjuntos de IDs compartilhados na cascata
    ids_beneficiario: list[str] = []
    ids_programa: set[str] = set()
    ids_proposta: list[str] = []
    ids_etapa_proposta: list[str] = []
    ids_parceria: list[str] = []
    ids_documento_habil: list[str] = []
    ids_parceria_conta: list[str] = []
    ids_conta_gf: list[str] = []
    ids_historico_parceria: list[str] = []
    dados_consolidado: dict[str, list[dict[str, Any]]] = {}

    def deve_executar(ep: str) -> bool:
        return ep in executar

    # -------------------------------------------------------------------------
    # 2. GET /beneficiario_emenda_parlamentar
    # -------------------------------------------------------------------------
    ep = "beneficiario_emenda_parlamentar"
    beneficiario_ok = False
    if deve_executar(ep):
        t0 = time.monotonic()
        try:
            brutos, pags = api.coletar_por_valores(
                ep, "nr_cnpj_beneficiario_emenda", config.cnpjs_ente_recebedor
            )
            dedup = deduplicar_por_pk(brutos, PKS_ENDPOINTS[ep])
            ids_beneficiario = coletar_ids_unicos(
                dedup,
                "id_beneficiario_emenda_parlamentar",
                "id_beneficiario_emenda_parlamentar_programa",
            )
            ids_programa.update(coletar_ids_unicos(dedup, "id_programa"))

            pais, filhos_ind = separar_array_aninhado(
                dedup,
                campo_array="indicacoes_beneficiario",
                campos_fk=(
                    "id_beneficiario_emenda_parlamentar_programa",
                    "id_beneficiario_emenda_parlamentar",
                ),
                extrair_filhos=((ep in gravar and EXTRAIR_ABAS_FILHAS.get("beneficiario_indicacao", True)) or GERAR_ABA_CONSOLIDADO),
            )
            beneficiario_ok = True
            dados_consolidado["beneficiario_emenda_parlamentar"] = pais
            dados_consolidado["beneficiario_indicacao"] = filhos_ind
            logger.info(
                "/%s: %d registro(s) únicos, %d página(s), %d ID(s) beneficiário (%.2fs).",
                ep,
                len(pais),
                pags,
                len(ids_beneficiario),
                time.monotonic() - t0,
            )
            if ep in gravar:
                _executar_etapa_escrita(
                    sheets, ABAS_PRINCIPAIS[ep], pais, PKS_ENDPOINTS[ep], pags, resumo_abas, falhas_escrita
                )
                if EXTRAIR_ABAS_FILHAS.get("beneficiario_indicacao", True):
                    _executar_etapa_escrita(
                        sheets,
                        "beneficiario_indicacao",
                        filhos_ind,
                        None,
                        pags,
                        resumo_abas,
                        falhas_escrita,
                        colunas_prioritarias=(
                            "id_beneficiario_emenda_parlamentar_programa",
                            "id_beneficiario_emenda_parlamentar",
                        ),
                    )
        except Exception as exc:  # noqa: BLE001
            _registrar_falha_endpoint(ep, exc, falhas_endpoints, resumo_abas, gravar)

    # -------------------------------------------------------------------------
    # 3. GET /indicacao-beneficiario-emenda-parlamentar
    # -------------------------------------------------------------------------
    ep = "indicacao-beneficiario-emenda-parlamentar"
    if deve_executar(ep):
        if not beneficiario_ok:
            _marcar_dependencia_falhou(
                ep, "Dependência /beneficiario_emenda_parlamentar falhou.", falhas_endpoints, resumo_abas, gravar
            )
        else:
            t0 = time.monotonic()
            try:
                brutos, pags = api.coletar_por_valores(
                    ep, "id_beneficiario_emenda_parlamentar", ids_beneficiario
                )
                dedup = deduplicar_por_pk(brutos, PKS_ENDPOINTS[ep])
                dados_consolidado["indicacao_beneficiario"] = dedup
                logger.info(
                    "/%s: %d registro(s) únicos, %d página(s) (%.2fs).",
                    ep,
                    len(dedup),
                    pags,
                    time.monotonic() - t0,
                )
                if ep in gravar:
                    _executar_etapa_escrita(
                        sheets, ABAS_PRINCIPAIS[ep], dedup, PKS_ENDPOINTS[ep], pags, resumo_abas, falhas_escrita
                    )
            except Exception as exc:  # noqa: BLE001
                _registrar_falha_endpoint(ep, exc, falhas_endpoints, resumo_abas, gravar)

    # -------------------------------------------------------------------------
    # 4. GET /proposta
    # -------------------------------------------------------------------------
    ep = "proposta"
    proposta_ok = False
    if deve_executar(ep):
        t0 = time.monotonic()
        try:
            brutos, pags = api.coletar_por_valores(
                ep, "cnpj_ente_recebedor", config.cnpjs_ente_recebedor
            )
            if config.filtrar_por_ibge and config.cd_ibge_recebedor is not None:
                brutos_ibge, pags_ibge = api.listar_paginado(
                    ep, filtros={"cd_ibge_recebedor": config.cd_ibge_recebedor}
                )
                brutos.extend(brutos_ibge)
                pags += pags_ibge
                logger.info(
                    "/proposta complemento por cd_ibge_recebedor=%d: +%d registro(s) brutos.",
                    config.cd_ibge_recebedor,
                    len(brutos_ibge),
                )

            dedup = deduplicar_por_pk(brutos, PKS_ENDPOINTS[ep])
            ids_proposta = coletar_ids_unicos(dedup, "id_proposta")
            ids_programa.update(coletar_ids_unicos(dedup, "id_programa"))

            pais, filhos_int = separar_array_aninhado(
                dedup,
                campo_array="intervenientes_proposta",
                campos_fk=("id_proposta",),
                extrair_filhos=(ep in gravar and EXTRAIR_ABAS_FILHAS.get("interveniente_proposta", True)),
            )
            pais, filhos_cat = separar_array_aninhado(
                pais,
                campo_array="categorias_despesa_proposta",
                campos_fk=("id_proposta",),
                extrair_filhos=((ep in gravar and EXTRAIR_ABAS_FILHAS.get("categoria_despesa_proposta", True)) or GERAR_ABA_CONSOLIDADO),
            )
            proposta_ok = True
            dados_consolidado["proposta"] = pais
            dados_consolidado["categoria_despesa_proposta"] = filhos_cat
            logger.info(
                "/%s: %d registro(s) únicos, %d página(s), %d ID(s) programa acumulados (%.2fs).",
                ep,
                len(pais),
                pags,
                len(ids_programa),
                time.monotonic() - t0,
            )
            if ep in gravar:
                _executar_etapa_escrita(
                    sheets, ABAS_PRINCIPAIS[ep], pais, PKS_ENDPOINTS[ep], pags, resumo_abas, falhas_escrita
                )
                if EXTRAIR_ABAS_FILHAS.get("interveniente_proposta", True):
                    _executar_etapa_escrita(
                        sheets,
                        "interveniente_proposta",
                        filhos_int,
                        None,
                        pags,
                        resumo_abas,
                        falhas_escrita,
                        colunas_prioritarias=("id_proposta",),
                    )
                if EXTRAIR_ABAS_FILHAS.get("categoria_despesa_proposta", True):
                    _executar_etapa_escrita(
                        sheets,
                        "categoria_despesa_proposta",
                        filhos_cat,
                        None,
                        pags,
                        resumo_abas,
                        falhas_escrita,
                        colunas_prioritarias=("id_proposta",),
                    )
        except Exception as exc:  # noqa: BLE001
            _registrar_falha_endpoint(ep, exc, falhas_endpoints, resumo_abas, gravar)

    # -------------------------------------------------------------------------
    # 5. GET /programa
    # -------------------------------------------------------------------------
    ep = "programa"
    if deve_executar(ep):
        fontes_esperadas_ok = (
            (not deve_executar("proposta") or proposta_ok)
            and (not deve_executar("beneficiario_emenda_parlamentar") or beneficiario_ok)
        )
        if not fontes_esperadas_ok and not ids_programa:
            _marcar_dependencia_falhou(
                ep, "Fontes de id_programa falharam.", falhas_endpoints, resumo_abas, gravar
            )
        else:
            t0 = time.monotonic()
            try:
                brutos, pags = api.coletar_por_valores(ep, "id_programa", sorted(ids_programa))
                dedup = deduplicar_por_pk(brutos, PKS_ENDPOINTS[ep])

                pais = dedup
                filhas_programa: list[tuple[str, str]] = [
                    ("ufs_habilitadas", "programa_ufs"),
                    ("programa_atende_a", "programa_atende_a"),
                    ("categorias_despesa", "programa_categorias"),
                    ("resultados_esperados", "programa_resultados"),
                    ("indicadores_programa", "programa_indicadores"),
                ]
                dados_filhas: dict[str, list[dict[str, Any]]] = {}
                for campo_arr, aba_filha in filhas_programa:
                    pais, filhos = separar_array_aninhado(
                        pais,
                        campo_array=campo_arr,
                        campos_fk=("id_programa",),
                        extrair_filhos=((ep in gravar and EXTRAIR_ABAS_FILHAS.get(aba_filha, True)) or (GERAR_ABA_CONSOLIDADO and aba_filha == "programa_categorias")),
                    )
                    dados_filhas[aba_filha] = filhos

                dados_consolidado["programa"] = pais
                dados_consolidado["programa_categorias"] = dados_filhas["programa_categorias"]

                logger.info(
                    "/%s: %d registro(s) únicos, %d página(s) (%.2fs).",
                    ep,
                    len(pais),
                    pags,
                    time.monotonic() - t0,
                )
                if ep in gravar:
                    _executar_etapa_escrita(
                        sheets, ABAS_PRINCIPAIS[ep], pais, PKS_ENDPOINTS[ep], pags, resumo_abas, falhas_escrita
                    )
                    for _, aba_filha in filhas_programa:
                        if EXTRAIR_ABAS_FILHAS.get(aba_filha, True):
                            _executar_etapa_escrita(
                                sheets,
                                aba_filha,
                                dados_filhas[aba_filha],
                                None,
                                pags,
                                resumo_abas,
                                falhas_escrita,
                                colunas_prioritarias=("id_programa",),
                            )
            except Exception as exc:  # noqa: BLE001
                _registrar_falha_endpoint(ep, exc, falhas_endpoints, resumo_abas, gravar)

    # -------------------------------------------------------------------------
    # 6. GET /meta-proposta
    # -------------------------------------------------------------------------
    ep = "meta-proposta"
    meta_ok = False
    if deve_executar(ep):
        if not proposta_ok:
            _marcar_dependencia_falhou(
                ep, "Dependência /proposta falhou.", falhas_endpoints, resumo_abas, gravar
            )
        else:
            t0 = time.monotonic()
            try:
                brutos, pags = api.coletar_por_valores(ep, "id_proposta", ids_proposta)
                dedup = deduplicar_por_pk(brutos, PKS_ENDPOINTS[ep])

                # Extrai etapas sempre para coletar id_etapa_proposta (necessário para item-proposta)
                pais, filhos_etapas = separar_array_aninhado(
                    dedup,
                    campo_array="etapas_proposta",
                    campos_fk=("id_meta_proposta", "id_proposta"),
                    extrair_filhos=True,
                )
                ids_etapa_proposta = coletar_ids_unicos(filhos_etapas, "id_etapa_proposta")
                meta_ok = True
                dados_consolidado["meta_proposta"] = pais
                dados_consolidado["etapa_proposta"] = filhos_etapas
                logger.info(
                    "/%s: %d meta(s), %d etapa(s), %d id_etapa_proposta únicos, %d página(s) (%.2fs).",
                    ep,
                    len(pais),
                    len(filhos_etapas),
                    len(ids_etapa_proposta),
                    pags,
                    time.monotonic() - t0,
                )
                if ep in gravar:
                    _executar_etapa_escrita(
                        sheets,
                        ABAS_PRINCIPAIS[ep],
                        pais,
                        PKS_ENDPOINTS[ep],
                        pags,
                        resumo_abas,
                        falhas_escrita,
                        colunas_prioritarias=("id_proposta",),
                    )
                    if EXTRAIR_ABAS_FILHAS.get("etapa_proposta", True):
                        _executar_etapa_escrita(
                            sheets,
                            "etapa_proposta",
                            filhos_etapas,
                            "id_etapa_proposta",
                            pags,
                            resumo_abas,
                            falhas_escrita,
                            colunas_prioritarias=("id_meta_proposta", "id_proposta"),
                        )
            except Exception as exc:  # noqa: BLE001
                _registrar_falha_endpoint(ep, exc, falhas_endpoints, resumo_abas, gravar)

    # -------------------------------------------------------------------------
    # 7. GET /item-proposta (filtra por id_etapa_proposta)
    # -------------------------------------------------------------------------
    ep = "item-proposta"
    if deve_executar(ep):
        if not meta_ok:
            _marcar_dependencia_falhou(
                ep, "Dependência /meta-proposta falhou.", falhas_endpoints, resumo_abas, gravar
            )
        else:
            t0 = time.monotonic()
            try:
                brutos, pags = api.coletar_por_valores(
                    ep, "id_etapa_proposta", ids_etapa_proposta
                )
                dedup = deduplicar_por_pk(brutos, PKS_ENDPOINTS[ep])
                normalizados = normalizar_objetos_embutidos(
                    dedup, campos_dict=("classificacao_despesa",)
                )
                dados_consolidado["item_proposta"] = normalizados
                logger.info(
                    "/%s: %d registro(s) únicos, %d página(s) (%.2fs).",
                    ep,
                    len(normalizados),
                    pags,
                    time.monotonic() - t0,
                )
                if ep in gravar:
                    _executar_etapa_escrita(
                        sheets,
                        ABAS_PRINCIPAIS[ep],
                        normalizados,
                        PKS_ENDPOINTS[ep],
                        pags,
                        resumo_abas,
                        falhas_escrita,
                        colunas_prioritarias=("id_etapa_proposta",),
                    )
            except Exception as exc:  # noqa: BLE001
                _registrar_falha_endpoint(ep, exc, falhas_endpoints, resumo_abas, gravar)

    # -------------------------------------------------------------------------
    # 8. GET /cronograma-desembolso
    # -------------------------------------------------------------------------
    ep = "cronograma-desembolso"
    if deve_executar(ep):
        if not proposta_ok:
            _marcar_dependencia_falhou(
                ep, "Dependência /proposta falhou.", falhas_endpoints, resumo_abas, gravar
            )
        else:
            t0 = time.monotonic()
            try:
                brutos, pags = api.coletar_por_valores(ep, "id_proposta", ids_proposta)
                dedup = deduplicar_por_pk(brutos, PKS_ENDPOINTS[ep])
                dados_consolidado["cronograma_desembolso"] = dedup
                logger.info(
                    "/%s: %d registro(s) únicos, %d página(s) (%.2fs).",
                    ep,
                    len(dedup),
                    pags,
                    time.monotonic() - t0,
                )
                if ep in gravar:
                    _executar_etapa_escrita(
                        sheets,
                        ABAS_PRINCIPAIS[ep],
                        dedup,
                        PKS_ENDPOINTS[ep],
                        pags,
                        resumo_abas,
                        falhas_escrita,
                        colunas_prioritarias=("id_proposta",),
                    )
            except Exception as exc:  # noqa: BLE001
                _registrar_falha_endpoint(ep, exc, falhas_endpoints, resumo_abas, gravar)

    # -------------------------------------------------------------------------
    # 9. GET /analise-proposta
    # -------------------------------------------------------------------------
    ep = "analise-proposta"
    if deve_executar(ep):
        if not proposta_ok:
            _marcar_dependencia_falhou(
                ep, "Dependência /proposta falhou.", falhas_endpoints, resumo_abas, gravar
            )
        else:
            t0 = time.monotonic()
            try:
                brutos, pags = api.coletar_por_valores(ep, "id_proposta", ids_proposta)
                dedup = deduplicar_por_pk(brutos, PKS_ENDPOINTS[ep])
                pais, filhos_tipos = separar_array_aninhado(
                    dedup,
                    campo_array="tipos_analise",
                    campos_fk=("id_analise_proposta", "id_proposta"),
                    extrair_filhos=((ep in gravar and EXTRAIR_ABAS_FILHAS.get("tipo_analise_proposta", True)) or GERAR_ABA_CONSOLIDADO),
                )
                dados_consolidado["analise_proposta"] = pais
                dados_consolidado["tipo_analise_proposta"] = filhos_tipos
                logger.info(
                    "/%s: %d registro(s) únicos, %d página(s) (%.2fs).",
                    ep,
                    len(pais),
                    pags,
                    time.monotonic() - t0,
                )
                if ep in gravar:
                    _executar_etapa_escrita(
                        sheets,
                        ABAS_PRINCIPAIS[ep],
                        pais,
                        PKS_ENDPOINTS[ep],
                        pags,
                        resumo_abas,
                        falhas_escrita,
                        colunas_prioritarias=("id_proposta",),
                    )
                    if EXTRAIR_ABAS_FILHAS.get("tipo_analise_proposta", True):
                        _executar_etapa_escrita(
                            sheets,
                            "tipo_analise_proposta",
                            filhos_tipos,
                            None,
                            pags,
                            resumo_abas,
                            falhas_escrita,
                            colunas_prioritarias=("id_analise_proposta", "id_proposta"),
                        )
            except Exception as exc:  # noqa: BLE001
                _registrar_falha_endpoint(ep, exc, falhas_endpoints, resumo_abas, gravar)

    # -------------------------------------------------------------------------
    # 10. GET /proposta-resultado-indicador
    # -------------------------------------------------------------------------
    ep = "proposta-resultado-indicador"
    if deve_executar(ep):
        if not proposta_ok:
            _marcar_dependencia_falhou(
                ep, "Dependência /proposta falhou.", falhas_endpoints, resumo_abas, gravar
            )
        else:
            t0 = time.monotonic()
            try:
                brutos, pags = api.coletar_por_valores(ep, "id_proposta", ids_proposta)
                dedup = deduplicar_por_pk(brutos, PKS_ENDPOINTS[ep])
                dados_consolidado["proposta_resultado_indicador"] = dedup
                logger.info(
                    "/%s: %d registro(s) únicos, %d página(s) (%.2fs).",
                    ep,
                    len(dedup),
                    pags,
                    time.monotonic() - t0,
                )
                if ep in gravar:
                    _executar_etapa_escrita(
                        sheets,
                        ABAS_PRINCIPAIS[ep],
                        dedup,
                        PKS_ENDPOINTS[ep],
                        pags,
                        resumo_abas,
                        falhas_escrita,
                        colunas_prioritarias=("id_proposta",),
                    )
            except Exception as exc:  # noqa: BLE001
                _registrar_falha_endpoint(ep, exc, falhas_endpoints, resumo_abas, gravar)

    # -------------------------------------------------------------------------
    # 11. GET /distribuicao-recurso-proposta
    # -------------------------------------------------------------------------
    ep = "distribuicao-recurso-proposta"
    if deve_executar(ep):
        if not proposta_ok:
            _marcar_dependencia_falhou(
                ep, "Dependência /proposta falhou.", falhas_endpoints, resumo_abas, gravar
            )
        elif CONSULTAR_DISTRIBUICAO_POR_BENEFICIARIO and deve_executar("beneficiario_emenda_parlamentar") and not beneficiario_ok:
            _marcar_dependencia_falhou(
                ep,
                "Dependência opcional /beneficiario_emenda_parlamentar falhou; aba preservada.",
                falhas_endpoints,
                resumo_abas,
                gravar,
            )
        else:
            t0 = time.monotonic()
            try:
                brutos, pags = api.coletar_por_valores(ep, "id_proposta", ids_proposta)
                if CONSULTAR_DISTRIBUICAO_POR_BENEFICIARIO and ids_beneficiario:
                    brutos_ben, pags_ben = api.coletar_por_valores(
                        ep, "id_beneficiario_emenda_parlamentar", ids_beneficiario
                    )
                    brutos.extend(brutos_ben)
                    pags += pags_ben
                dedup = deduplicar_por_pk(brutos, PKS_ENDPOINTS[ep])
                dados_consolidado["distribuicao_recurso_proposta"] = dedup
                logger.info(
                    "/%s: %d registro(s) únicos, %d página(s) (%.2fs).",
                    ep,
                    len(dedup),
                    pags,
                    time.monotonic() - t0,
                )
                if ep in gravar:
                    _executar_etapa_escrita(
                        sheets,
                        ABAS_PRINCIPAIS[ep],
                        dedup,
                        PKS_ENDPOINTS[ep],
                        pags,
                        resumo_abas,
                        falhas_escrita,
                        colunas_prioritarias=("id_proposta", "id_beneficiario_emenda_parlamentar"),
                    )
            except Exception as exc:  # noqa: BLE001
                _registrar_falha_endpoint(ep, exc, falhas_endpoints, resumo_abas, gravar)

    # -------------------------------------------------------------------------
    # 12. GET /parceria
    # -------------------------------------------------------------------------
    ep = "parceria"
    parceria_ok = False
    if deve_executar(ep):
        if not proposta_ok:
            _marcar_dependencia_falhou(
                ep, "Dependência /proposta falhou.", falhas_endpoints, resumo_abas, gravar
            )
        else:
            t0 = time.monotonic()
            try:
                brutos, pags = api.coletar_por_valores(ep, "id_proposta", ids_proposta)
                dedup = deduplicar_por_pk(brutos, PKS_ENDPOINTS[ep])
                ids_parceria = coletar_ids_unicos(dedup, "id_parceria")

                pais, filhos_pub = separar_array_aninhado(
                    dedup,
                    campo_array="publicacoes_parceria",
                    campos_fk=("id_parceria", "id_proposta"),
                    extrair_filhos=((ep in gravar and EXTRAIR_ABAS_FILHAS.get("publicacao_parceria", True)) or GERAR_ABA_CONSOLIDADO),
                )
                parceria_ok = True
                dados_consolidado["parceria"] = pais
                dados_consolidado["publicacao_parceria"] = filhos_pub
                logger.info(
                    "/%s: %d parceria(s), %d página(s) (%.2fs).",
                    ep,
                    len(pais),
                    pags,
                    time.monotonic() - t0,
                )
                if ep in gravar:
                    _executar_etapa_escrita(
                        sheets,
                        ABAS_PRINCIPAIS[ep],
                        pais,
                        PKS_ENDPOINTS[ep],
                        pags,
                        resumo_abas,
                        falhas_escrita,
                        colunas_prioritarias=("id_proposta",),
                    )
                    if EXTRAIR_ABAS_FILHAS.get("publicacao_parceria", True):
                        _executar_etapa_escrita(
                            sheets,
                            "publicacao_parceria",
                            filhos_pub,
                            None,
                            pags,
                            resumo_abas,
                            falhas_escrita,
                            colunas_prioritarias=("id_parceria", "id_proposta"),
                        )
            except Exception as exc:  # noqa: BLE001
                _registrar_falha_endpoint(ep, exc, falhas_endpoints, resumo_abas, gravar)

    # -------------------------------------------------------------------------
    # 13. GET /empenho-parceria
    # -------------------------------------------------------------------------
    ep = "empenho-parceria"
    if deve_executar(ep):
        if not parceria_ok:
            _marcar_dependencia_falhou(
                ep, "Dependência /parceria falhou.", falhas_endpoints, resumo_abas, gravar
            )
        else:
            t0 = time.monotonic()
            try:
                brutos, pags = api.coletar_por_valores(ep, "id_parceria", ids_parceria)
                dedup = deduplicar_por_pk(brutos, PKS_ENDPOINTS[ep])
                dados_consolidado["empenho_parceria"] = dedup
                logger.info(
                    "/%s: %d registro(s) únicos, %d página(s) (%.2fs).",
                    ep,
                    len(dedup),
                    pags,
                    time.monotonic() - t0,
                )
                if ep in gravar:
                    _executar_etapa_escrita(
                        sheets,
                        ABAS_PRINCIPAIS[ep],
                        dedup,
                        PKS_ENDPOINTS[ep],
                        pags,
                        resumo_abas,
                        falhas_escrita,
                        colunas_prioritarias=("id_parceria",),
                    )
            except Exception as exc:  # noqa: BLE001
                _registrar_falha_endpoint(ep, exc, falhas_endpoints, resumo_abas, gravar)

    # -------------------------------------------------------------------------
    # 14. GET /documento-habil
    # -------------------------------------------------------------------------
    ep = "documento-habil"
    dh_ok = False
    if deve_executar(ep):
        if not parceria_ok:
            _marcar_dependencia_falhou(
                ep, "Dependência /parceria falhou.", falhas_endpoints, resumo_abas, gravar
            )
        else:
            t0 = time.monotonic()
            try:
                brutos, pags = api.coletar_por_valores(ep, "id_parceria", ids_parceria)
                dedup = deduplicar_por_pk(brutos, PKS_ENDPOINTS[ep])
                ids_documento_habil = coletar_ids_unicos(dedup, "id_documento_habil")
                dh_ok = True
                dados_consolidado["documento_habil"] = dedup
                logger.info(
                    "/%s: %d registro(s) únicos, %d página(s) (%.2fs).",
                    ep,
                    len(dedup),
                    pags,
                    time.monotonic() - t0,
                )
                if ep in gravar:
                    _executar_etapa_escrita(
                        sheets,
                        ABAS_PRINCIPAIS[ep],
                        dedup,
                        PKS_ENDPOINTS[ep],
                        pags,
                        resumo_abas,
                        falhas_escrita,
                        colunas_prioritarias=("id_parceria",),
                    )
            except Exception as exc:  # noqa: BLE001
                _registrar_falha_endpoint(ep, exc, falhas_endpoints, resumo_abas, gravar)

    # -------------------------------------------------------------------------
    # 15. GET /ordem-pagamento (filtra por id_documento_habil)
    # -------------------------------------------------------------------------
    ep = "ordem-pagamento"
    if deve_executar(ep):
        if not dh_ok:
            _marcar_dependencia_falhou(
                ep, "Dependência /documento-habil falhou.", falhas_endpoints, resumo_abas, gravar
            )
        else:
            t0 = time.monotonic()
            try:
                brutos, pags = api.coletar_por_valores(
                    ep, "id_documento_habil", ids_documento_habil
                )
                dedup = deduplicar_por_pk(brutos, PKS_ENDPOINTS[ep])
                dados_consolidado["ordem_pagamento"] = dedup
                logger.info(
                    "/%s: %d registro(s) únicos, %d página(s) (%.2fs).",
                    ep,
                    len(dedup),
                    pags,
                    time.monotonic() - t0,
                )
                if ep in gravar:
                    _executar_etapa_escrita(
                        sheets,
                        ABAS_PRINCIPAIS[ep],
                        dedup,
                        PKS_ENDPOINTS[ep],
                        pags,
                        resumo_abas,
                        falhas_escrita,
                        colunas_prioritarias=("id_documento_habil",),
                    )
            except Exception as exc:  # noqa: BLE001
                _registrar_falha_endpoint(ep, exc, falhas_endpoints, resumo_abas, gravar)

    # -------------------------------------------------------------------------
    # 16. GET /parceria-conta
    # -------------------------------------------------------------------------
    ep = "parceria-conta"
    conta_ok = False
    if deve_executar(ep):
        if not parceria_ok:
            _marcar_dependencia_falhou(
                ep, "Dependência /parceria falhou.", falhas_endpoints, resumo_abas, gravar
            )
        else:
            t0 = time.monotonic()
            try:
                brutos, pags = api.coletar_por_valores(ep, "id_parceria", ids_parceria)
                dedup = deduplicar_por_pk(brutos, PKS_ENDPOINTS[ep])
                ids_parceria_conta = coletar_ids_unicos(dedup, "id_parceria_conta")
                ids_conta_gf = coletar_ids_unicos(dedup, "id_conta_gf")

                pais, filhos_class = separar_array_aninhado(
                    dedup,
                    campo_array="classificacoes_ingresso",
                    campos_fk=("id_parceria_conta", "id_parceria"),
                    extrair_filhos=((ep in gravar and EXTRAIR_ABAS_FILHAS.get("classificacao_ingresso", True)) or GERAR_ABA_CONSOLIDADO),
                )
                conta_ok = True
                dados_consolidado["parceria_conta"] = pais
                dados_consolidado["classificacao_ingresso"] = filhos_class
                logger.info(
                    "/%s: %d conta(s), %d id_conta_gf não nulos, %d página(s) (%.2fs).",
                    ep,
                    len(pais),
                    len(ids_conta_gf),
                    pags,
                    time.monotonic() - t0,
                )
                if ep in gravar:
                    _executar_etapa_escrita(
                        sheets,
                        ABAS_PRINCIPAIS[ep],
                        pais,
                        PKS_ENDPOINTS[ep],
                        pags,
                        resumo_abas,
                        falhas_escrita,
                        colunas_prioritarias=("id_parceria", "id_conta_gf"),
                        colunas_chave_atualizacao=("id_parceria_conta",),
                        coluna_link_conta="tx_conta",
                    )
                    if EXTRAIR_ABAS_FILHAS.get("classificacao_ingresso", True):
                        _executar_etapa_escrita(
                            sheets,
                            "classificacao_ingresso",
                            filhos_class,
                            None,
                            pags,
                            resumo_abas,
                            falhas_escrita,
                            colunas_prioritarias=("id_parceria_conta", "id_parceria"),
                        )
            except Exception as exc:  # noqa: BLE001
                _registrar_falha_endpoint(ep, exc, falhas_endpoints, resumo_abas, gravar)

    # -------------------------------------------------------------------------
    # 17. GET /extrato-bancario (filtra por id_parceria_conta)
    # -------------------------------------------------------------------------
    ep = "extrato-bancario"
    if deve_executar(ep):
        if not conta_ok:
            _marcar_dependencia_falhou(
                ep, "Dependência /parceria-conta falhou.", falhas_endpoints, resumo_abas, gravar
            )
        else:
            t0 = time.monotonic()
            try:
                brutos, pags = api.coletar_por_valores(
                    ep, "id_parceria_conta", ids_parceria_conta
                )
                dedup = deduplicar_por_pk(brutos, PKS_ENDPOINTS[ep])
                dados_consolidado["extrato_bancario"] = dedup
                logger.info(
                    "/%s: %d registro(s) únicos, %d página(s) (%.2fs).",
                    ep,
                    len(dedup),
                    pags,
                    time.monotonic() - t0,
                )
                if ep in gravar:
                    _executar_etapa_escrita(
                        sheets,
                        ABAS_PRINCIPAIS[ep],
                        dedup,
                        PKS_ENDPOINTS[ep],
                        pags,
                        resumo_abas,
                        falhas_escrita,
                        colunas_prioritarias=("id_parceria_conta",),
                    )
            except Exception as exc:  # noqa: BLE001
                _registrar_falha_endpoint(ep, exc, falhas_endpoints, resumo_abas, gravar)

    # -------------------------------------------------------------------------
    # 18. GET /opp (filtra por id_conta_gf)
    # -------------------------------------------------------------------------
    ep = "opp"
    if deve_executar(ep):
        if not conta_ok:
            _marcar_dependencia_falhou(
                ep, "Dependência /parceria-conta falhou.", falhas_endpoints, resumo_abas, gravar
            )
        else:
            t0 = time.monotonic()
            try:
                brutos, pags = api.coletar_por_valores(ep, "id_conta_gf", ids_conta_gf)
                dedup = deduplicar_por_pk(brutos, PKS_ENDPOINTS[ep])
                dados_consolidado["opp"] = dedup
                logger.info(
                    "/%s: %d registro(s) únicos, %d página(s) (%.2fs).",
                    ep,
                    len(dedup),
                    pags,
                    time.monotonic() - t0,
                )
                if ep in gravar:
                    _executar_etapa_escrita(
                        sheets,
                        ABAS_PRINCIPAIS[ep],
                        dedup,
                        PKS_ENDPOINTS[ep],
                        pags,
                        resumo_abas,
                        falhas_escrita,
                        colunas_prioritarias=("id_conta_gf",),
                    )
            except Exception as exc:  # noqa: BLE001
                _registrar_falha_endpoint(ep, exc, falhas_endpoints, resumo_abas, gravar)

    # -------------------------------------------------------------------------
    # 19. GET /historico-parceria (lotes de id_parceria separados por vírgula)
    # -------------------------------------------------------------------------
    ep = "historico-parceria"
    hist_parceria_ok = False
    if deve_executar(ep):
        if not parceria_ok:
            _marcar_dependencia_falhou(
                ep, "Dependência /parceria falhou.", falhas_endpoints, resumo_abas, gravar
            )
        else:
            t0 = time.monotonic()
            try:
                brutos, pags = api.coletar_em_lotes(ep, "id_parceria", ids_parceria)
                dedup = deduplicar_por_pk(brutos, PKS_ENDPOINTS[ep])
                ids_historico_parceria = coletar_ids_unicos(dedup, "id_historico_parceria")
                hist_parceria_ok = True
                logger.info(
                    "/%s: %d registro(s) únicos, %d página(s) (%.2fs).",
                    ep,
                    len(dedup),
                    pags,
                    time.monotonic() - t0,
                )
                if ep in gravar:
                    _executar_etapa_escrita(
                        sheets,
                        ABAS_PRINCIPAIS[ep],
                        dedup,
                        PKS_ENDPOINTS[ep],
                        pags,
                        resumo_abas,
                        falhas_escrita,
                        colunas_prioritarias=("id_parceria",),
                    )
            except Exception as exc:  # noqa: BLE001
                _registrar_falha_endpoint(ep, exc, falhas_endpoints, resumo_abas, gravar)

    # -------------------------------------------------------------------------
    # 20. GET /historico-proposta (lotes de id_historico_parceria por vírgula)
    # -------------------------------------------------------------------------
    ep = "historico-proposta"
    if deve_executar(ep):
        if not hist_parceria_ok:
            _marcar_dependencia_falhou(
                ep, "Dependência /historico-parceria falhou.", falhas_endpoints, resumo_abas, gravar
            )
        else:
            t0 = time.monotonic()
            try:
                brutos, pags = api.coletar_em_lotes(
                    ep, "id_historico_parceria", ids_historico_parceria
                )
                dedup = deduplicar_por_pk(brutos, PKS_ENDPOINTS[ep])
                logger.info(
                    "/%s: %d registro(s) únicos, %d página(s) (%.2fs).",
                    ep,
                    len(dedup),
                    pags,
                    time.monotonic() - t0,
                )
                if ep in gravar:
                    _executar_etapa_escrita(
                        sheets,
                        ABAS_PRINCIPAIS[ep],
                        dedup,
                        PKS_ENDPOINTS[ep],
                        pags,
                        resumo_abas,
                        falhas_escrita,
                        colunas_prioritarias=("id_historico_parceria",),
                    )
            except Exception as exc:  # noqa: BLE001
                _registrar_falha_endpoint(ep, exc, falhas_endpoints, resumo_abas, gravar)

    # -------------------------------------------------------------------------
    # 21. ABA CONSOLIDADA (1 LINHA POR PROPOSTA, EM MEMÓRIA)
    # -------------------------------------------------------------------------
    if GERAR_ABA_CONSOLIDADO:
        if not deve_executar("proposta"):
            _registrar_status(
                resumo_abas,
                ABA_CONSOLIDADO,
                "IGNORADO",
                detalhe="Endpoint /proposta não executado.",
            )
        elif not proposta_ok:
            _registrar_status(
                resumo_abas,
                ABA_CONSOLIDADO,
                "FALHA_PAI",
                detalhe="Dependência /proposta falhou; aba preservada.",
            )
            logger.warning(
                "Aba '%s' não atualizada (/proposta falhou); aba existente preservada.",
                ABA_CONSOLIDADO,
            )
        elif deve_executar("parceria") and not parceria_ok:
            _registrar_status(
                resumo_abas,
                ABA_CONSOLIDADO,
                "FALHA_PAI",
                detalhe="Dependência /parceria falhou; aba preservada.",
            )
            logger.warning(
                "Aba '%s' não atualizada (/parceria falhou); aba existente preservada.",
                ABA_CONSOLIDADO,
            )
        else:
            t0 = time.monotonic()
            try:
                linhas_consolidado = construir_consolidado(dados_consolidado)
                _executar_etapa_escrita(
                    sheets,
                    ABA_CONSOLIDADO,
                    linhas_consolidado,
                    pk=None,
                    paginas=0,
                    resumo_abas=resumo_abas,
                    falhas_escrita=falhas_escrita,
                    colunas_prioritarias=COLUNAS_PRIORITARIAS_CONSOLIDADO,
                    colunas_chave_atualizacao=("id_proposta",),
                    coluna_link_conta="tx_conta",
                )
                logger.info(
                    "Aba '%s' construída: %d proposta(s) (%.2fs).",
                    ABA_CONSOLIDADO,
                    len(linhas_consolidado),
                    time.monotonic() - t0,
                )
            except Exception as exc:  # noqa: BLE001
                msg = str(exc)[:500]
                falhas_escrita[ABA_CONSOLIDADO] = msg
                logger.error("Erro ao construir aba '%s': %s", ABA_CONSOLIDADO, msg)
                _registrar_status(resumo_abas, ABA_CONSOLIDADO, "FALHA_ESCRITA", detalhe=msg)

    # -------------------------------------------------------------------------
    # ATUALIZAÇÃO DA ABA _controle E EXIT CODE
    # -------------------------------------------------------------------------
    duracao = time.monotonic() - inicio_total
    obrigatorios_com_falha = [
        ep
        for ep in ENDPOINTS_OBRIGATORIOS
        if (ep in gravar or ep in somente_memoria) and ep in falhas_endpoints
    ]
    todas_falhas = [f"{k}: {v}" for k, v in {**falhas_endpoints, **falhas_escrita}.items()]

    if obrigatorios_com_falha:
        status_geral = "FALHA"
    elif todas_falhas:
        status_geral = "SUCESSO_PARCIAL"
    else:
        status_geral = "SUCESSO"

    linhas_resumo = [
        [aba, info["status"], info["linhas"], info["paginas"], info["detalhe"]]
        for aba, info in resumo_abas.items()
    ]

    data_gravar = (
        data_api
        if status_geral == "SUCESSO" and data_api
        else controle_anterior.get("data_ultima_atualizacao_api", "")
    )
    ultima_sync = (
        agora_utc_iso()
        if status_geral in {"SUCESSO", "SUCESSO_PARCIAL"}
        else controle_anterior.get("ultima_sincronizacao_em", "")
    )

    sheets.escrever_controle(
        metadados={
            "data_ultima_atualizacao_api": data_gravar,
            "ultima_verificacao_em": agora_verificacao,
            "ultima_sincronizacao_em": ultima_sync,
            "cnpj_filtrado": config.cnpj_ente_recebedor,
            "status_geral": status_geral,
            "duracao_segundos": f"{duracao:.2f}",
            "resumo_erros": " | ".join(todas_falhas)[:4000],
        },
        resumo_abas=linhas_resumo,
    )

    logger.info(
        "Execução finalizada | status=%s | duracao=%.2fs | erros=%d | obrigatorios_com_falha=%s",
        status_geral,
        duracao,
        len(todas_falhas),
        obrigatorios_com_falha,
    )
    return 1 if obrigatorios_com_falha else 0


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(message)s",
        stream=sys.stdout,
    )
    try:
        config = carregar_config()
    except ValueError as exc:
        logger.error("Erro de configuração: %s", exc)
        sys.exit(2)

    exit_code = executar_sincronizacao(config)
    sys.exit(exit_code)


if __name__ == "__main__":
    main()
