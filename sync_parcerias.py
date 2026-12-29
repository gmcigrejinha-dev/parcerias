#!/usr/bin/env python3
"""Sincronização pública do módulo Gestão de Parcerias (Transferegov.br) para Google Sheets.

Contrato base: OpenAPI 3.1.0, v1.0
Base URL: https://api-publica.transferegov.gestao.gov.br/parcerias
"""

from __future__ import annotations

import json
import logging
import math
import os
import random
import re
import sys
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
from typing import Any, Callable, Iterable

import gspread
import pandas as pd
import requests
from google.oauth2.service_account import Credentials
from gspread.exceptions import APIError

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

    def escrever_tabela(
        self,
        nome_aba: str,
        registros: list[dict[str, Any]],
        pk: str | None = None,
        colunas_prioritarias: tuple[str, ...] = (),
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
) -> None:
    try:
        linhas_gravadas = writer.escrever_tabela(
            nome_aba=nome_aba,
            registros=registros,
            pk=pk,
            colunas_prioritarias=colunas_prioritarias,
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
                extrair_filhos=(ep in gravar and EXTRAIR_ABAS_FILHAS.get("beneficiario_indicacao", True)),
            )
            beneficiario_ok = True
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
                extrair_filhos=(ep in gravar and EXTRAIR_ABAS_FILHAS.get("categoria_despesa_proposta", True)),
            )
            proposta_ok = True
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
                        extrair_filhos=(ep in gravar and EXTRAIR_ABAS_FILHAS.get(aba_filha, True)),
                    )
                    dados_filhas[aba_filha] = filhos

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
                    extrair_filhos=(ep in gravar and EXTRAIR_ABAS_FILHAS.get("tipo_analise_proposta", True)),
                )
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
                    extrair_filhos=(ep in gravar and EXTRAIR_ABAS_FILHAS.get("publicacao_parceria", True)),
                )
                parceria_ok = True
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
                    extrair_filhos=(ep in gravar and EXTRAIR_ABAS_FILHAS.get("classificacao_ingresso", True)),
                )
                conta_ok = True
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
