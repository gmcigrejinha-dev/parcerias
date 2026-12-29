import unittest
from unittest.mock import MagicMock

import sync_parcerias as sp


def _mock_response(status_code: int, json_body=None, headers=None, text: str = ""):
    resp = MagicMock()
    resp.status_code = status_code
    resp.headers = headers or {}
    resp.text = text
    if json_body is not None:
        resp.json.return_value = json_body
    else:
        resp.json.side_effect = ValueError("No JSON")
    return resp


class TestNormalizacaoCnpj(unittest.TestCase):
    def test_remove_mascara_e_valida_14_digitos(self):
        self.assertEqual(sp.normalizar_cnpj("12.345.678/0001-90"), "12345678000190")
        self.assertEqual(sp.normalizar_cnpj("  12345678000190 "), "12345678000190")

    def test_rejeita_cnpj_invalido(self):
        for invalido in ("", "1234567890", "12.345.678/0001-900", "abc"):
            with self.assertRaises(ValueError):
                sp.normalizar_cnpj(invalido)

    def test_lista_multiplos_cnpjs_deduplicados(self):
        self.assertEqual(
            sp.normalizar_lista_cnpjs(
                "88.379.763/0001-36, 12.121.651/0001-19; 14.211.500/0001-87, 12121651000119"
            ),
            ("88379763000136", "12121651000119", "14211500000187"),
        )


class TestPaginacaoERetries(unittest.TestCase):
    def test_percorre_ate_total_pages(self):
        session = MagicMock()
        session.get.side_effect = [
            _mock_response(
                200,
                {
                    "data": [{"id_proposta": 1}, {"id_proposta": 2}],
                    "total_pages": 3,
                    "total_items": 5,
                    "page_number": 1,
                    "page_size": 2,
                },
            ),
            _mock_response(
                200,
                {
                    "data": [{"id_proposta": 3}, {"id_proposta": 4}],
                    "total_pages": 3,
                    "total_items": 5,
                    "page_number": 2,
                    "page_size": 2,
                },
            ),
            _mock_response(
                200,
                {
                    "data": [{"id_proposta": 5}],
                    "total_pages": 3,
                    "total_items": 5,
                    "page_number": 3,
                    "page_size": 2,
                },
            ),
        ]

        client = sp.TransferegovClient(session=session, sleep_fn=lambda _: None)
        dados, paginas = client.listar_paginado("proposta", {"cnpj_ente_recebedor": "12345678000190"})

        self.assertEqual(paginas, 3)
        self.assertEqual([d["id_proposta"] for d in dados], [1, 2, 3, 4, 5])
        self.assertEqual(session.get.call_count, 3)
        paginas_chamadas = [call.kwargs["params"]["pagina"] for call in session.get.call_args_list]
        self.assertEqual(paginas_chamadas, [1, 2, 3])

    def test_para_se_data_vazio_ou_total_pages_zero(self):
        session = MagicMock()
        session.get.return_value = _mock_response(
            200,
            {"data": [], "total_pages": 0, "total_items": 0, "page_number": 1, "page_size": 200},
        )
        client = sp.TransferegovClient(session=session, sleep_fn=lambda _: None)
        dados, paginas = client.listar_paginado("parceria", {"id_proposta": "1"})
        self.assertEqual(dados, [])
        self.assertEqual(paginas, 1)

    def test_protecao_contra_loop_se_page_number_nao_avanca(self):
        session = MagicMock()
        session.get.side_effect = [
            _mock_response(
                200,
                {"data": [{"id_op": 1}], "total_pages": 5, "total_items": 5, "page_number": 1},
            ),
            _mock_response(
                200,
                {"data": [{"id_op": 2}], "total_pages": 5, "total_items": 5, "page_number": 1},
            ),
        ]
        client = sp.TransferegovClient(session=session, sleep_fn=lambda _: None)
        dados, paginas = client.listar_paginado("ordem-pagamento")
        self.assertEqual(paginas, 2)
        self.assertEqual(len(dados), 2)

    def test_retry_com_backoff_em_429_e_503(self):
        sleeps = []
        session = MagicMock()
        session.get.side_effect = [
            _mock_response(429, headers={"Retry-After": "2"}),
            _mock_response(503),
            _mock_response(
                200,
                {"data": [{"id_parceria": 10}], "total_pages": 1, "total_items": 1, "page_number": 1},
            ),
        ]
        client = sp.TransferegovClient(session=session, sleep_fn=sleeps.append)
        dados, _ = client.listar_paginado("parceria")
        self.assertEqual(len(dados), 1)
        self.assertEqual(len(sleeps), 2)
        self.assertEqual(sleeps[0], 2.0)

    def test_http_422_loga_detail_sem_retry(self):
        session = MagicMock()
        session.get.return_value = _mock_response(
            422, json_body={"detail": [{"loc": ["query", "id_proposta"], "msg": "inválido"}]}
        )
        client = sp.TransferegovClient(session=session, sleep_fn=lambda _: None)
        with self.assertLogs("sync_parcerias", level="ERROR") as log_ctx:
            with self.assertRaises(sp.ApiClientError) as exc_ctx:
                client.listar_paginado("parceria", {"id_proposta": "x"})
        self.assertEqual(exc_ctx.exception.status_code, 422)
        self.assertEqual(session.get.call_count, 1)
        self.assertTrue(any("id_proposta" in msg for msg in log_ctx.output))


class TestAchatamentoESanitizacao(unittest.TestCase):
    def test_separar_array_aninhado_etapas_proposta(self):
        metas = [
            {
                "id_meta_proposta": 10,
                "id_proposta": 100,
                "tx_descricao": "Meta 1",
                "etapas_proposta": [
                    {"id_etapa_proposta": 1001, "nm_etapa": "Etapa A"},
                    {"id_etapa_proposta": 1002, "nm_etapa": "Etapa B"},
                ],
            }
        ]
        pais, filhos = sp.separar_array_aninhado(
            metas,
            campo_array="etapas_proposta",
            campos_fk=("id_meta_proposta", "id_proposta"),
        )
        self.assertNotIn("etapas_proposta", pais[0])
        self.assertEqual(len(filhos), 2)
        self.assertEqual(filhos[0]["id_meta_proposta"], 10)
        self.assertEqual(filhos[0]["id_proposta"], 100)
        self.assertEqual(filhos[0]["id_etapa_proposta"], 1001)

    def test_separar_array_de_escalares(self):
        programas = [{"id_programa": 7, "ufs_habilitadas": ["RS", "SC"]}]
        pais, filhos = sp.separar_array_aninhado(
            programas, campo_array="ufs_habilitadas", campos_fk=("id_programa",)
        )
        self.assertNotIn("ufs_habilitadas", pais[0])
        self.assertEqual(filhos, [{"id_programa": 7, "valor": "RS"}, {"id_programa": 7, "valor": "SC"}])

    def test_achatar_classificacao_despesa_e_preservar_typos(self):
        itens = [
            {
                "id_item_proposta": 50,
                "classificacao_despesa": {"cd_natureza": "339039", "ds_natureza": "Serviços"},
            },
            {
                "id_item_proposta": 51,
                "classificacao_despesa": None,
            },
        ]
        achatados = sp.normalizar_objetos_embutidos(itens, campos_dict=("classificacao_despesa",))
        self.assertEqual(achatados[0]["classificacao_despesa_cd_natureza"], "339039")
        self.assertNotIn("classificacao_despesa", achatados[0])
        self.assertNotIn("classificacao_despesa", achatados[1])

    def test_tipos_seguros_e_truncamento_gspread(self):
        registros = [
            {
                "id_proposta": 12345.0,
                "nr_cnpj_beneficiario_emenda": "00123456000199",
                "nr_vlr_total": "001500.50",
                "vl_total_planejamento_gastos": 1500.5,
                "in_situacao_antes_inativar": 2,
                "tx_descricao_classificao_ingresso_tipo": "x" * 49500,
                "campo_nan": float("nan"),
                "campo_inf": float("inf"),
                "campo_none": None,
            }
        ]
        matriz, avisos = sp.construir_matriz_sheets(registros, pk="id_proposta")
        cabecalho, linha = matriz[0], matriz[1]
        por_col = dict(zip(cabecalho, linha))

        self.assertEqual(por_col["id_proposta"], "12345")
        self.assertEqual(por_col["nr_cnpj_beneficiario_emenda"], "00123456000199")
        self.assertEqual(por_col["nr_vlr_total"], "001500.50")
        self.assertEqual(por_col["vl_total_planejamento_gastos"], 1500.5)
        self.assertEqual(por_col["in_situacao_antes_inativar"], 2)
        self.assertEqual(len(por_col["tx_descricao_classificao_ingresso_tipo"]), sp.MAX_CELL_CHARS)
        self.assertEqual(por_col["campo_nan"], "")
        self.assertEqual(por_col["campo_inf"], "")
        self.assertEqual(por_col["campo_none"], "")
        self.assertTrue(len(avisos) == 1)


class TestLotesSeparadosPorVirgula(unittest.TestCase):
    def test_divide_em_lotes_de_ate_50_ids_unicos(self):
        ids = [str(i) for i in range(1, 121)] + ["1", "2", None, ""]
        lotes = sp.gerar_lotes_ids(ids, max_itens=50, max_chars=1800)
        self.assertEqual(len(lotes), 3)
        self.assertEqual(len(lotes[0].split(",")), 50)
        self.assertEqual(len(lotes[1].split(",")), 50)
        self.assertEqual(len(lotes[2].split(",")), 20)

    def test_respeita_limite_de_caracteres_da_url(self):
        ids = [f"1000000000{i:02d}" for i in range(20)]  # 12 chars cada
        lotes = sp.gerar_lotes_ids(ids, max_itens=50, max_chars=40)
        for lote in lotes:
            self.assertLessEqual(len(lote), 40)
        todos_ids = [item for lote in lotes for item in lote.split(",")]
        self.assertEqual(len(todos_ids), 20)


class TestChecagemDataAtualizacao(unittest.TestCase):
    def test_regras_de_decisao(self):
        self.assertFalse(
            sp.deve_atualizar_dados("2026-12-29T05:00:00Z", "2026-12-29T05:00:00Z", False, "SUCESSO")
        )
        self.assertTrue(
            sp.deve_atualizar_dados("2026-12-29T17:00:00Z", "2026-12-29T05:00:00Z", False, "SUCESSO")
        )
        self.assertTrue(
            sp.deve_atualizar_dados("2026-12-29T05:00:00Z", "2026-12-29T05:00:00Z", True, "SUCESSO")
        )
        self.assertTrue(sp.deve_atualizar_dados(None, "2026-12-29T05:00:00Z", False, "SUCESSO"))
        self.assertTrue(
            sp.deve_atualizar_dados("2026-12-29T05:00:00Z", "2026-12-29T05:00:00Z", False, "SUCESSO_PARCIAL")
        )

    def test_curto_circuito_atualiza_apenas_ultima_verificacao(self):
        config = sp.Config(
            google_credentials_json="{}",
            spreadsheet_id="fake-id",
            cnpj_ente_recebedor="12345678000190",
            cd_ibge_recebedor=None,
            filtrar_por_ibge=False,
            forcar_atualizacao=False,
        )
        mock_api = MagicMock()
        mock_api.obter_data_atualizacao.return_value = "2026-12-29T05:00:00Z"

        mock_writer = MagicMock()
        mock_writer.ler_controle.return_value = {
            "data_ultima_atualizacao_api": "2026-12-29T05:00:00Z",
            "status_geral": "SUCESSO",
        }

        rc = sp.executar_sincronizacao(config=config, client=mock_api, writer=mock_writer)

        self.assertEqual(rc, 0)
        mock_writer.atualizar_ultima_verificacao.assert_called_once()
        mock_writer.escrever_tabela.assert_not_called()
        mock_api.listar_paginado.assert_not_called()


if __name__ == "__main__":
    unittest.main()
