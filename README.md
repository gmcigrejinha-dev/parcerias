# Automação Transferegov.br (Gestão de Parcerias) → Google Sheets

Sincroniza os dados públicos da API do módulo **Gestão de Parcerias** (`https://api-publica.transferegov.gestao.gov.br/parcerias`) com uma planilha do Google Sheets via **GitHub Actions** às **05:00** e **17:00 BRT** (`0 8,20 * * *` UTC) e sob demanda (`workflow_dispatch`).

## 1. Configurar Service Account no Google Cloud

1. Acesse o [Google Cloud Console](https://console.cloud.google.com/) e crie (ou selecione) um projeto.
2. Em **APIs e Serviços → Biblioteca**, ative a **Google Sheets API**. *(A Google Drive API não é necessária, pois o script acessa a planilha diretamente pelo `SPREADSHEET_ID`.)*
3. Em **APIs e Serviços → Credenciais → Criar credenciais → Conta de serviço**, crie uma Service Account.
4. Na conta criada, acesse a aba **Chaves → Adicionar chave → Criar nova chave → JSON** e baixe o arquivo.

## 2. Compartilhar a planilha

1. Abra a planilha do Google Sheets de destino.
2. Clique em **Compartilhar** e adicione o campo `client_email` do JSON da Service Account com permissão de **Editor**.
3. Copie o `SPREADSHEET_ID` da URL:
   `https://docs.google.com/spreadsheets/d/<SPREADSHEET_ID>/edit`

## 3. Configurar Secrets no GitHub

No repositório, acesse **Settings → Secrets and variables → Actions → New repository secret**:

| Secret | Obrigatório | Descrição |
|---|---|---|
| `GOOGLE_CREDENTIALS_JSON` | Sim | Conteúdo JSON completo da chave da Service Account. |
| `SPREADSHEET_ID` | Sim | ID da planilha no Google Sheets. |
| `CNPJ_ENTE_RECEBEDOR` | Sim | CNPJ do ente (com ou sem máscara; normalizado para 14 dígitos). |
| `CD_IBGE_RECEBEDOR` | Não | Código IBGE inteiro do município (usado apenas se `FILTRAR_POR_IBGE=true`). |
| `FILTRAR_POR_IBGE` | Não | Default `false`. Se `true`, complementa `/proposta` por `cd_ibge_recebedor`. |

Para executar manualmente ignorando a checagem de `/data-atualizacao`, acesse **Actions → Sincronizar Transferegov Parcerias → Run workflow** e marque **`forcar_atualizacao`**.

## 4. Personalizar `ENDPOINTS_ATIVOS`

No topo de `sync_parcerias.py`, ajuste `ENDPOINTS_ATIVOS` (`True`/`False`) para escolher quais dos 20 endpoints serão coletados e gravados:

- **`BUSCAR_PAIS_EM_MEMORIA_SE_DESATIVADO = True`**: se um filho estiver ativo e o pai estiver desativado, o pai é consultado apenas em memória para extrair IDs (sem gravar sua aba). Se `False`, os filhos dependentes são pulados com aviso.
- **`EXTRAIR_ABAS_FILHAS`**: ativa ou desativa a criação de abas filhas normalizadas (`etapa_proposta`, `publicacao_parceria`, `classificacao_ingresso`, etc.).
- **`ENDPOINTS_OBRIGATORIOS`**: endpoints cuja falha faz o workflow encerrar com exit code `1` (após preservar abas existentes e registrar o erro em `_controle`).

## 5. Teste local

```bash
pip install -r requirements.txt
python -m unittest discover -s tests -v
