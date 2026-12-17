# BEM-api

## Requisitos

- Python 3.12
- Make para os atalhos locais
- uv (https://docs.astral.sh/uv/getting-started/installation/)
- Docker + Docker Compose (para ambiente completo com API, DB, Redis e MinIO)

### Acesso ao Infisical

Os atalhos com `:infisical` exigem os seguintes pré-requisitos.

- [CLI do Infisical](https://infisical.com/docs/cli/overview) instalada.
- Acesso à organização **G2BC** no Infisical Cloud (US).
- Permissão para ler os segredos da raiz (`/`) do ambiente `dev` no projeto `BEM-api`.

Se ainda não tiver acesso, peça à equipe responsável pela G2BC um convite para
a organização e a permissão de leitura no projeto. Para trabalhar com o `.env`
local, você pode pular essa configuração.

## Setup local (sem Docker)

### 1. Clonar o repositório

```bash
git clone git@github.com:G2BC/BEM-api.git
cd BEM-api
```

### 2. Sincronizar dependências

```bash
uv sync --dev
```

### 3. Ativar ambiente virtual (opcional)

```bash
source .venv/bin/activate       # Linux/macOS
.venv\Scripts\activate          # Windows
```

### 4. Escolher a origem das variáveis

Por padrão, os atalhos leem o arquivo `.env` da raiz. Se ele ainda não existir,
copie `.env.example` para `.env` e preencha os valores locais, incluindo `DATABASE_URL`.

Para usar o Infisical, execute `infisical login` e escolha Infisical Cloud (US)
e a organização G2BC. O arquivo `.infisical.yaml` vincula a CLI ao projeto
`BEM-api`. Os atalhos com `:infisical` usam a raiz de `dev` e ignoram o arquivo `.env`.

### 5. Aplicar migrações e iniciar a API

Com o banco disponível, escolha uma coluna e execute os comandos na raiz do repositório.

| Operação | Arquivo local | Infisical |
| --- | --- | --- |
| Aplicar migrações | `make migrate` | `make migrate:infisical` |
| Iniciar a API | `make dev` | `make dev:infisical` |
| Subir o Docker | `make up` | `make up:infisical` |
| Encerrar o Docker | `make down` | `make down:infisical` |

Para criar uma migração com o arquivo local, use
`uv run --env-file .env flask db migrate -m "mensagem"`.

## Setup com Docker (recomendado para desenvolvimento)

Para subir ambiente completo com restore de banco e bootstrap de MinIO, siga:

- [docker/dev/README.md](docker/dev/README.md)

## Dev Container (VS Code/Cursor)

1. Siga primeiro o setup de Docker em [docker/dev/README.md](docker/dev/README.md) (incluindo `app-policy.json` e `backup.dump`).
2. Abra o projeto normalmente para usar o `.env`. Para usar o Infisical, feche o editor e abra o projeto com `infisical run --env=dev --path=/ -- code .` para que o Compose herde as variáveis. Execute `Dev Containers: Reopen in Container`.
3. Na primeira criação do container, o comando `uv sync --dev` roda automaticamente.

## Produção

O deploy, o reinício, o snapshot e as sincronizações usam a ação local
[`load-production`](.github/actions/load-production/action.yml). Ela autentica por
[OIDC](https://infisical.com/docs/integrations/cicd/githubactions) e injeta a raiz de
`prod` no ambiente do job. O build da imagem não requer segredos.

1. No GitHub, crie o ambiente `production` e restrinja os deployments à branch
   `main` e às tags de release confiáveis.
2. No Infisical, conceda à Machine Identity do servidor leitura apenas da raiz
   de `prod` em `BEM-api`. Configure o OIDC do GitHub com estes valores.
   - Discovery URL e issuer — `https://token.actions.githubusercontent.com`
   - Audience — `https://github.com/G2BC`
   - Subject — `repo:G2BC/BEM-api:environment:production`
3. Em **Settings → Environments → production → Environment variables**, salve
   o ID da identidade em `INFISICAL_IDENTITY_ID`.
4. Confirme `APP_ENV=production`, `DATABASE_URL`, `SECRET_KEY` e `API_KEY` em
   `prod`. Faça o primeiro deploy com uma tag que contenha a integração.

Para atualizar as variáveis da API após uma rotação, execute **Restart Container**.
O workflow verifica se a tag de `APP_DIR` corresponde à imagem do container e
recria o serviço com a imagem local. O reinício manual é imediato por padrão.

Para automatizar, configure o Make para validar a assinatura do webhook do
Infisical e filtrar `secrets.modified` na raiz de `prod` do projeto `BEM-api`.
Envie `{"ref":"main","inputs":{"refresh":true}}` por POST para
`/repos/G2BC/BEM-api/actions/workflows/restart-container.yml/dispatches`
na API do GitHub. Cada evento reinicia uma espera de 30 segundos. Os reinícios
e deploys em produção entram na mesma fila.

Ao incluir uma variável da API, atualize `.env.example` e a seção
`services.api.environment` nos dois arquivos Compose.

### Sincronizações externas

| Sync               | Script                         | Frequência (UTC)              |
| ------------------ | ------------------------------ | ----------------------------- |
| BOLD               | `sync_bold.py`                 | Toda sexta-feira às 03:00AM   |
| iNaturalist        | `sync_inaturalist.py`          | Todo sábado às 03:00AM        |
| iNaturalist Photos | `sync_inaturalist_photos.py` | Toda segunda-feira às 03:00AM |
| speciesLink        | `sync_specieslink.py`          | Todo domingo às 03:00AM       |
| Mushroom Observer  | `sync_mushroom_observer.py`    | Toda quinta-feira às 03:00AM  |
| IUCN Red List      | `sync_iucn_red_list.py`        | Dia 1 de cada mês às 04:00AM  |
| MycoBank           | `sync_mycobank.py`             | Dia 2 de cada mês às 04:00AM  |

Cada workflow descobre os grupos no banco em **Plan groups**, usando a consulta
da própria integração. Espécies sem código entram em `sem_grupo`. O BEM5 é dividido
em lotes de até 50 espécies por ordem de ID. A matriz fixa os IDs de cada job
para que uma reexecução processe o mesmo lote.

- Em **Run workflow**, use `bem` para grupos (ex. `BEM5,P1`) ou `bem_id` para IDs
  internos (ex. `1,2,3`). Com os dois filtros, vale a interseção. Deixe ambos
  vazios para processar todas as espécies elegíveis.
- Cada integração executa um job por vez. Os scripts que consultam APIs por
  espécie aguardam 60 segundos por padrão antes dos lotes seguintes.
  O MycoBank baixa a MBList uma vez e compartilha os registros filtrados
  pelo artefato `mblist`.
- Se um lote falhar, os demais continuam. Use **Re-run failed jobs** para
  repetir apenas as falhas. Com Redis disponível, os scripts de consulta por
  espécie pulam os IDs concluídos no mesmo dia UTC. Se a lista de espécies
  elegíveis mudou ou o artefato expirou, inicie uma nova execução.

Os syncs podem ser executados localmente com `uv run --env-file .env python scripts/<script>.py`.
Quando quiser limitar a execução a espécies específicas, use `BEM_ID` com os IDs internos da
tabela `species` ou `BEM` com os códigos BEM.

Exemplos:

```bash
BEM_ID=1 uv run --env-file .env python scripts/sync_mycobank.py
BEM=BEM1 uv run --env-file .env python scripts/sync_mycobank.py
```

Para a IUCN Red List, informe também a chave da API:

```bash
IUCN_API_KEY="sua-chave" BEM_ID=1 uv run --env-file .env python scripts/sync_iucn_red_list.py
IUCN_API_KEY="sua-chave" BEM=BEM1 uv run --env-file .env python scripts/sync_iucn_red_list.py
```

Se a IUCN retornar HTML com `Just a moment...`, a requisição local foi bloqueada pelo
Cloudflare. Nesse caso, o código pode estar correto mesmo com `HTTP 403`; teste em outra rede
ou rode o workflow no runner self-hosted.

### ⚠️ Mantenha as regras de Lint e Formatação

Para garantir a consistência e a qualidade do código neste projeto, **antes de mesclar uma PR**, certifique-se de que seu código passou na ferramenta de lint e formatação (`ruff`) durante a execução da action de CI.

### 🛠️ Dicas

Rode `uv run ruff check .` e `uv run ruff format .` antes de commitar.

## 📄 Licença

Distribuído sob a Licença MIT. Veja `LICENSE` para mais informações.
