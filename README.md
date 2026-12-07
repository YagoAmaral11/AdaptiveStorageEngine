# Adaptive Storage Engine — Estrutura de Dados II

**Repositório:** [https://github.com/YagoAmaral11/AdaptiveStorageEngine/](https://github.com/YagoAmaral11/AdaptiveStorageEngine/)

## Integrantes

* José Pedro da Silva Basto
* Yago Amaral Souza

## Linguagem, pré-requisitos e compilação

* **Linguagem e versão:** C# (.NET SDK 10.0 / `net10.0`)
* **Ambiente:** Linux com `bash`
* **Dependências externas:** nenhuma (utiliza apenas a biblioteca padrão do .NET)
* **Opcional para conferência dos testes:** Python 3 (`check_results.py`)

O script `run.sh` compila automaticamente o projeto na primeira execução usando o comando:

```bash
dotnet build src/AdaptiveStorageEngine.csproj -c Release -o .build
```

Nas execuções seguintes, reutiliza os binários compilados em `.build/` e executa o motor com `dotnet` apontando o diretório de trabalho para `--data-dir` (com `--stream-put` habilitado).

## Execução

```bash
chmod +x run.sh
./run.sh --data-dir CAMINHO_DADOS --input CAMINHO_WORKLOAD.jsonl --output CAMINHO_SAIDA.jsonl
```

### Testes do grupo (`tests/`)

```bash
# Teste 1: CRUD, bordas de uint64, UTF-8, sobrescrita, remoção e reinserção
./run.sh --data-dir /tmp/ed2_t1 --input tests/01_crud_bordas.jsonl --output /tmp/ed2_t1.out.jsonl
python3 check_results.py tests/01_crud_bordas.expected.jsonl /tmp/ed2_t1.out.jsonl

# Teste 2: Valores multipágina (4.200 B), reuso de páginas e persistência entre processos
./run.sh --data-dir /tmp/ed2_t2 --input tests/02_multipagina_setup.jsonl --output /tmp/ed2_t2_setup.out.jsonl
python3 check_results.py tests/02_multipagina_setup.expected.jsonl /tmp/ed2_t2_setup.out.jsonl
./run.sh --data-dir /tmp/ed2_t2 --input tests/02_multipagina_restart.jsonl --output /tmp/ed2_t2_restart.out.jsonl
python3 check_results.py tests/02_multipagina_restart.expected.jsonl /tmp/ed2_t2_restart.out.jsonl

# Teste 3: Erros explícitos do protocolo e linhas em branco
./run.sh --data-dir /tmp/ed2_t3 --input tests/03_erros_protocolo.jsonl --output /tmp/ed2_t3.out.jsonl
python3 check_results.py tests/03_erros_protocolo.expected.jsonl /tmp/ed2_t3.out.jsonl
```

## Formato dos arquivos persistentes (`database.dat`)

O estado persistente é armazenado em um único arquivo binário (`database.dat`) dentro de `--data-dir`, dividido em páginas fixas de **4.096 bytes** (*little-endian*):

* **Página 0 (metadados — 24 B úteis):** ID inicial e quantidade de entradas da `pageTable` e da `tombstoneTable`.
* **Páginas da `pageTable`:** lista encadeada de páginas (`nextPageId` de 8 B + até 255 pares `(key: uint64, firstPageId: uint64)` de 16 B).
* **Páginas da `tombstoneTable`:** lista encadeada de páginas (`nextPageId` de 8 B + até 511 IDs `uint64` ordenados de páginas livres).
* **Páginas de dados:** cabeçalho `DataPageHeader` de 32 B (tag `0xA5` + `NextPageId`, `Key`, `FirstPageId`, `Index`, `PageCount`) seguido de 4.064 B de payload UTF-8. Valores maiores que 4.064 B são encadeados em múltiplas páginas, com preenchimento `0x00` no final do último bloco.

## Arquitetura adotada

* **Entrada/saída JSONL:** leitura linha a linha com suporte a gravação em fluxo (`--stream-put`) para evitar carregar valores grandes inteiros na RAM, e resposta JSONL sequencial preservando `id` e `status`.
* **Índice e espaço livre:** tabela hash em memória (`pageTable`) persistida em disco, combinada à `tombstoneTable` e ao índice de intervalos contíguos (`FreePageIntervalIndex`) para reaproveitar páginas liberadas em sobrescritas e remoções.
* **Camada física e cache:** acesso posicional em páginas de 4.096 B (`PageStore` via `RandomAccess`), com cache LFU limitado (`FrequencyCache`) para páginas e valores curtos.
* **Integridade (`verify`):** leitura direta do disco sem cache para validar alinhamento, cabeçalhos, tabelas e cadeias de dados, com geração de backup e reparo atômico em caso de inconsistência.

## Limitações conhecidas

* Cada chave ativa ocupa no mínimo uma página de 4.096 bytes (fragmentação interna para valores muito curtos).
* As tabelas `pageTable` e `tombstoneTable` são gravadas em disco no encerramento normal; recuperação após falha abrupta (*crash recovery* / WAL) não é suportada.
* Bytes nulos (`\u0000`) estritamente ao final de um valor são removidos na leitura devido ao preenchimento com `0x00` da última página.
* Execução sequencial em processo único por `--data-dir` (sem concorrência entre processos e sem `SCAN`).