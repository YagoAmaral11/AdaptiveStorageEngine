# Adaptive Storage Engine — Estrutura de Dados II

* **Repositório (GitHub):** [https://github.com/YagoAmaral11/AdaptiveStorageEngine/](https://github.com/YagoAmaral11/AdaptiveStorageEngine/)
* **Arquivos completos (Google Drive):** [https://drive.google.com/drive/folders/1cX-LTOaKjpEQrkh89NSkupg4A9e5Jmrf?usp=sharing](https://drive.google.com/drive/folders/1cX-LTOaKjpEQrkh89NSkupg4A9e5Jmrf?usp=sharing)
* **Vídeo — Apresentação do trabalho:** [https://youtu.be/sD_EvuzHfi8](https://youtu.be/sD_EvuzHfi8)
* **Vídeo — Testes do código:** [https://youtu.be/xxVyDfSk_48](https://youtu.be/xxVyDfSk_48)

> **Obs.:** Além do vídeo apresentando o trabalho com slides, fizemos um vídeo adicional executando a engine com workloads pesados para testar o desempenho e o uso de memória do projeto, além de analisar a arquitetura do arquivo `database.dat`, inspecionando os bytes gravados de acordo com um workload.

## Integrantes

* José Pedro da Silva Basto
* Yago Amaral Souza

## Linguagem, pré-requisitos e compilação

* **Linguagem e versão:** C# (.NET SDK 10.0 / `net10.0`)
* **Ambiente:** Linux com `bash` (com compatibilidade para testes locais no Git Bash do Windows)
* **Dependências externas:** nenhuma (utiliza apenas a biblioteca padrão do .NET)
* **Opcional para conferência dos testes:** Python (`check_results.py`)

O script `run.sh` compila automaticamente o projeto na primeira execução usando o comando:

```bash
dotnet build AdaptiveStorageEngine.csproj -c Release -o .build
```

Nas execuções seguintes, reutiliza os binários compilados em `.build/` e executa o motor com `dotnet` apontando o diretório de trabalho para `--data-dir` (com `--stream-put` habilitado).

## Execução

### Via `run.sh` (contrato padrão)

```bash
chmod +x run.sh
./run.sh --data-dir CAMINHO_DADOS --input CAMINHO_WORKLOAD.jsonl --output CAMINHO_SAIDA.jsonl
```

O script `run.sh` encapsula a invocação do binário compilado com `--stream-put` habilitado e os valores padrão de cache da engine (`1.048.576` bytes para o cache de valores e `128` páginas para o cache de páginas).

### Execução direta pelo binário compilado (ajuste de cache e streaming)

Após a compilação em `.build/`, também é possível executar o motor diretamente (a partir do diretório desejado para o `database.dat`) configurando os limites de cache e o modo de leitura em fluxo:

```bash
dotnet .build/AdaptiveStorageEngine.dll CAMINHO_WORKLOAD.jsonl \
  -o CAMINHO_SAIDA.jsonl \
  --value-cache-bytes 1048576 \
  --page-cache-pages 128 \
  --stream-put
```

Argumentos aceitos pela linha de comando:

* `<entrada.jsonl>` *(obrigatório, 1º argumento)*: caminho do arquivo de workload em formato JSON Lines.
* `-o <saida.jsonl>`: caminho do arquivo de respostas (padrão: `responses.jsonl`).
* `--value-cache-bytes <N>`: orçamento máximo em bytes do cache de valores do `InformationStore` (inteiro `>= 0`; `0` desativa o cache; padrão: `1048576`, equivalente a 1 MiB).
* `--page-cache-pages <N>`: limite máximo de páginas de 4.096 B no cache do `PageStore` (inteiro `>= 0`; `0` desativa o cache; padrão: `128`, equivalente a 512 KiB).
* `--stream-put`: ativa a leitura em fluxo (`StreamingWorkloadReader`) para operações `PUT`, gravando valores grandes diretamente em páginas sem materializar a string inteira na RAM (desativado por padrão na execução direta; ativado automaticamente pelo `run.sh`).

### Testes do grupo (`tests/`)

```bash
# Teste 1: CRUD, bordas de uint64, UTF-8, sobrescrita, remoção e reinserção
./run.sh --data-dir /tmp/ed2_t1 --input tests/01_crud_bordas.jsonl --output /tmp/ed2_t1.out.jsonl
python check_results.py tests/01_crud_bordas.expected.jsonl /tmp/ed2_t1.out.jsonl

# Teste 2: Valores multipágina (4.200 B), reuso de páginas e persistência entre processos
./run.sh --data-dir /tmp/ed2_t2 --input tests/02_multipagina_setup.jsonl --output /tmp/ed2_t2_setup.out.jsonl
python check_results.py tests/02_multipagina_setup.expected.jsonl /tmp/ed2_t2_setup.out.jsonl
./run.sh --data-dir /tmp/ed2_t2 --input tests/02_multipagina_restart.jsonl --output /tmp/ed2_t2_restart.out.jsonl
python check_results.py tests/02_multipagina_restart.expected.jsonl /tmp/ed2_t2_restart.out.jsonl

# Teste 3: Erros explícitos do protocolo e linhas em branco
./run.sh --data-dir /tmp/ed2_t3 --input tests/03_erros_protocolo.jsonl --output /tmp/ed2_t3.out.jsonl
python check_results.py tests/03_erros_protocolo.expected.jsonl /tmp/ed2_t3.out.jsonl
```

Os workloads maiores utilizados nos testes de desempenho e memória restrita (Workloads A, B e C) também estão na pasta `tests/` e têm seus resultados detalhados em `report.pdf`.

## Formato dos arquivos persistentes (`database.dat`)

O estado persistente é armazenado em um único arquivo binário (`database.dat`) dentro de `--data-dir`, dividido em páginas fixas de **4.096 bytes** (*little-endian*):

* **Página 0 (metadados — 24 B úteis):** ID inicial e quantidade de entradas da `pageTable` e da `tombstoneTable`.
* **Páginas da `pageTable`:** lista encadeada de páginas (`nextPageId` de 8 B + até 255 pares `(key: uint64, firstPageId: uint64)` de 16 B).
* **Páginas da `tombstoneTable`:** lista encadeada de páginas (`nextPageId` de 8 B + até 511 IDs `uint64` ordenados de páginas livres).
* **Páginas de dados:** cabeçalho `DataPageHeader` de 32 B (tag `0xA5` + `NextPageId`, `Key`, `FirstPageId`, `Index`, `PageCount`) seguido de 4.064 B de payload UTF-8. Valores maiores que 4.064 B são encadeados em múltiplas páginas, com preenchimento `0x00` no final do último bloco.

## Arquitetura adotada

* **Entrada/saída JSONL:** leitura linha a linha com suporte a gravação em fluxo (`--stream-put`) para evitar carregar valores grandes inteiros na RAM, leitura paginada em `GET` e resposta JSONL sequencial preservando `id` e `status`.
* **Índice e espaço livre:** tabela hash em memória (`pageTable`) persistida em disco, combinada à `tombstoneTable` e ao índice de intervalos contíguos (`FreePageIntervalIndex`) para reaproveitar páginas liberadas em sobrescritas e remoções.
* **Camada física e cache:** acesso posicional em páginas de 4.096 B (`PageStore` via `RandomAccess`), com cache LFU limitado (`FrequencyCache`) configurável via linha de comando para páginas e valores curtos.
* **Integridade (`verify`):** leitura direta do disco sem cache para validar alinhamento, cabeçalhos, tabelas e cadeias de dados, com geração de backup e reparo atômico em caso de inconsistência.

## Limitações conhecidas

* Cada chave ativa ocupa no mínimo uma página de 4.096 bytes (fragmentação interna para valores muito curtos).
* As tabelas `pageTable` e `tombstoneTable` são gravadas em disco no encerramento normal; recuperação após falha abrupta (*crash recovery* / WAL) não é suportada.
* Bytes nulos (`\u0000`) estritamente ao final de um valor são removidos na leitura devido ao preenchimento com `0x00` da última página.
* O runtime .NET impõe um custo fixo base de aproximadamente 10 a 15 MiB de memória comprometida, e a operação `verify` exige estruturas auxiliares em RAM para auditar páginas, cadeias e tombstones, restringindo a execução sob tetos extremos de memória em bases grandes.
* Execução sequencial em processo único por `--data-dir` (sem concorrência entre processos e sem `SCAN`).
