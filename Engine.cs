using Microsoft.Win32.SafeHandles;
using System.Buffers.Binary;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace AdaptiveStorageEngine;

public static partial class Engine
{
    public const string DatabaseFileName = "database.dat";
    private const int PageSize = 4096; // 2 ^ 12
    private const int PageTableEntrySize = sizeof(ulong) * 2;
    private const int TombstoneEntrySize = sizeof(ulong);

    private static readonly Queue<Request> RequestQueue = [];
    private static int queueCapacity = 10;    
    public static int QueueCapacity => queueCapacity;
    private static string responseFilePath = "responses.jsonl";

    private static readonly object PageFileHandleLock = new();
    private static readonly SemaphoreSlim PageAllocationLock = new(1, 1);
    private static readonly SemaphoreSlim MetadataLock = new(1, 1);
    private static SafeFileHandle? pageFileHandle;        

    private static Metadata metadata = new();
    private static bool metadataAvailable;
    private static bool metadataDirty;

    private static readonly JsonSerializerOptions ResponseSerializerOptions = new()
    {
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
        Converters =
        {
            new JsonStringEnumConverter()
        }
    };
    
    // TODO: Adicionar uma recuperação básica de erros, e salvar eventualmente a tabela de páginas/tombstones, efetivamente zerando a recuperação de erros
    // TODO: PROXIMAS ETAPAS -> Reorganizar e renomear funções, refatorar para melhor eficiência (freePageIntervals, por ex. sub. por um IntervalTree), criar classes para separar camadas da Engine
    //       Com uma camada superior que processa a fila, gerencia as informações (chave-valor) e a mantém uma cache na memória para informações e as tabelas usadas
    //       Com uma camada inferior que atualiza e gerencia diretamente o arquivo .db, criando páginas 
    // TODO: PROXIMAS ETAPAS -> Implementar uma cache à nível de informação, mantendo as informações mais acessadas na memória principal. Se essa memória for atualizada,
    //       atualizar ela na memória secundária também
    // TODO: PROXIMAS ETAPAS -> Implementar uma cache à nível de páginas, mantendo as páginas mais acessadas na memória principal. Se essa página for atualizada, 
    //       atualizar ela na memória secundária também    
    // TODO: PROXIMAS ETAPAS -> NO FUTURO, CRIAR ALGUMA FORMA DE SALVAR A PAGE TABLE E A TOMBSTONE TABLE SEREM ATUALIZADAS SEMPRE QUANDO HOUVER UMA DELEÇÃO OU UMA ADIÇÃO.
    //       UMA FORMA DE FAZER ISSO É MUDAR A FORMA/ESTRUTURA COMO ESSAS LISTAS/TABELAS SÃO SALVAS NAS PÁGINAS DO .DB, USANDO UMA E.D. EFICIENTE PARA BUSCA, ADIÇÃO E REMOÇÃO,
    //       MAS QUE FUNCIONE COM A PAGINAÇÃO QUE ESTÁ SENDO FEITA.
    //       UMA POSSÍVEL FORMA (E AÍ JÁ CONECTAR COM OUTRO SISTEMA QUE DEVE SER FEITO) É CRIAR UM SISTEMA DE RECUPERAÇÃO DE ERROS PARA SALVAR QUAIS FORAM AS MODIFICAÇÕES
    //       E SÓ DE VEZ EM QUANDO REALMENTE ESCREVER A TABELA INTEIRA (COMO JÁ ESTÁ SENDO FEITO, MAS NO MOMENTO NÃO TERÁ RECUPERAÇÃO DE ERROS) NO .DB.
    //       TALVEZ SEJA POSSÍVEL USAR UMA E.D.EDITAR/ATUALIZAR ELA O TEMPO INTEIRO EM TEMPO REAL    


    /// <summary>Inicializa o arquivo, o header da metadata e as duas tabelas em memória.</summary>
    /// <param name="cancellationToken">Token usado para cancelar a leitura.</param>
    /// <exception cref="IOException">Lançada quando o arquivo não pode ser criado ou lido.</exception>
    /// <exception cref="InvalidDataException">Lançada quando o layout do arquivo é inválido.</exception>
    public static async Task Initialize(CancellationToken cancellationToken = default)
    {
        try
        {
            if (!File.Exists(DatabaseFileName))
                await CreateDatabaseFileAsync(cancellationToken);

            metadata = await LoadMetadataAsync(cancellationToken);
            metadataAvailable = true;
            metadataDirty = false;
        }
        catch
        {
            metadataAvailable = false;
            ClosePageFileHandle();
            throw;
        }
    }

    /// <summary>Salva as tabelas em memória no arquivo e fecha o handle do database.</summary>
    /// <param name="cancellationToken">Token usado para cancelar a gravação.</param>
    /// <exception cref="IOException">Lançada quando as tabelas não podem ser gravadas.</exception>
    public static async Task ShutdownAsync(CancellationToken cancellationToken = default)
    {
        try
        {
            if (metadataAvailable && metadataDirty)
                await SaveTablesAsync(cancellationToken);
        }
        finally
        {
            ClosePageFileHandle();
            metadataAvailable = false;
            metadataDirty = false;
        }
    }

    private static void ClosePageFileHandle()
    {
        lock (PageFileHandleLock)
        {
            pageFileHandle?.Dispose();
            pageFileHandle = null;
        }
    }

    /// <summary>Adiciona uma requisição à fila e processa a fila quando sua capacidade é atingida.</summary>
    /// <param name="request">Requisição a ser adicionada.</param>
    /// <exception cref="ArgumentNullException">Lançada quando a requisição é nula.</exception>
    public static void AddRequest(Request request)
    {
        ArgumentNullException.ThrowIfNull(request);
        RequestQueue.Enqueue(request);
        if (RequestQueue.Count >= QueueCapacity)
            ProcessQueue();
    }

    /// <summary>Define o caminho do arquivo JSONL de respostas.</summary>
    /// <param name="path">Caminho do arquivo de respostas.</param>
    public static void SetResponseFilePath(string path)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(path);
        responseFilePath = path;
    }

    /// <summary>Processa as requisições pendentes.</summary>
    public static void ProcessQueue()
    {
        while (RequestQueue.Count > 0)
        {
            Request request = RequestQueue.Dequeue();
            object response = request switch
            {
                VerifyRequest verifyRequest => VerifyAsync(verifyRequest.id).GetAwaiter().GetResult(),
                PutRequest or GetRequest or RemoveRequest when !metadataAvailable =>
                    new ErorResponse(request.id, ResponseType.error, "Os metadados do banco estão indisponíveis. Execute VERIFY.", JsonSerializer.Serialize(request)),
                PutRequest putRequest => ProcessPutRequest(putRequest),
                GetRequest getRequest => ProcessGetRequest(getRequest),
                RemoveRequest removeRequest => ProcessRemoveRequest(removeRequest),
                ErroredRequest erroredRequest => new ErorResponse(erroredRequest.id, ResponseType.error, erroredRequest.error, erroredRequest.rawJson),
                _ => new ErorResponse(request.id, ResponseType.error, $"Operação não suportada: {request.op}.", JsonSerializer.Serialize(request))
            };

            AppendResponse(response);
        }
    }

    private static SimpleResponse ProcessPutRequest(PutRequest request)
    {
        if (metadata.pageTable.ContainsKey(request.key))
            DeleteInformationAsync(request.key).GetAwaiter().GetResult();

        CreateInformationAsync(request.key, request.value).GetAwaiter().GetResult();
        return new SimpleResponse(request.id, ResponseType.ok);
    }

    private static GetResponse ProcessGetRequest(GetRequest request)
    {
        try
        {
            ulong firstPageId = GetInformationFirstPageId(request.key);
            string value = ReadInformationAsync(firstPageId, request.key, default).GetAwaiter().GetResult();
            return new GetResponse(request.id, ResponseType.ok, value);
        }
        catch (KeyNotFoundException)
        {
            return new GetResponse(request.id, ResponseType.not_found, null);
        }
    }

    private static SimpleResponse ProcessRemoveRequest(RemoveRequest request)
    {
        DeleteInformationAsync(request.key).GetAwaiter().GetResult();
        return new SimpleResponse(request.id, ResponseType.ok);
    }

    private static void AppendResponse(object response)
    {
        string jsonLine = JsonSerializer.Serialize(response, ResponseSerializerOptions) + Environment.NewLine;
        try
        {
            File.AppendAllText(responseFilePath, jsonLine);
        }
        catch (Exception exception) when (exception is IOException or UnauthorizedAccessException or ArgumentException or NotSupportedException)
        {
            throw new WorkloadFileException($"Não foi possível gravar a resposta no arquivo de saída '{responseFilePath}'.", exception);
        }
    }

    /// <summary>Cria uma página zerada no final do arquivo e retorna seu ID.</summary>
    /// <param name="cancellationToken">Token usado para cancelar a operação.</param>
    /// <returns>ID da página criada.</returns>
    /// <exception cref="InvalidDataException">Lançada quando o tamanho do arquivo não é múltiplo do tamanho da página.</exception>
    public static async Task<ulong> CreateEmptyPageAsync(CancellationToken cancellationToken = default)
    {
        await PageAllocationLock.WaitAsync(cancellationToken);
        try
        {
            return await AppendEmptyPageUnsafeAsync(cancellationToken);
        }
        finally
        {
            PageAllocationLock.Release();
        }
    }

    /// <summary>Cria uma informação, reutilizando tombstones antes de anexar páginas novas.</summary>
    /// <param name="informationId">ID lógico da informação.</param>
    /// <param name="information">Texto a ser armazenado em UTF-8.</param>
    /// <param name="cancellationToken">Token usado para cancelar a operação.</param>
    /// <returns>ID da primeira página física da informação.</returns>
    /// <exception cref="InvalidOperationException">Lançada quando o ID já existe.</exception>
    public static async Task<ulong> CreateInformationAsync(ulong informationId, string information, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(information);
        await MetadataLock.WaitAsync(cancellationToken);
        try
        {
            if (metadata.pageTable.ContainsKey(informationId))
                throw new InvalidOperationException($"A informação com ID {informationId} já existe.");

            byte[] bytes = Encoding.UTF8.GetBytes(information);
            int contentSize = PageSize - DataPageHeader.Size;
            int pageCount = Math.Max(1, checked((int)(((long)bytes.Length + contentSize - 1) / contentSize)));
            List<ulong> pageIds = await AllocatePagesUnsafeAsync(pageCount, cancellationToken);

            int offset = 0;
            for (int index = 0; index < pageIds.Count; index++)
            {
                byte[] page = new byte[PageSize];
                ulong nextPageId = index + 1 < pageIds.Count ? pageIds[index + 1] : pageIds[index];
                new DataPageHeader(nextPageId, informationId, pageIds[0], (uint)index, (uint)pageCount).Write(page);
                int count = Math.Min(contentSize, bytes.Length - offset);
                if (count > 0)
                {
                    bytes.AsSpan(offset, count).CopyTo(page.AsSpan(DataPageHeader.Size, count));
                    offset += count;
                }
                await WritePageAsync(pageIds[index], page, cancellationToken);
            }

            metadata.pageTable.Add(informationId, pageIds[0]);
            metadata.pageTableSize++;
            metadataDirty = true;
            return pageIds[0];
        }
        finally
        {
            MetadataLock.Release();
        }
    }

    /// <summary>Obtém a primeira página física associada a um ID lógico.</summary>
    /// <param name="informationId">ID lógico consultado.</param>
    /// <returns>ID da primeira página da informação.</returns>
    /// <exception cref="KeyNotFoundException">Lançada quando o ID não está na pageTable.</exception>
    public static ulong GetInformationFirstPageId(ulong informationId)
    {
        if (!metadata.pageTable.TryGetValue(informationId, out ulong pageId))
            throw new KeyNotFoundException($"A informação com ID {informationId} não foi encontrada.");
        return pageId;
    }

    /// <summary>Lê todas as páginas encadeadas de uma informação e reconstrói seu texto UTF-8.</summary>
    /// <param name="firstPageId">ID da primeira página da informação.</param>
    /// <param name="cancellationToken">Token usado para cancelar a leitura.</param>
    /// <returns>Texto armazenado.</returns>
    /// <exception cref="InvalidDataException">Lançada quando a cadeia contém um ciclo inválido.</exception>
    public static Task<string> ReadInformationAsync(ulong firstPageId, CancellationToken cancellationToken = default)
        => ReadInformationAsync(firstPageId, null, cancellationToken);

    private static async Task<string> ReadInformationAsync(ulong firstPageId, ulong? key, CancellationToken cancellationToken)
    {
        var bytes = new List<byte>();
        var visited = new HashSet<ulong>();
        ulong current = firstPageId;
        DataPageHeader first = default;
        uint index = 0;
        while (true)
        {
            if (!visited.Add(current))
                throw new InvalidDataException("Foi encontrado um ciclo inválido nas páginas da informação.");
            byte[] page = await ReadExistingDataPageAsync(current, cancellationToken);
            DataPageHeader header = DataPageHeader.Read(page, current);
            if (index == 0)
                first = header;
            ValidateDataPage(header, first, firstPageId, current, index);
            if (key.HasValue && header.Key != key.Value)
                throw new InvalidDataException($"A página {current} pertence a outra chave. Execute VERIFY.");
            bytes.AddRange(page.AsSpan(DataPageHeader.Size).ToArray());
            if (header.NextPageId == current)
                break;
            current = header.NextPageId;
            index++;
        }
        int length = bytes.Count;
        while (length > 0 && bytes[length - 1] == 0)
            length--;
        return Encoding.UTF8.GetString(bytes.ToArray(), 0, length);
    }

    /// <summary>Remove uma informação e marca todas as suas páginas como tombstones.</summary>
    /// <param name="informationId">ID lógico da informação a remover.</param>
    /// <param name="cancellationToken">Token usado para cancelar a leitura das páginas.</param>
    /// <returns>Indica se a informação existia e foi removida.</returns>
    /// <exception cref="InvalidDataException">Lançada quando a cadeia da informação é inválida.</exception>
    public static async Task<bool> DeleteInformationAsync(ulong informationId, CancellationToken cancellationToken = default)
    {
        await MetadataLock.WaitAsync(cancellationToken);
        try
        {
            if (!metadata.pageTable.TryGetValue(informationId, out ulong firstPageId))
                return false;

            var visited = new HashSet<ulong>();
            ulong current = firstPageId;
            DataPageHeader first = default;
            uint index = 0;
            while (true)
            {
                if (!visited.Add(current))
                    throw new InvalidDataException("Foi encontrado um ciclo inválido nas páginas da informação.");
                byte[] page = await ReadExistingDataPageAsync(current, cancellationToken);
                DataPageHeader header = DataPageHeader.Read(page, current);
                if (index == 0)
                    first = header;
                ValidateDataPage(header, first, firstPageId, current, index);
                if (header.Key != informationId)
                    throw new InvalidDataException($"A página {current} pertence a outra chave. Execute VERIFY.");
                if (header.NextPageId == current)
                    break;
                current = header.NextPageId;
                index++;
            }

            // Uma página já removida não pode parecer um valor órfão recuperável.
            foreach (ulong pageId in visited)
                await WritePagePointerAsync(pageId, 0, cancellationToken);
            metadata.pageTable.Remove(informationId);
            metadata.pageTableSize--;
            foreach (ulong pageId in visited)
                DeletePage(pageId);
            metadataDirty = true;
            return true;
        }
        finally
        {
            MetadataLock.Release();
        }
    }

    /// <summary>Marca uma página como livre na tombstone table e atualiza o índice de intervalos.</summary>
    /// <param name="pageId">ID da página liberada.</param>
    /// <summary>Adiciona uma página liberada à tombstone table em memória.</summary>
    /// <param name="pageId">ID da página que deixou de ser usada.</param>
    private static void DeletePage(ulong pageId)
    {
        int index = metadata.tombstoneTable.BinarySearch(pageId);
        if (index < 0)
        {
            metadata.tombstoneTable.Insert(~index, pageId);
            metadata.tombstoneTableSize++;
            metadata.freePageIntervals.AddPage(pageId);
        }
    }

    /// <summary>Salva a pageTable e a tombstoneTable, atualizando o header da página 0.</summary>
    /// <param name="cancellationToken">Token usado para cancelar a gravação.</param>
    /// <exception cref="InvalidDataException">Lançada quando uma tabela não pode ser serializada.</exception>
    public static async Task SaveTablesAsync(CancellationToken cancellationToken = default)
    {
        await MetadataLock.WaitAsync(cancellationToken);
        try
        {
            Metadata persisted = await ReadMetadataHeaderAsync(cancellationToken);
            List<ulong> pageTablePages = await ReadTablePageIdsAsync(persisted.pageTablePageId, persisted.pageTableSize, PageTableEntrySize, cancellationToken);
            List<ulong> tombstonePages = await ReadTablePageIdsAsync(persisted.tombstoneTablePageId, persisted.tombstoneTableSize, TombstoneEntrySize, cancellationToken);

            int pageTablePageCount = GetRequiredTablePageCount(metadata.pageTableSize, PageTableEntrySize);
            long tombstoneEntryCount = (long)metadata.tombstoneTableSize + Math.Max(0, pageTablePages.Count - pageTablePageCount);
            int tombstoneCapacity = (PageSize - Page.HeaderSize) / TombstoneEntrySize;
            int tombstonePageCount = tombstonePages.Count;
            // Cada página liberada da própria tabela precisa caber nela como uma nova entrada.
            while (tombstonePageCount > 1 && tombstoneEntryCount + 1 <= (long)(tombstonePageCount - 1) * tombstoneCapacity)
            {
                tombstonePageCount--;
                tombstoneEntryCount++;
            }
            tombstonePageCount = Math.Max(tombstonePageCount, GetRequiredTablePageCount(tombstoneEntryCount, TombstoneEntrySize));

            while (pageTablePages.Count < pageTablePageCount)
                pageTablePages.Add(await CreateEmptyPageAsync(cancellationToken));
            while (tombstonePages.Count < tombstonePageCount)
                tombstonePages.Add(await CreateEmptyPageAsync(cancellationToken));

            for (int i = pageTablePageCount; i < pageTablePages.Count; i++)
                DeletePage(pageTablePages[i]);
            pageTablePages.RemoveRange(pageTablePageCount, pageTablePages.Count - pageTablePageCount);
            for (int i = tombstonePageCount; i < tombstonePages.Count; i++)
                DeletePage(tombstonePages[i]);
            tombstonePages.RemoveRange(tombstonePageCount, tombstonePages.Count - tombstonePageCount);

            SafeFileHandle handle = GetPageFileHandle();
            await WritePageTableAsync(handle, metadata, pageTablePages, cancellationToken);
            await WriteTombstoneTableAsync(handle, metadata, tombstonePages, cancellationToken);
            await WriteMetadataHeaderAsync(handle, metadata, cancellationToken);
            metadataDirty = false;
        }
        finally
        {
            MetadataLock.Release();
        }
    }

    /// <summary>Lê uma página do arquivo em um offset calculado pelo ID e tamanho informado.</summary>
    /// <param name="pageId">ID da página.</param>
    /// <param name="pageSize">Tamanho da página em bytes.</param>
    /// <param name="cancellationToken">Token usado para cancelar a leitura.</param>
    /// <returns>Bytes lidos, preenchidos com zero quando o arquivo termina antes da página.</returns>
    /// <exception cref="ArgumentOutOfRangeException">Lançada para tamanho ou ID que excedam os offsets suportados.</exception>
    public static async Task<byte[]> ReadPageAsync(ulong pageId, int pageSize, CancellationToken cancellationToken = default)
    {
        ArgumentOutOfRangeException.ThrowIfNegativeOrZero(pageSize);
        ulong offsetValue = checked(pageId * (ulong)pageSize);
        if (offsetValue > long.MaxValue || offsetValue > (ulong)(long.MaxValue - pageSize))
            throw new ArgumentOutOfRangeException(nameof(pageId));
        byte[] page = new byte[pageSize];
        int readBytes = 0;
        while (readBytes < page.Length)
        {
            int read = await RandomAccess.ReadAsync(GetPageFileHandle(), page.AsMemory(readBytes), (long)offsetValue + readBytes, cancellationToken);
            if (read == 0)
                break;
            readBytes += read;
        }
        return page;
    }

    /// <summary>Carrega o header e as duas tabelas persistidas no arquivo.</summary>
    /// <param name="cancellationToken">Token usado para cancelar a leitura.</param>
    /// <returns>Metadata reconstruída em memória.</returns>
    /// <exception cref="InvalidDataException">Lançada quando alguma tabela possui formato inválido.</exception>
    private static async Task<Metadata> LoadMetadataAsync(CancellationToken cancellationToken)
    {
        Metadata loaded = await ReadMetadataHeaderAsync(cancellationToken);
        loaded.pageTable = await LoadPageTableAsync(loaded.pageTablePageId, loaded.pageTableSize, cancellationToken);
        loaded.tombstoneTable = await LoadTombstoneTableAsync(loaded.tombstoneTablePageId, loaded.tombstoneTableSize, cancellationToken);
        loaded.freePageIntervals.Rebuild(loaded.tombstoneTable);
        return loaded;
    }

    private static async Task<Metadata> ReadMetadataHeaderAsync(CancellationToken cancellationToken)
    {
        byte[] header = await ReadPageAsync(0, PageSize, cancellationToken);
        return DecodeMetadataHeader(header);
    }

    private static Metadata DecodeMetadataHeader(ReadOnlySpan<byte> header)
    {
        return new Metadata
        {
            pageTablePageId = BinaryPrimitives.ReadUInt64LittleEndian(header),
            pageTableSize = BinaryPrimitives.ReadUInt32LittleEndian(header[8..]),
            tombstoneTablePageId = BinaryPrimitives.ReadUInt64LittleEndian(header[12..]),
            tombstoneTableSize = BinaryPrimitives.ReadUInt32LittleEndian(header[20..])
        };
    }

    /// <summary>Cria o arquivo inicial com o header e as páginas reservadas das tabelas.</summary>
    /// <param name="cancellationToken">Token usado para cancelar a criação.</param>
    private static async Task CreateDatabaseFileAsync(CancellationToken cancellationToken)
    {
        CreatePageFileHandle(FileMode.CreateNew);
        RandomAccess.SetLength(GetPageFileHandle(), (long)PageSize * 3);
        byte[] header = new byte[PageSize];
        BinaryPrimitives.WriteUInt64LittleEndian(header.AsSpan(0, sizeof(ulong)), 1);
        BinaryPrimitives.WriteUInt32LittleEndian(header.AsSpan(sizeof(ulong), sizeof(uint)), 0);
        BinaryPrimitives.WriteUInt64LittleEndian(header.AsSpan(sizeof(ulong) + sizeof(uint), sizeof(ulong)), 2);
        BinaryPrimitives.WriteUInt32LittleEndian(header.AsSpan(sizeof(ulong) * 2 + sizeof(uint), sizeof(uint)), 0);
        await WritePageAsync(0, header, cancellationToken);
        await WritePagePointerAsync(1, 1, cancellationToken);
        await WritePagePointerAsync(2, 2, cancellationToken);
    }

    /// <summary>Seleciona páginas livres ou anexa novas páginas sem adquirir novamente o lock de alocação.</summary>
    /// <param name="count">Quantidade de páginas necessária.</param>
    /// <param name="cancellationToken">Token usado para cancelar a operação.</param>
    /// <returns>IDs das páginas selecionadas.</returns>
    /// <exception cref="InvalidOperationException">Lançada quando não há páginas livres suficientes para a seleção.</exception>
    private static async Task<List<ulong>> AllocatePagesUnsafeAsync(int count, CancellationToken cancellationToken)
    {
        await PageAllocationLock.WaitAsync(cancellationToken);
        try
        {
            List<ulong> ids;
            if (!metadata.freePageIntervals.TryTakeContiguous(count, out ids))
            {
                ids = metadata.tombstoneTable.Count >= count
                    ? metadata.freePageIntervals.TakeAny(count)
                    : metadata.tombstoneTable.ToList();
                if (ids.Count < count)
                {
                    int missing = count - ids.Count;
                    for (int i = 0; i < missing; i++)
                        ids.Add(await AppendEmptyPageUnsafeAsync(cancellationToken));
                }
            }
            foreach (ulong id in ids)
            {
                int index = metadata.tombstoneTable.BinarySearch(id);
                if (index >= 0)
                    metadata.tombstoneTable.RemoveAt(index);
            }
            metadata.tombstoneTableSize = (uint)metadata.tombstoneTable.Count;
            metadata.freePageIntervals.Rebuild(metadata.tombstoneTable);
            return ids;
        }
        finally
        {
            PageAllocationLock.Release();
        }
    }

    /// <summary>Anexa uma página zerada sem adquirir novamente o lock de alocação.</summary>
    /// <param name="cancellationToken">Token usado para cancelar a escrita.</param>
    /// <returns>ID da página anexada.</returns>
    /// <exception cref="InvalidDataException">Lançada quando o tamanho do arquivo não é múltiplo do tamanho da página.</exception>
    private static async Task<ulong> AppendEmptyPageUnsafeAsync(CancellationToken cancellationToken)
    {
        SafeFileHandle handle = GetPageFileHandle();
        long length = RandomAccess.GetLength(handle);
        if (length % PageSize != 0)
            throw new InvalidDataException("O tamanho do arquivo não é múltiplo do tamanho da página.");
        ulong pageId = checked((ulong)(length / PageSize));
        RandomAccess.SetLength(handle, checked(length + PageSize));
        await WritePageAsync(pageId, new byte[PageSize], cancellationToken);
        return pageId;
    }

    /// <summary>Grava uma página completa no offset correspondente ao seu ID.</summary>
    /// <param name="pageId">ID da página.</param>
    /// <param name="page">Buffer completo da página.</param>
    /// <param name="cancellationToken">Token usado para cancelar a escrita.</param>
    private static async Task WritePageAsync(ulong pageId, byte[] page, CancellationToken cancellationToken)
    {
        long offset = checked((long)pageId * PageSize);
        await RandomAccess.WriteAsync(GetPageFileHandle(), page.AsMemory(), offset, cancellationToken);
    }

    /// <summary>Grava somente o ponteiro no início de uma página.</summary>
    /// <param name="pageId">Página cujo ponteiro será gravado.</param>
    /// <param name="nextPageId">ID da próxima página, da própria página ou zero para uma página liberada.</param>
    /// <param name="cancellationToken">Token usado para cancelar a escrita.</param>
    private static async Task WritePagePointerAsync(ulong pageId, ulong nextPageId, CancellationToken cancellationToken)
    {
        byte[] pointer = new byte[Page.HeaderSize];
        BinaryPrimitives.WriteUInt64LittleEndian(pointer, nextPageId);
        await RandomAccess.WriteAsync(GetPageFileHandle(), pointer.AsMemory(), checked((long)pageId * PageSize), cancellationToken);
    }

    /// <summary>Persiste o header da metadata na página zero.</summary>
    /// <param name="cancellationToken">Token usado para cancelar a escrita.</param>
    private static async Task WriteMetadataHeaderAsync(SafeFileHandle handle, Metadata tables, CancellationToken cancellationToken)
    {
        byte[] header = new byte[Metadata.HeaderSize];
        BinaryPrimitives.WriteUInt64LittleEndian(header, tables.pageTablePageId);
        BinaryPrimitives.WriteUInt32LittleEndian(header.AsSpan(8), tables.pageTableSize);
        BinaryPrimitives.WriteUInt64LittleEndian(header.AsSpan(12), tables.tombstoneTablePageId);
        BinaryPrimitives.WriteUInt32LittleEndian(header.AsSpan(20), tables.tombstoneTableSize);
        await RandomAccess.WriteAsync(handle, header.AsMemory(), 0, cancellationToken);
    }

    private static int GetRequiredTablePageCount(long entryCount, int entrySize)
    {
        int capacity = (PageSize - Page.HeaderSize) / entrySize;
        return Math.Max(1, checked((int)((entryCount + capacity - 1) / capacity)));
    }

    /// <summary>Obtém todos os IDs da cadeia física de uma tabela.</summary>
    /// <param name="firstPageId">Primeira página da tabela.</param>
    /// <param name="size">Quantidade de entradas da tabela.</param>
    /// <param name="entrySize">Tamanho de cada entrada em bytes.</param>
    /// <param name="cancellationToken">Token usado para cancelar a leitura.</param>
    /// <returns>IDs das páginas físicas da tabela.</returns>
    /// <exception cref="InvalidDataException">Lançada quando a cadeia tem ciclo ou páginas insuficientes.</exception>
    private static async Task<List<ulong>> ReadTablePageIdsAsync(ulong firstPageId, uint size, int entrySize, CancellationToken cancellationToken)
    {
        int requiredCount = GetRequiredTablePageCount(size, entrySize);
        ulong pageCount = (ulong)(RandomAccess.GetLength(GetPageFileHandle()) / PageSize);
        var ids = new List<ulong>();
        var visited = new HashSet<ulong>();
        ulong current = firstPageId;

        while (true)
        {
            if (current == 0 || current >= pageCount)
                throw new InvalidDataException($"A tabela aponta para uma página fora dos limites ({current}). Execute VERIFY.");
            if (!visited.Add(current))
                throw new InvalidDataException("A cadeia de páginas da tabela contém um ciclo inválido.");
            ids.Add(current);
            byte[] page = await ReadPageAsync(current, PageSize, cancellationToken);
            ulong next = BinaryPrimitives.ReadUInt64LittleEndian(page.AsSpan(0, Page.HeaderSize));
            if (next == current)
                break;
            current = next;
        }

        if (ids.Count < requiredCount)
            throw new InvalidDataException("A tabela termina antes de armazenar todos os elementos.");
        return ids;
    }

    /// <summary>Carrega pares de IDs da pageTable a partir das páginas persistidas.</summary>
    /// <param name="firstPageId">Primeira página da pageTable.</param>
    /// <param name="size">Quantidade de pares esperados.</param>
    /// <param name="cancellationToken">Token usado para cancelar a leitura.</param>
    /// <returns>Dicionário reconstruído.</returns>
    private static async Task<Dictionary<ulong, ulong>> LoadPageTableAsync(ulong firstPageId, uint size, CancellationToken cancellationToken)
    {
        var result = new Dictionary<ulong, ulong>();
        List<ulong> pages = await ReadTablePageIdsAsync(firstPageId, size, PageTableEntrySize, cancellationToken);
        int remaining = checked((int)size);
        foreach (ulong pageId in pages)
        {
            byte[] page = await ReadPageAsync(pageId, PageSize, cancellationToken);
            int count = Math.Min(remaining, (PageSize - Page.HeaderSize) / PageTableEntrySize);
            for (int i = 0; i < count; i++)
            {
                int offset = Page.HeaderSize + i * PageTableEntrySize;
                result.Add(BinaryPrimitives.ReadUInt64LittleEndian(page.AsSpan(offset, sizeof(ulong))), BinaryPrimitives.ReadUInt64LittleEndian(page.AsSpan(offset + sizeof(ulong), sizeof(ulong))));
            }
            remaining -= count;
        }
        return result;
    }

    /// <summary>Carrega e valida os IDs ordenados da tombstone table.</summary>
    /// <param name="firstPageId">Primeira página da tombstone table.</param>
    /// <param name="size">Quantidade de IDs esperados.</param>
    /// <param name="cancellationToken">Token usado para cancelar a leitura.</param>
    /// <returns>Lista ordenada de IDs de páginas livres.</returns>
    /// <exception cref="InvalidDataException">Lançada quando a tabela não está ordenada.</exception>
    private static async Task<List<ulong>> LoadTombstoneTableAsync(ulong firstPageId, uint size, CancellationToken cancellationToken)
    {
        var result = new List<ulong>(checked((int)size));
        List<ulong> pages = await ReadTablePageIdsAsync(firstPageId, size, TombstoneEntrySize, cancellationToken);
        int remaining = checked((int)size);
        foreach (ulong pageId in pages)
        {
            byte[] page = await ReadPageAsync(pageId, PageSize, cancellationToken);
            int count = Math.Min(remaining, (PageSize - Page.HeaderSize) / TombstoneEntrySize);
            for (int i = 0; i < count; i++)
                result.Add(BinaryPrimitives.ReadUInt64LittleEndian(page.AsSpan(Page.HeaderSize + i * TombstoneEntrySize, sizeof(ulong))));
            remaining -= count;
        }
        if (!result.SequenceEqual(result.OrderBy(id => id)))
            throw new InvalidDataException("A tombstoneTable não está ordenada.");
        return result;
    }

    /// <summary>Serializa a pageTable nas páginas físicas fornecidas.</summary>
    /// <param name="pages">Páginas que armazenarão a tabela.</param>
    /// <param name="cancellationToken">Token usado para cancelar a escrita.</param>
    private static async Task WritePageTableAsync(SafeFileHandle handle, Metadata tables, List<ulong> pages, CancellationToken cancellationToken)
    {
        int capacity = (PageSize - Page.HeaderSize) / PageTableEntrySize;
        using var pairs = tables.pageTable.GetEnumerator();
        for (int pageIndex = 0; pageIndex < pages.Count; pageIndex++)
        {
            byte[] page = new byte[PageSize];
            ulong next = pageIndex + 1 < pages.Count ? pages[pageIndex + 1] : pages[pageIndex];
            BinaryPrimitives.WriteUInt64LittleEndian(page.AsSpan(0, Page.HeaderSize), next);
            int first = pageIndex * capacity;
            int count = Math.Min(capacity, tables.pageTable.Count - first);
            for (int i = 0; i < count; i++)
            {
                pairs.MoveNext();
                var pair = pairs.Current;
                int offset = Page.HeaderSize + i * PageTableEntrySize;
                BinaryPrimitives.WriteUInt64LittleEndian(page.AsSpan(offset, sizeof(ulong)), pair.Key);
                BinaryPrimitives.WriteUInt64LittleEndian(page.AsSpan(offset + sizeof(ulong), sizeof(ulong)), pair.Value);
            }
            await RandomAccess.WriteAsync(handle, page, checked((long)pages[pageIndex] * PageSize), cancellationToken);
        }
    }

    /// <summary>Serializa a tombstone table ordenada nas páginas físicas fornecidas.</summary>
    /// <param name="pages">Páginas que armazenarão a tabela.</param>
    /// <param name="cancellationToken">Token usado para cancelar a escrita.</param>
    private static async Task WriteTombstoneTableAsync(SafeFileHandle handle, Metadata tables, List<ulong> pages, CancellationToken cancellationToken)
    {
        int capacity = (PageSize - Page.HeaderSize) / TombstoneEntrySize;
        for (int pageIndex = 0; pageIndex < pages.Count; pageIndex++)
        {
            byte[] page = new byte[PageSize];
            ulong next = pageIndex + 1 < pages.Count ? pages[pageIndex + 1] : pages[pageIndex];
            BinaryPrimitives.WriteUInt64LittleEndian(page.AsSpan(0, Page.HeaderSize), next);
            int first = pageIndex * capacity;
            int count = Math.Min(capacity, tables.tombstoneTable.Count - first);
            for (int i = 0; i < count; i++)
                BinaryPrimitives.WriteUInt64LittleEndian(page.AsSpan(Page.HeaderSize + i * TombstoneEntrySize, sizeof(ulong)), tables.tombstoneTable[first + i]);
            await RandomAccess.WriteAsync(handle, page, checked((long)pages[pageIndex] * PageSize), cancellationToken);
        }
    }

    /// <summary>Obtém o handle compartilhado do arquivo de database.</summary>
    /// <returns>Handle aberto para leitura e escrita assíncronas.</returns>
    private static SafeFileHandle GetPageFileHandle()
    {
        if (pageFileHandle is not null)
            return pageFileHandle;
        CreatePageFileHandle(FileMode.OpenOrCreate);
        return pageFileHandle!;
    }

    /// <summary>Cria ou abre o handle compartilhado usando o modo informado.</summary>
    /// <param name="mode">Modo de abertura do arquivo.</param>
    private static void CreatePageFileHandle(FileMode mode)
    {
        lock (PageFileHandleLock)
        {
            pageFileHandle?.Dispose();
            pageFileHandle = File.OpenHandle(DatabaseFileName, mode, FileAccess.ReadWrite, FileShare.ReadWrite, FileOptions.Asynchronous);
        }
    }

}
