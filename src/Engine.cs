using System.Buffers;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace AdaptiveStorageEngine;

/*
 *  POSSÍVEIS MELHORIAS: 
 *  1. Transformar a tabela das páginas em uma árvore digital binária, com cache LFU de 1MiB em memória.
 *      Para isso, essa árvore seria armazenada entre várias páginas no próprio arquivo database.data. Cada nó teria um tamanho fixo, e armazenaria
 *      os: dois ponteiros para os nós seguintes dado o próximo bit da chave (1 bit para '0' ou '1' e 32 ou 64 bits para o índice do próximo nó) e 64 bits para o ponteiro
 *      da primeira página do valor buscado. O último ponteiro é preenchido somente nos nós folhas da árvore, quando aquela chave está salva na engine. Caso contrário, é apenas
 *      padding. Cada nó é identificado por um número de uint de 64 bits, que representa a posição do nó na sequência. Os nós estão sempre armazenadas em ordem de seu identificador.
 *      As páginas da tabela de páginas tem um ponteiro para a próxima página da tabela em seu cabeçalho, para quando a tabela cresce além de uma única página, além da quantia de nós
 *      atualmente na tabela (preenchido só na primeira página, nas outras é um padding existe)
 *      Os nós nunca são removidos da tabela de páginas, apenas os ponteiros para as páginas nos nó folha, quando um registro é removido da engine. 
 *      Então, ao buscar uma informação na engine, bastaria olhar primeiro a cache da tabela de páginas em memória, e em caso de miss, 
 *      a árvore digital é consultada no armazenamento secundário, primeiro olhando a raiz e caminhando na árvore, utilizando o índice dos próximos nós para calcular em qual página
 *      e em qual offset o próximo nó deve ser buscado. É possível realizar isso dado a estrutura das páginas da tabela ser conhecida, tanto o tamanho dela quanto os nós serem ordenadados,
 *      assim como o tamanho individual de cada nó. Com isso, ao escrever um novo registro, se adiciona ele à cache (se houver espaço) e, se não houver um caminho ainda de nós na árvore,
 *      cria ele, apontando para uma nova página ou uma página da tabela de tombstones. Ao remover um antigo registro, atualiza-se a cache (se ele estiver na cache), e remove-se o 
 *      ponteiro para a página da informação no nó folha do caminho do identificador 
 *      
 *  2. Fazer divisão de uma página para vários registros, diminuindo a fragmentação interna. 
 *      Para isso, fazer com que páginas não ocupadas totalmente tenham uma pequena tabela própria de divisão de dados,
 *      mantendo quais chaves estão nessa página, quais são os offsets para cada uma dessas chaves 
 * 
 *  3. Salvar na página 0, a página de metadados da engine, a lista (stack) das últimas operações que estão sendo realizadas na engine. Em caso de encerramento abrupto, a engine 
 *      consegue visualizar as últimas operações que fez e revertê-las para evitar corrupção dos dados da database. Essas operações são salvas em um union, que guarda o tipo de
 *      operação e os dados relacionados a operação que a engine estava realizando. A lista das operações é como uma stack, e elas são guardadas em sequência. É guardado também um
 *      inteiro de 32 bits no início dos blocos das operações indicando a quantia de operações. Quando uma operação é finalizada, o bloco daquela operação é zerado e 
 *      a quantia de operações é diminuída. É possível guardar também no cabeçalho qual era a linha de execução e qual o workload que estava sendo executado para aquelas
 *      operações.
 * 
 */

public static class Engine
{
    public const string DatabaseFileName = "database.dat";
    public static int QueueCapacity => 10;
    private static readonly Queue<Request> requests = [];
    private static string responseFilePath = "responses.jsonl";
    private static PageStore pages = new(DatabaseFileName, PageStore.DefaultCachePages);
    private static InformationStore information = new(pages, InformationStore.DefaultCacheBytes);
    private static readonly byte[] NewLine = Encoding.UTF8.GetBytes(Environment.NewLine);

    private static readonly JsonSerializerOptions responseOptions = new()
    {
        DefaultIgnoreCondition = JsonIgnoreCondition.WhenWritingNull,
        Converters = { new JsonStringEnumConverter() }
    };

    public static void ConfigureCaches(long valueCacheBytes, int pageCachePages)
    {
        ArgumentOutOfRangeException.ThrowIfNegative(valueCacheBytes);
        ArgumentOutOfRangeException.ThrowIfNegative(pageCachePages);
        if (information.IsAvailable || requests.Count > 0)
            throw new InvalidOperationException("Configure os caches antes de inicializar a engine.");
        pages.Dispose();
        pages = new PageStore(DatabaseFileName, pageCachePages);
        information = new InformationStore(pages, valueCacheBytes);
    }

    public static Task Initialize(CancellationToken cancellationToken = default)
        => information.InitializeAsync(cancellationToken);

    public static async Task ShutdownAsync(CancellationToken cancellationToken = default)
    {
        try { await information.ShutdownAsync(cancellationToken); }
        finally { requests.Clear(); }
    }

    internal static bool IsDatabaseBackupPath(string path, StringComparison comparison) => pages.IsBackupPath(path, comparison);

    public static void SetResponseFilePath(string path)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(path);
        responseFilePath = path;
    }

    public static void AddRequest(Request request)
    {
        ArgumentNullException.ThrowIfNull(request);
        // Execute PUT antes de ler a próxima requisição. O leitor em fluxo
        // reutiliza o buffer do valor e o leitor convencional retém uma string.
        if (request is PutRequest or StreamedPutRequest or ErroredRequest)
        {
            ProcessQueue();
            ProcessRequest(request);
            return;
        }

        requests.Enqueue(request);
        if (requests.Count >= QueueCapacity)
            ProcessQueue();
    }

    public static void ProcessQueue()
    {
        while (requests.TryDequeue(out Request? request))
            ProcessRequest(request);
    }

    private static void ProcessRequest(Request request)
    {
        try
        {
            if (request is GetRequest get && information.IsAvailable)
            {
                AppendGetResponse(get);
                return;
            }

            object response = request switch
            {
                VerifyRequest verify => information.VerifyAsync(verify.id).GetAwaiter().GetResult(),
                StreamedPutRequest put => ProcessStreamedPutRequest(put),
                PutRequest or GetRequest or RemoveRequest when !information.IsAvailable =>
                    new ErorResponse(request.id, ResponseType.error, "Os metadados do banco estão indisponíveis. Execute VERIFY.", JsonSerializer.Serialize(request)),
                PutRequest put => ProcessPutRequest(put),
                RemoveRequest remove => ProcessRemoveRequest(remove),
                ErroredRequest error => new ErorResponse(error.id, ResponseType.error, error.error, error.rawJson),
                _ => new ErorResponse(request.id, ResponseType.error, $"Operação não suportada: {request.op}.", JsonSerializer.Serialize(request))
            };
            AppendResponse(response);
        }
        catch (Exception exception) when (exception is not WorkloadFileException)
        {
            AppendResponse(new ErorResponse(request.id, ResponseType.error, exception.Message, ""));
        }
    }

    private static SimpleResponse ProcessPutRequest(PutRequest request)
    {
        information.WriteInformationAsync(request.key, request.value, overwrite: true, default).GetAwaiter().GetResult();
        return new SimpleResponse(request.id, ResponseType.ok);
    }

    private static object ProcessStreamedPutRequest(StreamedPutRequest request)
    {
        if (!information.IsAvailable)
            return new ErorResponse(request.id, ResponseType.error, "Os metadados do banco estão indisponíveis. Execute VERIFY.",
                JsonSerializer.Serialize(new { request.id, request.op, request.key }));

        request.ValueReader.StartAt(request.ValueOffset);
        information.WriteInformationAsync(request.key, request.ValueLength, request.ValueReader.CopyTo, default).GetAwaiter().GetResult();
        return new SimpleResponse(request.id, ResponseType.ok);
    }

    private static SimpleResponse ProcessRemoveRequest(RemoveRequest request)
    {
        information.DeleteInformationAsync(request.key, default).GetAwaiter().GetResult();
        return new SimpleResponse(request.id, ResponseType.ok);
    }

    private static void AppendResponse(object response)
    {
        try
        {
            using var output = File.Open(responseFilePath, FileMode.Append, FileAccess.Write, FileShare.Read);
            JsonSerializer.Serialize(output, response, responseOptions);
            output.Write(NewLine);
        }
        catch (Exception exception) when (IsOutputError(exception))
        {
            throw OutputError(exception);
        }
    }

    private static void AppendGetResponse(GetRequest request)
    {
        using FileStream output = OpenOutput();
        long originalLength = output.Position;
        var buffer = new ArrayBufferWriter<byte>(PageStore.PageSize);
        using var json = new Utf8JsonWriter(buffer);
        bool startedValue = false;

        void StartValue()
        {
            if (startedValue)
                return;
            json.WriteString("status", "ok");
            json.WritePropertyName("value");
            startedValue = true;
        }

        void FlushSegment()
        {
            json.Flush();
            try { output.Write(buffer.WrittenSpan); }
            catch (Exception exception) when (IsOutputError(exception)) { throw OutputError(exception); }
            buffer.ResetWrittenCount();
        }

        void WriteValueChunk(ReadOnlySpan<char> text)
        {
            StartValue();
            while (!text.IsEmpty)
            {
                int count = Math.Min(text.Length, PageStore.PageSize);
                if (count < text.Length && char.IsHighSurrogate(text[count - 1]))
                    count--;
                json.WriteStringValueSegment(text[..count], isFinalSegment: false);
                FlushSegment();
                text = text[count..];
            }
        }

        try
        {
            json.WriteStartObject();
            json.WriteNumber("id", request.id);
            if (information.ReadValueAsync(request.key, WriteValueChunk, default).GetAwaiter().GetResult())
            {
                StartValue();
                json.WriteStringValueSegment(ReadOnlySpan<char>.Empty, isFinalSegment: true);
            }
            else
                json.WriteString("status", "not_found");
            json.WriteEndObject();
            FlushSegment();
            try
            {
                output.Write(NewLine);
                output.Flush();
            }
            catch (Exception exception) when (IsOutputError(exception)) { throw OutputError(exception); }
        }
        catch
        {
            // Uma cadeia corrompida pode falhar depois de já ter emitido alguns blocos.
            try { output.SetLength(originalLength); }
            catch (Exception exception) when (IsOutputError(exception)) { }
            throw;
        }
    }

    private static FileStream OpenOutput()
    {
        try { return File.Open(responseFilePath, FileMode.Append, FileAccess.Write, FileShare.Read); }
        catch (Exception exception) when (IsOutputError(exception)) { throw OutputError(exception); }
    }

    private static bool IsOutputError(Exception exception)
        => exception is IOException or UnauthorizedAccessException or ArgumentException or NotSupportedException;

    private static WorkloadFileException OutputError(Exception exception)
        => new($"Não foi possível gravar a resposta no arquivo de saída '{responseFilePath}'.", exception);

    public static Task<ulong> CreateEmptyPageAsync(CancellationToken cancellationToken = default)
        => pages.CreateEmptyPageAsync(cancellationToken);

    public static Task<ulong> CreateInformationAsync(ulong informationId, string information, CancellationToken cancellationToken = default)
        => Engine.information.WriteInformationAsync(informationId, information, overwrite: false, cancellationToken);

    public static ulong GetInformationFirstPageId(ulong informationId) => information.GetInformationFirstPageId(informationId);

    public static Task<string> ReadInformationAsync(ulong firstPageId, CancellationToken cancellationToken = default)
        => information.ReadInformationAsync(firstPageId, cancellationToken);

    public static Task<bool> DeleteInformationAsync(ulong informationId, CancellationToken cancellationToken = default)
        => information.DeleteInformationAsync(informationId, cancellationToken);

    public static Task SaveTablesAsync(CancellationToken cancellationToken = default)
        => information.SaveTablesAsync(cancellationToken);

    public static Task<byte[]> ReadPageAsync(ulong pageId, int pageSize, CancellationToken cancellationToken = default)
        => pages.ReadRawPageAsync(pageId, pageSize, cancellationToken);
}
