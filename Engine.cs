using System.Buffers;
using System.Text;
using System.Text.Json;
using System.Text.Json.Serialization;

namespace AdaptiveStorageEngine;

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
