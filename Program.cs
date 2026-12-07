using System.Text.Json;

namespace AdaptiveStorageEngine;

public class Program
{

    public static async Task<int> Main(string[] args)
    {
        if (args.Length == 0)
        {
            Console.Error.WriteLine("Informe o caminho do arquivo JSONL como primeiro argumento.");
            return 1;
        }

        string responseFilePath = "responses.jsonl";
        long valueCacheBytes = InformationStore.DefaultCacheBytes;
        int pageCachePages = PageStore.DefaultCachePages;
        bool streamPuts = false;
        for (int index = 1; index < args.Length; index++)
        {
            string argument = args[index];
            if (argument == "--stream-put")
            {
                streamPuts = true;
                continue;
            }
            if (argument is not ("-o" or "--value-cache-bytes" or "--page-cache-pages"))
            {
                Console.Error.WriteLine($"Argumento desconhecido: {argument}.");
                return 1;
            }

            if (index + 1 >= args.Length || string.IsNullOrWhiteSpace(args[++index]))
            {
                Console.Error.WriteLine(argument == "-o"
                    ? "Informe o caminho do arquivo de resposta após a flag -o."
                    : $"Informe um inteiro não negativo após {argument}.");
                return 1;
            }

            string value = args[index];
            if (argument == "-o")
            {
                responseFilePath = value;
                continue;
            }

            if (!long.TryParse(value, out long limit) || limit < 0 ||
                (argument == "--page-cache-pages" && limit > int.MaxValue))
            {
                Console.Error.WriteLine($"Limite inválido em {argument}. Informe um inteiro não negativo dentro do intervalo aceito.");
                return 1;
            }
            if (argument == "--value-cache-bytes")
                valueCacheBytes = limit;
            else
                pageCachePages = (int)limit;
        }

        string inputFilePath = args[0];
        bool engineInitialized = false;
        int exitCode = 0;
        try
        {
            Engine.ConfigureCaches(valueCacheBytes, pageCachePages);
            using FileStream stream = OpenInput(inputFilePath);
            using var input = streamPuts ? null : new WorkloadLineReader(stream);
            var streaming = streamPuts ? new StreamingWorkloadReader(stream.SafeFileHandle) : null;
            PrepareOutput(inputFilePath, responseFilePath);
            Request? request = ReadRequest();

            if (request is not VerifyRequest || !File.Exists(Engine.DatabaseFileName))
                await Engine.Initialize();
            engineInitialized = true;

            while (request is not null)
            {
                Engine.AddRequest(request);
                request = ReadRequest();
            }

            Engine.ProcessQueue();

            Request? ReadRequest()
            {
                try
                {
                    if (streaming is not null)
                        return streaming.ReadRequest();

                    while (true)
                    {
                        WorkloadLine? line = input!.ReadLine();
                        if (!line.HasValue)
                            return null;
                        if (IsBlank(line.Value))
                            continue;
                        return ParseRequest(line.Value);
                    }
                }
                catch (IOException exception)
                {
                    throw new WorkloadFileException($"Não foi possível ler o arquivo de entrada '{inputFilePath}'. {exception.Message}", exception);
                }
            }
        }
        catch (WorkloadFileException exception)
        {
            Console.Error.WriteLine(exception.Message);
            exitCode = 1;
        }
        catch (Exception exception)
        {
            string action = engineInitialized ? "processar o workload na engine" : "inicializar a engine";
            Console.Error.WriteLine($"Não foi possível {action} '{Engine.DatabaseFileName}'. {exception.Message}");
            exitCode = 1;
        }
        finally
        {
            if (engineInitialized)
            {
                try
                {
                    await Engine.ShutdownAsync();
                }
                catch (Exception exception)
                {
                    Console.Error.WriteLine($"Não foi possível salvar e encerrar a engine '{Engine.DatabaseFileName}'. {exception.Message}");
                    exitCode = 1;
                }
            }
        }
        return exitCode;
    }

    private static FileStream OpenInput(string path)
    {
        try
        {
            return File.Open(path, FileMode.Open, FileAccess.Read, FileShare.Read);
        }
        catch (Exception exception) when (exception is IOException or UnauthorizedAccessException or ArgumentException or NotSupportedException)
        {
            throw new WorkloadFileException($"Não foi possível abrir o arquivo de entrada '{path}'.", exception);
        }
    }

    private static bool IsBlank(WorkloadLine line)
    {
        if (line.Text is not null)
            return string.IsNullOrWhiteSpace(line.Text);
        foreach (byte b in line.Utf8.Span)
        {
            if (b is not ((byte)' ' or (byte)'\t'))
                return false;
        }
        return true;
    }

    private static void PrepareOutput(string inputFilePath, string responseFilePath)
    {
        try
        {
            string outputPath = Path.GetFullPath(responseFilePath);
            StringComparison comparison = OperatingSystem.IsWindows() ? StringComparison.OrdinalIgnoreCase : StringComparison.Ordinal;
            if (string.Equals(outputPath, Path.GetFullPath(inputFilePath), comparison) ||
                string.Equals(outputPath, Path.GetFullPath(Engine.DatabaseFileName), comparison) ||
                Engine.IsDatabaseBackupPath(outputPath, comparison))
            {
                throw new IOException("O arquivo de saída deve ser diferente do arquivo de entrada, do banco e do backup.");
            }

            string? parentDir = Path.GetDirectoryName(outputPath);
            if (!string.IsNullOrEmpty(parentDir))
                Directory.CreateDirectory(parentDir);

            using FileStream output = File.Open(outputPath, FileMode.Create, FileAccess.Write, FileShare.Read);
            Engine.SetResponseFilePath(outputPath);
        }
        catch (Exception exception) when (exception is IOException or UnauthorizedAccessException or ArgumentException or NotSupportedException)
        {
            throw new WorkloadFileException($"Não foi possível abrir o arquivo de saída '{responseFilePath}'.", exception);
        }
    }

    private static Request ParseRequest(WorkloadLine line)
    {
        ulong id = 0;

        try
        {
            using JsonDocument document = line.Parse();
            JsonElement root = document.RootElement;

            if (root.ValueKind != JsonValueKind.Object)
                throw new JsonException("O request deve ser um objeto JSON.");

            id = root.GetProperty("id").GetUInt64();
            string operationName = root.GetProperty("op").GetString() ?? throw new JsonException("A operação não pode ser nula.");

            if (!Enum.TryParse(operationName, ignoreCase: true, out OperationType operation))
                throw new JsonException($"Operação desconhecida: {operationName}.");

            return operation switch
            {
                OperationType.put => new PutRequest(
                    id,
                    operation,
                    root.GetProperty("key").GetUInt64(),
                    root.GetProperty("value").GetString() ?? throw new JsonException("O valor do request put não pode ser nulo.")),
                OperationType.get => new GetRequest(
                    id,
                    operation,
                    root.GetProperty("key").GetUInt64()),
                OperationType.delete => new RemoveRequest(
                    id,
                    operation,
                    root.GetProperty("key").GetUInt64()),
                OperationType.verify => new VerifyRequest(id, operation),
                _ => throw new JsonException($"Operação desconhecida: {operationName}.")
            };
        }
        catch (Exception exception) when (exception is JsonException or KeyNotFoundException or InvalidOperationException or FormatException or OverflowException)
        {
            return new ErroredRequest(id, OperationType.error, exception.Message, line.GetRawText());
        }
    }   

}

internal sealed class WorkloadFileException(string message, Exception innerException)
    : IOException($"{message} {innerException.Message}", innerException)
{
}
