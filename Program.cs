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
        for (int index = 1; index < args.Length; index++)
        {
            if (args[index] != "-o")
            {
                Console.Error.WriteLine($"Argumento desconhecido: {args[index]}.");
                return 1;
            }

            if (index + 1 >= args.Length || string.IsNullOrWhiteSpace(args[++index]))
            {
                Console.Error.WriteLine("Informe o caminho do arquivo de resposta após a flag -o.");
                return 1;
            }

            responseFilePath = args[index];
        }

        string inputFilePath = args[0];
        bool engineInitialized = false;
        int exitCode = 0;
        try
        {
            using StreamReader input = OpenInput(inputFilePath);
            string? line = ReadInputLine(input, inputFilePath);
            if (line is not null)
                PrepareOutput(inputFilePath, responseFilePath);

            Request? firstRequest = line is null ? null : ParseRequest(line);
            if (firstRequest is not VerifyRequest)
                await Engine.Initialize();
            engineInitialized = true;

            while (firstRequest is not null)
            {
                Engine.AddRequest(firstRequest);
                line = ReadInputLine(input, inputFilePath);
                firstRequest = line is null ? null : ParseRequest(line);
            }

            Engine.ProcessQueue();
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

    private static StreamReader OpenInput(string path)
    {
        try
        {
            return File.OpenText(path);
        }
        catch (Exception exception) when (exception is IOException or UnauthorizedAccessException or ArgumentException or NotSupportedException)
        {
            throw new WorkloadFileException($"Não foi possível abrir o arquivo de entrada '{path}'.", exception);
        }
    }

    private static string? ReadInputLine(StreamReader input, string path)
    {
        try
        {
            return input.ReadLine();
        }
        catch (IOException exception)
        {
            throw new WorkloadFileException($"Não foi possível ler o arquivo de entrada '{path}'.", exception);
        }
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

            using FileStream output = File.Open(outputPath, FileMode.Append, FileAccess.Write, FileShare.Read);
            Engine.SetResponseFilePath(outputPath);
        }
        catch (Exception exception) when (exception is IOException or UnauthorizedAccessException or ArgumentException or NotSupportedException)
        {
            throw new WorkloadFileException($"Não foi possível abrir o arquivo de saída '{responseFilePath}'.", exception);
        }
    }

    private static Request ParseRequest(string line)
    {
        ulong id = 0;

        try
        {
            using JsonDocument document = JsonDocument.Parse(line);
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
                OperationType.scan => new ScanRequest(
                    id,
                    operation,
                    root.GetProperty("start").GetUInt64(),
                    root.GetProperty("end").GetUInt64()),
                OperationType.verify => new VerifyRequest(id, operation),
                _ => throw new JsonException($"Operação desconhecida: {operationName}.")
            };
        }
        catch (Exception exception) when (exception is JsonException or KeyNotFoundException or InvalidOperationException or FormatException or OverflowException)
        {
            return new ErroredRequest(id, OperationType.error, exception.Message, line);
        }
    }   

}

internal sealed class WorkloadFileException(string message, Exception innerException)
    : IOException($"{message} {innerException.Message}", innerException)
{
}
