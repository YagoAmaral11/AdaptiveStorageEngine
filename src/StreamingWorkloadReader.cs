using System.Text;
using System.Text.Json;
using Microsoft.Win32.SafeHandles;

namespace AdaptiveStorageEngine;

internal sealed record StreamedPutRequest(ulong id, ulong key, long ValueOffset, long ValueLength, JsonlStringReader ValueReader)
    : Request(id, OperationType.put);

internal sealed class StreamingWorkloadReader
{
    private const int MaxDepth = 64;
    private readonly Utf8JsonlCursor input;
    private readonly Utf8JsonlCursor valueInput;
    private readonly JsonlStringReader strings;
    private readonly JsonlStringReader valueReader;

    public StreamingWorkloadReader(SafeFileHandle file)
    {
        input = new Utf8JsonlCursor(file);
        valueInput = new Utf8JsonlCursor(file);
        strings = new JsonlStringReader(input);
        valueReader = new JsonlStringReader(valueInput);
        ReadOnlySpan<byte> prefix = input.Available;
        if (prefix.StartsWith("\uFEFF"u8))
            input.Advance(3);
        else if (prefix.StartsWith(new byte[] { 0xFF, 0xFE }) ||
                 prefix.StartsWith(new byte[] { 0xFE, 0xFF }) ||
                 prefix.StartsWith(new byte[] { 0, 0, 0xFE, 0xFF }))
            throw new InvalidDataException("A flag --stream-put requer um arquivo JSONL em UTF-8.");
    }

    public Request? ReadRequest()
    {
        while (true)
        {
            input.SkipWhitespace();
            int next = input.Peek();
            if (next < 0)
                return null;
            if (Utf8JsonlCursor.IsLineEnd(next))
            {
                input.FinishLine();
                continue;
            }

            long start = input.Position;
            ulong? id = null;
            try
            {
                Request request = Parse(ref id);
                input.FinishLine();
                return request;
            }
            catch (JsonException exception)
            {
                long end = input.FinishLine();
                return new ErroredRequest(id ?? 0, OperationType.error, exception.Message, ReadPreview(start, end));
            }
        }
    }

    private Request Parse(ref ulong? id)
    {
        input.SkipWhitespace();
        input.Expect('{');
        input.SkipWhitespace();

        Span<byte> name = stackalloc byte[5];
        Span<byte> operation = stackalloc byte[128];
        long operationLength = -1;
        ulong? key = null;
        long valueOffset = 0;
        long valueLength = -1;
        if (!input.Consume('}'))
        {
            do
            {
                long nameLength = ReadProperty(name);
                ReadOnlySpan<byte> property = name[..(nameLength <= name.Length ? (int)nameLength : 0)];
                if (property.SequenceEqual("id"u8))
                    id = ReadOptionalUInt64();
                else if (property.SequenceEqual("key"u8))
                    key = ReadOptionalUInt64();
                else if (property.SequenceEqual("op"u8))
                    operationLength = ReadOptionalString(operation);
                else if (property.SequenceEqual("value"u8))
                {
                    valueOffset = input.Position + 1; // Primeiro byte depois das aspas.
                    valueLength = ReadOptionalString(Span<byte>.Empty);
                }
                else
                    SkipValue(depth: 1);
                input.SkipWhitespace();
            }
            while (input.Consume(','));
            input.Expect('}');
        }
        input.SkipWhitespace();
        if (!Utf8JsonlCursor.IsLineEnd(input.Peek()))
            throw new JsonException("Conteúdo inesperado depois do objeto JSON.");
        if (id is null)
            throw new JsonException("O campo 'id' deve ser um inteiro sem sinal de 64 bits.");
        if (operationLength < 0 || operationLength > operation.Length)
            throw new JsonException("O campo 'op' deve conter o nome de uma operação.");
        string op = Encoding.UTF8.GetString(operation[..(int)operationLength]);
        if (!Enum.TryParse(op, ignoreCase: true, out OperationType type))
            throw new JsonException($"Operação desconhecida: {op}.");
        if ((type is OperationType.put or OperationType.get or OperationType.delete) && key is null)
            throw new JsonException("O campo 'key' deve ser um inteiro sem sinal de 64 bits.");

        return type switch
        {
            OperationType.put when valueLength >= 0 => new StreamedPutRequest(id.Value, key!.Value, valueOffset, valueLength, valueReader),
            OperationType.put => throw new JsonException("O campo 'value' do PUT deve ser uma string JSON."),
            OperationType.get => new GetRequest(id.Value, type, key!.Value),
            OperationType.delete => new RemoveRequest(id.Value, type, key!.Value),
            OperationType.verify => new VerifyRequest(id.Value, type),
            _ => throw new JsonException($"Operação desconhecida: {op}.")
        };
    }

    private long ReadProperty(Span<byte> name)
    {
        input.SkipWhitespace();
        long length = strings.ReadLength(name);
        input.SkipWhitespace();
        input.Expect(':');
        input.SkipWhitespace();
        return length;
    }

    private ulong? ReadOptionalUInt64()
    {
        if (input.Peek() is '-' or (>= '0' and <= '9'))
            return ReadNumber();
        SkipValue(depth: 1);
        return null;
    }

    private long ReadOptionalString(Span<byte> prefix)
    {
        if (input.Peek() == '"')
            return strings.ReadLength(prefix);
        SkipValue(depth: 1);
        return -1;
    }

    private void SkipValue(int depth)
    {
        input.SkipWhitespace();
        switch (input.Peek())
        {
            case '"':
                strings.ReadLength(Span<byte>.Empty);
                break;
            case '{':
                SkipContainer(depth, '{', '}');
                break;
            case '[':
                SkipContainer(depth, '[', ']');
                break;
            case 't':
                ReadLiteral("true"u8);
                break;
            case 'f':
                ReadLiteral("false"u8);
                break;
            case 'n':
                ReadLiteral("null"u8);
                break;
            default:
                ReadNumber();
                break;
        }
    }

    private void SkipContainer(int depth, int start, int end)
    {
        if (depth >= MaxDepth)
            throw new JsonException("Profundidade máxima do JSON excedida.");
        input.Expect(start);
        input.SkipWhitespace();
        if (input.Consume(end))
            return;

        do
        {
            if (start == '{')
                ReadProperty(Span<byte>.Empty);
            SkipValue(depth + 1);
            input.SkipWhitespace();
        }
        while (input.Consume(','));
        input.Expect(end);
    }

    private void ReadLiteral(ReadOnlySpan<byte> literal)
    {
        foreach (byte next in literal)
        {
            if (!input.Consume(next))
                throw new JsonException("Literal inválido no JSON.");
        }
    }

    private ulong? ReadNumber()
    {
        bool negative = input.Consume('-');
        ulong? value = input.Consume('0') ? 0UL : ReadDigits(0);
        bool integral = !negative;
        if (input.Consume('.'))
        {
            ReadDigits(null);
            integral = false;
        }
        if (input.Consume('e') || input.Consume('E'))
        {
            if (!input.Consume('+'))
                input.Consume('-');
            ReadDigits(null);
            integral = false;
        }
        return integral ? value : null;
    }

    private ulong? ReadDigits(ulong? value)
    {
        int digit = input.Peek() - '0';
        if ((uint)digit > 9)
            throw new JsonException("Número ou valor inválido no JSON.");
        do
        {
            if (value.HasValue)
                value = value.Value <= (ulong.MaxValue - (uint)digit) / 10 ? value.Value * 10 + (uint)digit : null;
            input.Advance(1);
            digit = input.Peek() - '0';
        }
        while ((uint)digit <= 9);
        return value;
    }

    private string ReadPreview(long start, long end)
    {
        int length = (int)Math.Min(end - start, InformationStore.PayloadSize);
        Span<byte> preview = stackalloc byte[length];
        valueInput.Seek(start);
        int copied = 0;
        while (copied < length)
        {
            ReadOnlySpan<byte> bytes = valueInput.Available;
            if (bytes.IsEmpty)
                break;
            int count = Math.Min(bytes.Length, length - copied);
            bytes[..count].CopyTo(preview[copied..]);
            valueInput.Advance(count);
            copied += count;
        }
        string raw = Encoding.UTF8.GetString(preview[..copied]);
        return copied < end - start ? raw + "… [linha truncada]" : raw;
    }
}
