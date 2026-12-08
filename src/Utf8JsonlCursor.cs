using System.Buffers;
using System.Text;
using System.Text.Json;
using Microsoft.Win32.SafeHandles;

namespace AdaptiveStorageEngine;

internal sealed class Utf8JsonlCursor(SafeFileHandle file)
{
    private readonly byte[] buffer = new byte[InformationStore.PayloadSize];
    private long bufferOffset;
    private int length;
    private int index;

    public long Position => bufferOffset + index;

    public ReadOnlySpan<byte> Available
    {
        get
        {
            if (index == length)
                Seek(Position);
            return buffer.AsSpan(index, length - index);
        }
    }

    public int Peek()
    {
        ReadOnlySpan<byte> available = Available;
        return available.IsEmpty ? -1 : available[0];
    }

    public int Take()
    {
        int next = Peek();
        if (IsLineEnd(next))
            throw new JsonException("Fim inesperado da linha JSONL.");
        index++;
        return next;
    }

    public bool Consume(int expected)
    {
        if (Peek() != expected)
            return false;
        index++;
        return true;
    }

    public void Expect(int expected)
    {
        if (!Consume(expected))
            throw new JsonException($"Esperado '{(char)expected}' na linha JSONL.");
    }

    public void Advance(int count) => index += count;

    public void Seek(long offset)
    {
        if (offset >= bufferOffset && offset < bufferOffset + length)
        {
            index = (int)(offset - bufferOffset);
            return;
        }

        bufferOffset = offset;
        index = 0;
        length = RandomAccess.Read(file, buffer, offset);
    }

    public void SkipWhitespace()
    {
        while (Peek() is ' ' or '\t')
            index++;
    }

    public long FinishLine()
    {
        ReadOnlySpan<byte> bytes = Available;
        while (!bytes.IsEmpty)
        {
            int separator = bytes.IndexOfAny((byte)'\r', (byte)'\n');
            if (separator >= 0)
            {
                Advance(separator);
                long end = Position;
                Consume('\r');
                Consume('\n');
                return end;
            }
            Advance(bytes.Length);
            bytes = Available;
        }

        return Position;
    }

    public static bool IsLineEnd(int next) => next is '\n' or '\r' or -1;
}

internal sealed class JsonlStringReader(Utf8JsonlCursor input)
{
    // Os demais bytes ASCII seguem diretamente do arquivo para o payload.
    private static readonly SearchValues<byte> SpecialBytes = CreateSpecialBytes();
    private readonly byte[] pending = new byte[4];
    private int pendingStart;
    private int pendingEnd;

    public void StartAt(long offset)
    {
        input.Seek(offset);
        pendingStart = pendingEnd = 0;
    }

    // A primeira passagem só conta os bytes do valor. Para nomes e outros
    // campos curtos, o chamador pode capturar um prefixo de tamanho fixo.
    public long ReadLength(Span<byte> prefix)
    {
        input.Expect('"');
        long length = 0;
        Span<byte> character = stackalloc byte[4];
        while (true)
        {
            ReadOnlySpan<byte> run = AsciiRun();
            if (!run.IsEmpty)
            {
                CapturePrefix(run, ref prefix);
                length += run.Length;
                input.Advance(run.Length);
            }
            else
            {
                if (input.Consume('"'))
                    return length;
                int count = ReadCharacter(character);
                CapturePrefix(character[..count], ref prefix);
                length += count;
            }
        }
    }

    private static void CapturePrefix(scoped ReadOnlySpan<byte> bytes, ref Span<byte> prefix)
    {
        int captured = Math.Min(bytes.Length, prefix.Length);
        bytes[..captured].CopyTo(prefix);
        prefix = prefix[captured..];
    }

    // Chamado com o espaço efetivamente disponível depois do cabeçalho.
    public void CopyTo(Span<byte> destination)
    {
        while (!destination.IsEmpty)
        {
            if (pendingStart != pendingEnd)
            {
                int count = Math.Min(destination.Length, pendingEnd - pendingStart);
                pending.AsSpan(pendingStart, count).CopyTo(destination);
                pendingStart += count;
                destination = destination[count..];
                continue;
            }

            ReadOnlySpan<byte> run = AsciiRun();
            if (!run.IsEmpty)
            {
                int count = Math.Min(destination.Length, run.Length);
                run[..count].CopyTo(destination);
                input.Advance(count);
                destination = destination[count..];
                continue;
            }

            pendingStart = 0;
            pendingEnd = ReadCharacter(pending);
        }
    }

    private ReadOnlySpan<byte> AsciiRun()
    {
        ReadOnlySpan<byte> bytes = input.Available;
        int special = bytes.IndexOfAny(SpecialBytes);
        return special < 0 ? bytes : bytes[..special];
    }

    private int ReadCharacter(Span<byte> bytes)
    {
        int first = input.Take();
        if (first == '\\')
        {
            int escape = input.Take();
            if (escape == 'u')
                return ReadUnicodeEscape().EncodeToUtf8(bytes);
            bytes[0] = escape switch
            {
                '"' or '\\' or '/' => (byte)escape,
                'b' => (byte)'\b',
                'f' => (byte)'\f',
                'n' => (byte)'\n',
                'r' => (byte)'\r',
                't' => (byte)'\t',
                _ => throw new JsonException("Escape inválido na string JSON.")
            };
            return 1;
        }

        if (first is < 0xC2 or > 0xF4)
            throw new JsonException("Caractere inesperado na string JSON.");

        int size = first < 0xE0 ? 2 : first < 0xF0 ? 3 : 4;
        bytes[0] = (byte)first;
        for (int i = 1; i < size; i++)
        {
            int next = input.Peek();
            if (next is < 0x80 or > 0xBF)
                throw new JsonException("Sequência UTF-8 inválida na string JSON.");
            bytes[i] = (byte)next;
            input.Advance(1);
        }
        if (Rune.DecodeFromUtf8(bytes[..size], out _, out _) != OperationStatus.Done)
            throw new JsonException("Sequência UTF-8 inválida na string JSON.");
        return size;
    }

    private Rune ReadUnicodeEscape()
    {
        char first = ReadHex();
        if (Rune.TryCreate(first, out Rune result))
            return result;
        if (!char.IsHighSurrogate(first) || !input.Consume('\\') || !input.Consume('u') ||
            !Rune.TryCreate(first, ReadHex(), out result))
            throw new JsonException("Par substituto inválido no escape Unicode.");
        return result;
    }

    private char ReadHex()
    {
        int code = 0;
        for (int i = 0; i < 4; i++)
        {
            int hex = input.Take();
            int digit = hex switch
            {
                >= '0' and <= '9' => hex - '0',
                >= 'A' and <= 'F' => hex - 'A' + 10,
                >= 'a' and <= 'f' => hex - 'a' + 10,
                _ => throw new JsonException("Dígito inválido no escape Unicode.")
            };
            code = (code << 4) | digit;
        }
        return (char)code;
    }

    private static SearchValues<byte> CreateSpecialBytes()
    {
        Span<byte> special = stackalloc byte[32 + 2 + 128];
        for (int i = 0; i < 32; i++)
            special[i] = (byte)i;
        special[32] = (byte)'"';
        special[33] = (byte)'\\';
        for (int i = 128; i <= byte.MaxValue; i++)
            special[i - 128 + 34] = (byte)i;
        return SearchValues.Create(special);
    }
}
