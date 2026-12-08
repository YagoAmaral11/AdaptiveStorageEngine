using System.Buffers;
using System.Text;
using System.Text.Json;

namespace AdaptiveStorageEngine;

// Um trecho retornado do buffer interno pode ser usado até o próximo ReadLine.
// Na entrada UTF-8 comum, JsonDocument lê o mesmo buffer sem transcodificar a linha.
internal sealed class WorkloadLineReader(Stream stream) : IDisposable
{
    private readonly byte[] buffer = new byte[16 * 1024];
    private int start;
    private int end;
    private bool initialized;
    private bool skipLineFeed;
    private StreamReader? fallback;

    public WorkloadLine? ReadLine()
    {
        if (!initialized)
            Initialize();
        if (fallback is not null)
        {
            string? text = fallback.ReadLine();
            return text is null ? null : new WorkloadLine(default, text);
        }

        ArrayBufferWriter<byte>? accumulated = null;
        while (true)
        {
            if (start == end)
            {
                start = 0;
                end = stream.Read(buffer);
                if (end == 0)
                    return accumulated is null ? null : new WorkloadLine(accumulated.WrittenMemory);
            }

            if (skipLineFeed)
            {
                skipLineFeed = false;
                if (buffer[start] == (byte)'\n')
                {
                    start++;
                    continue;
                }
            }

            int separator = buffer.AsSpan(start, end - start).IndexOfAny((byte)'\r', (byte)'\n');
            if (separator >= 0)
            {
                ReadOnlyMemory<byte> part = buffer.AsMemory(start, separator);
                skipLineFeed = buffer[start + separator] == (byte)'\r';
                start += separator + 1;
                if (accumulated is null)
                    return new WorkloadLine(part);
                accumulated.Write(part.Span);
                return new WorkloadLine(accumulated.WrittenMemory);
            }

            accumulated ??= new ArrayBufferWriter<byte>(buffer.Length);
            accumulated.Write(buffer.AsSpan(start, end - start));
            start = end;
        }
    }

    private void Initialize()
    {
        initialized = true;
        end = stream.ReadAtLeast(buffer, 4, false);
        ReadOnlySpan<byte> intro = buffer.AsSpan(0, end);
        if (intro.StartsWith(new byte[] { 0xEF, 0xBB, 0xBF }))
            start = 3;
        else if (intro.StartsWith(new byte[] { 0xFF, 0xFE }) ||
            intro.StartsWith(new byte[] { 0xFE, 0xFF }) ||
            intro.StartsWith(new byte[] { 0, 0, 0xFE, 0xFF }))
        {
            stream.Seek(0, SeekOrigin.Begin);
            fallback = new StreamReader(stream, Encoding.UTF8, detectEncodingFromByteOrderMarks: true, leaveOpen: true);
        }
    }

    public void Dispose() => fallback?.Dispose();
}

internal readonly record struct WorkloadLine(ReadOnlyMemory<byte> Utf8, string? Text = null)
{
    public JsonDocument Parse() => Text is null ? JsonDocument.Parse(Utf8) : JsonDocument.Parse(Text);

    public string GetRawText() => Text ?? Encoding.UTF8.GetString(Utf8.Span);
}
